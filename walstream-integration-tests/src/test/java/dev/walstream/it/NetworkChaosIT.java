package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static dev.walstream.it.PostgresFixture.slotActive;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureObserver;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.postgres.ReplicationSource;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.file.JsonLinesDeadLetterQueue;
import dev.walstream.sinks.webhook.HmacSigner;
import dev.walstream.sinks.webhook.WebhookSink;
import dev.walstream.testkit.LoopbackPorts;
import dev.walstream.testkit.RecordingSink;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.Testcontainers;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Network chaos with Toxiproxy between WalStream and PostgreSQL, and between WalStream and a
 * webhook: latency, a dropped connection, a network that silently swallows packets, and a webhook
 * whose answers get lost. Whatever the network does, every change arrives at least once, and a
 * failure is a failed run (for a supervisor to restart), never a stall.
 */
@Timeout(180)
class NetworkChaosIT {

    // Pinned by digest: bump the tag and digest together, by hand.
    private static final String TOXIPROXY_IMAGE =
            "ghcr.io/shopify/toxiproxy:2.12.0@sha256:9378ed52a28bc50edc1350f936f518f31fa95f0d15917d6eb40b8e376d1a214e";
    // The first two of the ports the Toxiproxy container exposes for proxies.
    private static final int POSTGRES_PROXY_PORT = 8666;
    private static final int WEBHOOK_PROXY_PORT = 8667;
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);
    private static final byte[] SECRET = "a network chaos test secret, 32b".getBytes(StandardCharsets.US_ASCII);
    // pgjdbc reads only what is already buffered, so it notices a closed connection only when a
    // status update fails to go out, which through Docker's port forwarding can take a minute or
    // more. A short silence timeout bounds that, as in production, instead of the 5 min default.
    private static final CaptureOptions DROP_OPTIONS =
            CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(Duration.ZERO, Duration.ofSeconds(3));
    private static final Pattern ROW_NAME = Pattern.compile("\"name\":\"row-(\\d+)\"");

    // The webhook runs in this JVM; Toxiproxy reaches it through Testcontainers' host tunnel, which
    // must be open before the Toxiproxy container starts.
    private static final List<String> WEBHOOK_BODIES = new CopyOnWriteArrayList<>();
    private static final HttpServer WEBHOOK = startWebhook();
    private static final ToxiproxyContainer TOXIPROXY = startToxiproxy();
    private static final ToxiproxyClient CLIENT = new ToxiproxyClient(TOXIPROXY.getHost(), TOXIPROXY.getControlPort());

    @TempDir
    Path directory;

    private final ExecutorService writers = Executors.newSingleThreadExecutor();
    private Proxy proxy;

    private static HttpServer startWebhook() {
        try {
            HmacSigner signer = new HmacSigner(SECRET);
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/hooks", exchange -> {
                try (exchange) {
                    byte[] body = exchange.getRequestBody().readAllBytes();
                    boolean valid = signer.verify(exchange.getRequestHeaders().getFirst(WebhookSink.SIGNATURE_HEADER),
                            body, Instant.now(), Duration.ofMinutes(5));
                    if (valid) {
                        WEBHOOK_BODIES.add(new String(body, StandardCharsets.UTF_8));
                    }
                    exchange.sendResponseHeaders(valid ? 204 : 401, -1);
                }
            });
            server.start();
            Testcontainers.exposeHostPorts(server.getAddress().getPort());
            return server;
        } catch (IOException e) {
            throw new IllegalStateException("Cannot start the test webhook", e);
        }
    }

    private static ToxiproxyContainer startToxiproxy() {
        ToxiproxyContainer container =
                LoopbackPorts.bindToLoopback(new ToxiproxyContainer(DockerImageName.parse(TOXIPROXY_IMAGE)
                        .asCompatibleSubstituteFor("ghcr.io/shopify/toxiproxy")).withNetwork(PostgresFixture.NETWORK));
        container.start();
        return container;
    }

    @AfterEach
    void removeTheProxy() throws IOException {
        writers.shutdownNow();
        if (proxy != null) {
            proxy.delete();
        }
    }

    @AfterAll
    static void stopTheWebhook() {
        WEBHOOK.stop(0);
        TOXIPROXY.stop();
    }

    @Test
    void streamsEveryChangeInCommitOrderThroughASlowJitteryNetwork() throws Exception {
        publishedTable("chaos_slow", "id int PRIMARY KEY, name text", "chaos_slow_pub", "chaos_slow_slot");
        proxy = postgresProxy("chaos-slow");
        proxy.toxics().latency("latency-down", ToxicDirection.DOWNSTREAM, 40).setJitter(30);
        proxy.toxics().latency("latency-up", ToxicDirection.UPSTREAM, 40).setJitter(30);
        RecordingSink recorder = new RecordingSink("recorder");
        int rows = 200;

        EngineRunner runner = EngineRunner.start(new CaptureEngine(throughProxy("chaos_slow_slot", "chaos_slow_pub"),
                List.of(SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, true, 0)));
        try {
            insertRows("chaos_slow", 1, rows).get();
            await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && ids(recorder).size() == rows);
            Lsn last = recorder.transactions().getLast().endLsn();
            await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("chaos_slow_slot").compareTo(last) >= 0);
        } finally {
            runner.stop();
        }

        // Each row once, in commit order: latency slows the stream down but never reorders it.
        assertThat(ids(recorder)).containsExactlyElementsOf(IntStream.rangeClosed(1, rows).boxed().toList());
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void aDroppedConnectionFailsTheRunAndTheNextRunLosesNothing(ReplicationClient client) throws Exception {
        String name = "chaos_drop_" + client.name().toLowerCase(Locale.ROOT);
        publishedTable(name, "id int PRIMARY KEY, name text", name + "_pub", name + "_slot");
        proxy = postgresProxy(name);
        int rows = 600;
        RecordingSink first = new RecordingSink("first");
        EngineRunner firstRun = EngineRunner.start(new CaptureEngine(throughProxy(name + "_slot", name + "_pub", client),
                List.of(SinkConfig.of(first)), DROP_OPTIONS));
        Future<?> writing = insertRows(name, 1, rows / 2);

        await().atMost(AWAIT_TIMEOUT).until(() -> firstRun.running() && ids(first).size() >= 100);
        proxy.disable(); // Closes every connection through the proxy, mid-stream.
        // The first half may still reach the first run in full; the second half is written while
        // the network is down, so the next run always has rows the first never saw.
        writing.get();
        insertRows(name, rows / 2 + 1, rows).get();
        await().atMost(AWAIT_TIMEOUT).until(() -> stoppedWith(firstRun) != null);
        assertThat(stoppedWith(firstRun)).isInstanceOf(SQLException.class);
        proxy.enable();
        await().atMost(AWAIT_TIMEOUT).until(() -> !slotActive(name + "_slot"));

        RecordingSink second = new RecordingSink("second");
        EngineRunner secondRun = EngineRunner.start(new CaptureEngine(
                throughProxy(name + "_slot", name + "_pub", client), List.of(SinkConfig.of(second)), DROP_OPTIONS));
        try {
            await().atMost(AWAIT_TIMEOUT).until(() -> secondRun.running() && ids(second).contains(rows));
        } finally {
            secondRun.stop();
        }

        // At least once: every row arrived, some maybe twice (what the first run delivered but
        // could not confirm), and a row delivered twice kept its event id.
        Set<Integer> delivered = new TreeSet<>(ids(first));
        delivered.addAll(ids(second));
        assertThat(delivered).containsExactlyElementsOf(IntStream.rangeClosed(1, rows).boxed().toList());
        assertThat(events(first).stream().filter(event -> ids(second).contains(id(event))))
                .allMatch(event -> events(second).stream().anyMatch(again -> again.id().equals(event.id())));
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void aQuietButHealthyStreamIsNotMistakenForADeadOne(ReplicationClient client) throws Exception {
        String name = "chaos_quiet_" + client.name().toLowerCase(Locale.ROOT);
        publishedTable(name, "id int PRIMARY KEY, name text", name + "_pub", name + "_slot");
        // No heartbeats at all, as when they cannot be written (a read-only database): the stream
        // stays silent for several timeouts, and the server, asked each time, still streams to it.
        Duration silenceTimeout = Duration.ofSeconds(1);
        List<RawMessage> received = new CopyOnWriteArrayList<>();
        try (ReplicationSource source = new ReplicationSource(
                PostgresFixture.config(name + "_slot", name + "_pub").withReplicationClient(client), silenceTimeout)) {
            Future<?> streaming = writers.submit(() -> {
                source.stream(Lsn.ZERO, (message, control) -> received.add(message));
                return null;
            });
            await().during(silenceTimeout.multipliedBy(4)).atMost(AWAIT_TIMEOUT).until(() -> !streaming.isDone());
            PostgresFixture.execute("INSERT INTO " + name + " VALUES (1, 'row-1')");
            await().atMost(AWAIT_TIMEOUT).until(() -> {
                if (streaming.isDone()) {
                    streaming.get(); // Fails with the stream's error instead of timing out.
                }
                return received.stream().anyMatch(message -> message.type() == 'C');
            });
            source.stop();
            streaming.get();
        }
    }

    // With heartbeats, as `walstream run` streams, and without, as `walstream watch` does.
    @ParameterizedTest(name = "heartbeat every {0} ms, {1} client")
    @CsvSource({"500, PGJDBC", "0, PGJDBC", "500, NATIVE", "0, NATIVE"})
    void aNetworkThatSilentlyDropsPacketsFailsTheRunInsteadOfStallingIt(long heartbeatMillis, ReplicationClient client)
            throws Exception {
        String name = "chaos_silent_" + heartbeatMillis + "_" + client.name().toLowerCase(Locale.ROOT);
        publishedTable(name, "id int PRIMARY KEY, name text", name + "_pub", name + "_slot");
        proxy = postgresProxy(name);
        Duration heartbeatInterval = Duration.ofMillis(heartbeatMillis);
        Duration heartbeatTimeout = Duration.ofSeconds(3);
        CaptureEngine engine = new CaptureEngine(throughProxy(name + "_slot", name + "_pub", client),
                List.of(SinkConfig.of(new RecordingSink("recorder"))), EventTransformer.NONE,
                CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(heartbeatInterval, heartbeatTimeout),
                CaptureObserver.NONE);
        EngineRunner runner = EngineRunner.start(engine);
        await().atMost(AWAIT_TIMEOUT).until(() -> runner.running()
                && engine.status().phase() == CaptureStatus.Phase.STREAMING
                && (heartbeatInterval.isZero() || engine.status().lastHeartbeat().isPresent()));

        // Nothing gets through in either direction, and no connection is closed: from WalStream's
        // side, exactly a quiet database.
        long blackholedAt = System.nanoTime();
        proxy.toxics().timeout("blackhole-down", ToxicDirection.DOWNSTREAM, 0);
        proxy.toxics().timeout("blackhole-up", ToxicDirection.UPSTREAM, 0);

        await().atMost(AWAIT_TIMEOUT).until(() -> stoppedWith(runner) != null);
        Duration detectedAfter = Duration.ofNanos(System.nanoTime() - blackholedAt);
        assertThat(stoppedWith(runner)).isInstanceOf(SQLException.class)
                .hasMessageContaining("presuming the replication connection dead")
                .extracting(failure -> ((SQLException) failure).getSQLState()).isEqualTo("08006");
        assertThat(detectedAfter).isGreaterThanOrEqualTo(heartbeatTimeout.minusSeconds(1))
                .isLessThan(heartbeatTimeout.plusSeconds(20)); // plus the liveness query, cut off after as long
        assertThatThrownBy(runner::running).isInstanceOf(ExecutionException.class);
    }

    @Test
    void aWebhookWhoseAnswersGetLostReceivesEveryEventWithoutDeadLetters() throws Exception {
        publishedTable("chaos_hook", "id int PRIMARY KEY, name text", "chaos_hook_pub", "chaos_hook_slot");
        proxy = CLIENT.createProxy("chaos-webhook", "0.0.0.0:" + WEBHOOK_PROXY_PORT,
                "host.testcontainers.internal:" + WEBHOOK.getAddress().getPort());
        URI url = URI.create("http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(WEBHOOK_PROXY_PORT)
                + "/hooks/changes");
        Path deadLetters = directory.resolve("webhook.dlq.jsonl");
        AtomicInteger retries = new AtomicInteger();
        CaptureObserver countRetries = new CaptureObserver() {
            @Override
            public void retrying(String sink) {
                retries.incrementAndGet();
            }
        };
        int rows = 100;
        WEBHOOK_BODIES.clear();

        try (WebhookSink webhook = new WebhookSink("webhook", url, new HmacSigner(SECRET), Duration.ofMillis(500));
                JsonLinesDeadLetterQueue queue = JsonLinesDeadLetterQueue.open(deadLetters)) {
            SinkConfig config = new SinkConfig(webhook, 1, 0,
                    new RetryPolicy(100, Duration.ofMillis(50), Duration.ofMillis(300)), Optional.of(queue));
            EngineRunner runner = EngineRunner.start(new CaptureEngine(PostgresFixture.config("chaos_hook_slot",
                    "chaos_hook_pub"), List.of(config), EventTransformer.NONE, CaptureOptions.of(Lsn.ZERO, true, 0),
                    countRetries));
            try {
                insertRows("chaos_hook", 1, rows / 2).get();
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && webhookRows().size() == rows / 2);
                // Requests still reach the webhook, but its answers are lost: WalStream times out and
                // sends again what the webhook already has.
                proxy.toxics().timeout("lost-answers", ToxicDirection.DOWNSTREAM, 0);
                Future<?> writing = insertRows("chaos_hook", rows / 2 + 1, rows);
                await().atMost(AWAIT_TIMEOUT).until(() -> retries.get() >= 3);
                proxy.toxics().get("lost-answers").remove();
                writing.get();
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && webhookRows().size() == rows);
            } finally {
                runner.stop();
            }
        }

        assertThat(webhookRows()).containsExactlyElementsOf(IntStream.rangeClosed(1, rows).boxed().toList());
        // Duplicates, which the receiver drops by event id, rather than lost events.
        long received = WEBHOOK_BODIES.stream().mapToLong(body -> ROW_NAME.matcher(body).results().count()).sum();
        assertThat(received).isGreaterThan(rows);
        assertThat(deadLetters).satisfiesAnyOf(path -> assertThat(path).doesNotExist(),
                path -> assertThat(Files.readAllLines(path)).isEmpty());
    }

    private static Proxy postgresProxy(String name) throws IOException {
        return CLIENT.createProxy(name, "0.0.0.0:" + POSTGRES_PROXY_PORT,
                PostgresFixture.NETWORK_ALIAS + ":" + PostgresFixture.CONTAINER_PORT);
    }

    // The same database, reached through the proxy; writes in the tests go around it.
    private static SourceConfig throughProxy(String slot, String publication) {
        return throughProxy(slot, publication, ReplicationClient.PGJDBC);
    }

    private static SourceConfig throughProxy(String slot, String publication, ReplicationClient client) {
        String url = "jdbc:postgresql://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(POSTGRES_PROXY_PORT)
                + "/" + POSTGRES.getDatabaseName();
        return new SourceConfig(url, POSTGRES.getUsername(), POSTGRES.getPassword(), slot, publication)
                .withReplicationClient(client);
    }

    // Rows `from` to `to`, one transaction each, on a thread of their own and straight to PostgreSQL.
    private Future<?> insertRows(String table, int from, int to) {
        return writers.submit(() -> {
            try (Connection connection = PostgresFixture.connect();
                    PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO " + table + " VALUES (?, ?)")) {
                for (int id = from; id <= to; id++) {
                    insert.setInt(1, id);
                    insert.setString(2, "row-" + id);
                    insert.executeUpdate();
                }
            }
            return null;
        });
    }

    // What the run failed with, or null while it runs.
    private static Throwable stoppedWith(EngineRunner runner) {
        try {
            runner.running();
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            return e;
        }
    }

    private static List<ChangeEvent> events(RecordingSink sink) {
        return sink.transactions().stream().map(TransactionBatch::events).flatMap(List::stream).toList();
    }

    private static List<Integer> ids(RecordingSink sink) {
        return events(sink).stream().map(NetworkChaosIT::id).toList();
    }

    private static int id(ChangeEvent event) {
        return (int) ((IntegerValue) event.key().get("id")).value();
    }

    // The distinct rows the webhook received, in order.
    private static List<Integer> webhookRows() {
        return WEBHOOK_BODIES.stream().flatMap(body -> ROW_NAME.matcher(body).results())
                .map(match -> Integer.valueOf(match.group(1)))
                .collect(Collectors.toCollection(TreeSet::new)).stream().toList();
    }
}
