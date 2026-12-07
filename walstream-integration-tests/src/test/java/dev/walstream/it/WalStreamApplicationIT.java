package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.PASSWORD_ENV;
import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.cli.WalStreamCli;
import dev.walstream.core.Lsn;
import dev.walstream.server.WalStreamApplication;
import dev.walstream.server.config.ConfigLoader;
import dev.walstream.server.config.WalStreamConfig;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

/** {@code walstream run} end to end: a YAML file, a file sink, the admin API and the metrics. */
@Timeout(120)
class WalStreamApplicationIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    // Set by the Gradle test task, like the database password.
    private static final String TOKEN_ENV = "WALSTREAM_IT_ADMIN_TOKEN";

    @TempDir
    Path directory;

    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    void streamsToItsSinksAndServesStatusMetricsAndPausing() throws Exception {
        execute("CREATE TABLE app_items (id int PRIMARY KEY, name text)",
                "INSERT INTO app_items VALUES (1, 'existing')",
                "CREATE PUBLICATION app_pub FOR TABLE app_items");
        Path events = directory.resolve("events.jsonl");
        Path config = write("""
                source:
                  jdbcUrl: "%s"
                  user: %s
                  passwordEnv: %s
                  slot: app_slot
                  publication: app_pub
                  snapshot: initial
                  heartbeat: { interval: 1s }
                sinks:
                  - name: archive
                    type: file
                    path: events.jsonl
                admin:
                  port: 0
                  tokenEnv: %s
                """.formatted(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), PASSWORD_ENV, TOKEN_ENV));
        WalStreamConfig settings = ConfigLoader.load(config, System::getenv);
        StringWriter stderr = new StringWriter();
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (WalStreamApplication application = WalStreamApplication.open(settings,
                new PrintWriter(new StringWriter()), new PrintWriter(stderr, true), System::getenv)) {
            Future<?> running = executor.submit(() -> {
                application.run();
                return null;
            });
            String admin = "http://127.0.0.1:" + application.adminAddress().orElseThrow().getPort();

            // The snapshot's row, then a streamed one.
            await().atMost(AWAIT_TIMEOUT).until(() -> lines(events).size() == 1);
            execute("INSERT INTO app_items VALUES (2, 'streamed')");
            await().atMost(AWAIT_TIMEOUT).until(() -> lines(events).size() == 2);
            assertThat(lines(events).get(0)).contains("\"op\":\"r\"", "existing");
            assertThat(lines(events).get(1)).contains("\"op\":\"c\"", "streamed");

            assertThat(get(admin + "/health").statusCode()).isEqualTo(200);
            assertThat(get(admin + "/status").body()).contains("\"phase\":\"STREAMING\"", "\"name\":\"archive\"");
            await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> assertThat(get(admin + "/metrics").body()).contains(
                    "walstream_captured_events_total{op=\"read\",table=\"public.app_items\"} 1.0",
                    "walstream_captured_events_total{op=\"insert\",table=\"public.app_items\"} 1.0",
                    "walstream_sink_delivery_seconds_count{sink=\"archive\"}",
                    "walstream_heartbeats_total{result=\"sent\"}",
                    "walstream_replication_lag_bytes ",
                    "walstream_streaming 1.0"));

            // Paused, the sink gets nothing and the slot stays where it is.
            assertThat(send("PUT", admin + "/sinks/archive/paused", null).statusCode()).isEqualTo(401);
            assertThat(send("PUT", admin + "/sinks/archive/paused", System.getenv(TOKEN_ENV)).statusCode()).isEqualTo(200);
            // Whatever the sink was delivering when paused, a heartbeat say, is confirmed shortly after:
            // wait until the slot holds still across two reads further apart than confirmations are.
            AtomicReference<Lsn> lastRead = new AtomicReference<>();
            await().atMost(AWAIT_TIMEOUT).pollInterval(Duration.ofMillis(500)).until(() -> {
                Lsn now = confirmedFlush("app_slot");
                return now.equals(lastRead.getAndSet(now));
            });
            Lsn whilePaused = lastRead.get();
            execute("INSERT INTO app_items VALUES (3, 'while paused')");
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                    .until(() -> lines(events).size() == 2 && confirmedFlush("app_slot").equals(whilePaused));

            assertThat(send("DELETE", admin + "/sinks/archive/paused", System.getenv(TOKEN_ENV)).statusCode()).isEqualTo(200);
            await().atMost(AWAIT_TIMEOUT).until(() -> lines(events).size() == 3);
            await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("app_slot").compareTo(whilePaused) > 0);

            application.stop();
            running.get(10, TimeUnit.SECONDS);
            assertThat(get(admin + "/health").statusCode()).isEqualTo(503);
        } finally {
            executor.shutdownNow();
            client.close();
        }
    }

    @Test
    void runRejectsAnInvalidConfigurationWithUsageExitCode() throws Exception {
        Path config = write("""
                source:
                  jdbcUrl: jdbc:postgresql://localhost:5432/db
                  passwordEnv: %s
                sinks:
                  - name: console
                    type: pulsar
                """.formatted(PASSWORD_ENV));
        StringWriter err = new StringWriter();
        CommandLine cli = WalStreamCli.commandLine();
        cli.setOut(new PrintWriter(new StringWriter(), true));
        cli.setErr(new PrintWriter(err, true));

        int exitCode = cli.execute("run", "--config", config.toString());

        assertThat(exitCode).isEqualTo(2);
        assertThat(err.toString()).contains("error: " + config, "sinks[0].type: unknown sink type 'pulsar'");
    }

    private Path write(String yaml) throws Exception {
        Path file = directory.resolve("walstream-" + System.nanoTime() + ".yml");
        Files.writeString(file, yaml, StandardCharsets.UTF_8);
        return file;
    }

    private static List<String> lines(Path file) throws Exception {
        return Files.exists(file) ? Files.readAllLines(file, StandardCharsets.UTF_8) : List.of();
    }

    private HttpResponse<String> get(String uri) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(uri)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> send(String method, String uri, String token) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(uri))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}
