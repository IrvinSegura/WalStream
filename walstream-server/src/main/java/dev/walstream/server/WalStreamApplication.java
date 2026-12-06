package dev.walstream.server;

import dev.walstream.core.schema.TableId;
import dev.walstream.core.spi.Sink;
import dev.walstream.engine.CaptureControl;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureObserver;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.TableSnapshotRequestResult;
import dev.walstream.postgres.LeaderLock;
import dev.walstream.postgres.SlotInfo;
import dev.walstream.postgres.SlotMonitor;
import dev.walstream.server.admin.AdminServer;
import dev.walstream.server.config.AdminSettings;
import dev.walstream.server.config.ConfigException;
import dev.walstream.server.config.HighAvailabilitySettings;
import dev.walstream.server.config.SinkSettings;
import dev.walstream.server.config.WalStreamConfig;
import dev.walstream.server.metrics.SlotLagProbe;
import dev.walstream.server.metrics.WalStreamMetrics;
import dev.walstream.sinks.DeadLetterQueue;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.file.JsonLinesDeadLetterQueue;
import dev.walstream.sinks.file.JsonLinesFileSink;
import dev.walstream.sinks.jdbc.JdbcSink;
import dev.walstream.sinks.kafka.KafkaSink;
import dev.walstream.sinks.redis.RedisStreamSink;
import dev.walstream.sinks.stdout.StdoutSink;
import dev.walstream.sinks.webhook.HmacSigner;
import dev.walstream.sinks.webhook.WebhookSink;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

/**
 * WalStream as a service, built from a {@link WalStreamConfig}: opens the sinks and their dead
 * letter queues, then runs the {@link CaptureEngine} with heartbeats and confirmation, while the
 * admin API serves health, status, metrics and pausing.
 *
 * <p>With high availability on, several instances share one slot, one leading (ADR-0015).
 *
 * <p>Single use: {@link #open}, then {@link #run()} until {@link #stop()}, then {@link #close()}.
 */
public final class WalStreamApplication implements AutoCloseable {

    private final Leadership leadership;
    private final Optional<AdminServer> admin;
    // Closed in reverse order: the admin API first, the sinks last.
    private final List<AutoCloseable> resources;
    private boolean closed;

    private WalStreamApplication(Leadership leadership, Optional<AdminServer> admin, List<AutoCloseable> resources) {
        this.leadership = leadership;
        this.admin = admin;
        this.resources = resources;
    }

    /**
     * Opens every sink and dead letter queue and starts the admin API; nothing connects to the
     * source database until {@link #run()}.
     *
     * @param stdout where {@code stdout} sinks write
     * @param stderr where warnings go, such as a heartbeat that failed
     * @param environment looks up the secrets the configuration names
     * @throws ConfigException if a sink's settings turn out invalid once applied
     * @throws IOException if a sink, a dead letter queue or the admin API cannot be opened
     */
    public static WalStreamApplication open(WalStreamConfig config, PrintWriter stdout, PrintWriter stderr,
            Function<String, String> environment) throws IOException {
        Objects.requireNonNull(config, "config");
        for (String insecure : config.insecureTransports()) {
            stderr.println("warning: " + insecure + " (set requireTls: true to refuse this)");
        }
        stderr.flush();
        List<AutoCloseable> resources = new ArrayList<>();
        try {
            List<SinkConfig> sinks = new ArrayList<>();
            Map<String, Integer> partitions = new LinkedHashMap<>();
            for (SinkSettings settings : config.sinks()) {
                sinks.add(openSink(settings, stdout, environment, resources));
                partitions.put(settings.name(), settings.delivery().partitions());
            }
            SlotLagProbe slotLag = new SlotLagProbe(slotReader(new SlotMonitor(config.source())),
                    SlotLagProbe.DEFAULT_INTERVAL);
            resources.add(slotLag);
            WalStreamMetrics metrics = new WalStreamMetrics(partitions, slotLag);
            CaptureEngine engine = new CaptureEngine(config.source(), sinks, config.transformer(), config.capture(),
                    CaptureObserver.both(metrics, new Warnings(stderr)));
            Leadership leadership = leadership(config, engine, stderr);
            resources.add(leadership);
            Optional<AdminServer> admin = startAdmin(config.admin(), leadership, slotLag, metrics, environment,
                    stderr);
            admin.ifPresent(resources::add);
            slotLag.start();
            return new WalStreamApplication(leadership, admin, List.copyOf(resources));
        } catch (IOException | RuntimeException e) {
            Exception closing = closeAll(resources);
            if (closing != null) {
                e.addSuppressed(closing);
            }
            throw e;
        }
    }

    /**
     * Streams until {@link #stop()} or a failure, taking the initial snapshot first if configured.
     * Blocks the caller. See {@link CaptureEngine#run()}.
     *
     * <p>With high availability on, waits first, as a standby, until this instance holds the slot's
     * leader lock, or until {@link #stop()}; once it loses the lock, it fails, so whatever supervises
     * it starts it again as a standby.
     *
     * @throws SQLException with SQLSTATE {@code 08006} if this instance lost the leader lock while
     *     streaming: what was queued was delivered, and another instance may lead now
     */
    public void run() throws SQLException, InterruptedException {
        leadership.run();
    }

    /** Makes {@link #run()} deliver what is queued and return, or stop waiting to lead. Safe from any thread. */
    public void stop() {
        leadership.stop();
    }

    /** What the engine is doing right now; {@link CaptureStatus.Phase#STANDBY} while it waits to lead. */
    public CaptureStatus status() {
        return leadership.status();
    }

    /** Where the admin API listens; empty when it is disabled. */
    public Optional<InetSocketAddress> adminAddress() {
        return admin.map(AdminServer::address);
    }

    /**
     * Stops the admin API and the slot probe, then closes every sink and dead letter queue. Does
     * nothing the second time.
     */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        Exception failure = closeAll(resources);
        if (failure instanceof IOException io) {
            throw io;
        }
        if (failure != null) {
            throw new IOException("Cannot close everything WalStream opened: " + failure.getMessage(), failure);
        }
    }

    private static SinkConfig openSink(SinkSettings settings, PrintWriter stdout, Function<String, String> environment,
            List<AutoCloseable> resources) throws IOException {
        Sink sink;
        try {
            sink = switch (settings) {
                case SinkSettings.Stdout s -> new StdoutSink(s.name(), stdout);
                case SinkSettings.JsonLinesFile f -> JsonLinesFileSink.open(f.name(), f.path());
                case SinkSettings.Webhook w -> new WebhookSink(w.name(), w.url(),
                        new HmacSigner(env(environment, w.secretEnv()).getBytes(StandardCharsets.UTF_8)), w.timeout());
                case SinkSettings.RedisStream r -> RedisStreamSink.connect(r.name(), r.url(),
                        password(environment, r.passwordEnv()), r.stream(), r.maxLength(), r.timeout());
                case SinkSettings.Jdbc j -> JdbcSink.open(j.name(), j.url(), j.user().orElse(null),
                        password(environment, j.passwordEnv()), j.events(), j.offsets(), j.timeout());
                case SinkSettings.Kafka k -> KafkaSink.open(k.name(), new KafkaSink.Connection(k.bootstrapServers(),
                        k.tls(), k.caFile(), k.saslMechanism(), k.user(), password(environment, k.passwordEnv())),
                        k.topic(), k.compression(), k.timeout());
            };
        } catch (IllegalArgumentException e) {
            throw new ConfigException("sink " + settings.name() + ": " + e.getMessage(), e);
        } catch (SQLException e) {
            throw new IOException("Cannot open sink " + settings.name() + ": " + e.getMessage(), e);
        } catch (RuntimeException e) {
            // Such as Redis being unreachable: a setup problem, not a bug.
            throw new IOException("Cannot open sink " + settings.name() + ": " + e.getMessage(), e);
        }
        resources.add(sink);
        Optional<DeadLetterQueue> deadLetters = Optional.empty();
        if (settings.delivery().deadLetterPath().isPresent()) {
            DeadLetterQueue queue = JsonLinesDeadLetterQueue.open(settings.delivery().deadLetterPath().get());
            resources.add(queue);
            deadLetters = Optional.of(queue);
        }
        SinkSettings.Delivery delivery = settings.delivery();
        return new SinkConfig(sink, delivery.partitions(), delivery.maxBatchSize(), delivery.retryPolicy(), deadLetters,
                delivery.queueCapacity(), delivery.maxGroupEvents());
    }

    private static Leadership leadership(WalStreamConfig config, CaptureEngine engine, PrintWriter stderr) {
        HighAvailabilitySettings settings = config.highAvailability();
        Optional<Leadership.Election> election = settings.enabled()
                ? Optional.of(election(new LeaderLock(config.source(), settings.checkInterval())))
                : Optional.empty();
        Leadership.Engine driven = new Leadership.Engine() {
            @Override
            public void run() throws SQLException, InterruptedException {
                engine.run();
            }

            @Override
            public void stop() {
                engine.stop();
            }

            @Override
            public CaptureStatus status() {
                return engine.status();
            }

            @Override
            public boolean pauseSink(String sink) {
                return engine.pauseSink(sink);
            }

            @Override
            public boolean resumeSink(String sink) {
                return engine.resumeSink(sink);
            }

            @Override
            public TableSnapshotRequestResult snapshotTable(TableId table) {
                return engine.snapshotTable(table);
            }
        };
        return new Leadership(driven, election, config.source().slot(), config.source().user(),
                settings.checkInterval(), stderr);
    }

    private static Leadership.Election election(LeaderLock lock) {
        return new Leadership.Election() {
            @Override
            public boolean tryAcquire() throws SQLException {
                return lock.tryAcquire();
            }

            @Override
            public Optional<String> holderRole() throws SQLException {
                return lock.holderRole();
            }

            @Override
            public boolean isHeld() throws SQLException {
                return lock.isHeld();
            }

            @Override
            public void release() {
                lock.release();
            }

            @Override
            public void close() {
                lock.close();
            }
        };
    }

    private static Optional<AdminServer> startAdmin(AdminSettings settings, CaptureControl engine, SlotLagProbe slotLag,
            WalStreamMetrics metrics, Function<String, String> environment, PrintWriter stderr) throws IOException {
        if (!settings.enabled()) {
            return Optional.empty();
        }
        // Its length was checked by ConfigLoader; read again here so it is never kept in the config.
        Optional<String> token = Optional.ofNullable(environment.apply(settings.tokenEnv())).filter(t -> !t.isEmpty());
        AdminServer.Sources sources = new AdminServer.Sources() {
            @Override
            public OptionalLong lagBytes() {
                return slotLag.lagBytes();
            }

            @Override
            public String scrapeMetrics() {
                return metrics.scrape(engine.status());
            }
        };
        AdminServer admin = AdminServer.start(new InetSocketAddress(settings.host(), settings.port()), engine, sources,
                token, Set.copyOf(settings.allowedHosts()));
        if (!admin.address().getAddress().isLoopbackAddress() && settings.allowedHosts().isEmpty()) {
            stderr.println("warning: the admin API listens on " + settings.host() + " and answers any Host;"
                    + " list the names clients use in admin.allowedHosts, so a web page cannot reach it through"
                    + " DNS rebinding");
            stderr.flush();
        }
        return Optional.of(admin);
    }

    private static SlotLagProbe.SlotReader slotReader(SlotMonitor monitor) {
        return new SlotLagProbe.SlotReader() {
            @Override
            public Optional<SlotInfo> read() throws SQLException {
                return monitor.read();
            }

            @Override
            public void close() throws SQLException {
                monitor.close();
            }
        };
    }

    // Checked by ConfigLoader already; read again here so the value is never kept in the config.
    private static String env(Function<String, String> environment, String variable) {
        String value = environment.apply(variable);
        if (value == null || value.isEmpty()) {
            throw new ConfigException("set the environment variable " + variable);
        }
        return value;
    }

    // The password a sink's passwordEnv names, or null when it names none.
    private static char[] password(Function<String, String> environment, Optional<String> variable) {
        return variable.map(name -> env(environment, name).toCharArray()).orElse(null);
    }

    // Closes in reverse order; returns the first failure, with the later ones suppressed, or null.
    private static Exception closeAll(List<AutoCloseable> resources) {
        Exception first = null;
        for (int i = resources.size() - 1; i >= 0; i--) {
            try {
                resources.get(i).close();
            } catch (Exception e) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
        }
        return first;
    }

    /**
     * Warns on stderr when a heartbeat fails (the metrics count it too) or a table snapshot fails,
     * with the whole reason, which the admin API leaves out.
     */
    private record Warnings(PrintWriter stderr) implements CaptureObserver {

        @Override
        public void heartbeatFailed(Exception failure) {
            stderr.println("warning: heartbeat failed, the slot may not advance: " + failure.getMessage());
            stderr.flush();
        }

        @Override
        public void tableSnapshotFailed(TableId table, Exception failure) {
            stderr.println("warning: snapshot of table " + table + " failed, the stream goes on: " + failure);
            stderr.flush();
        }
    }
}
