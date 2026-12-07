package dev.walstream.benchmarks.load;

import dev.walstream.benchmarks.load.LoadReport.BigTransaction;
import dev.walstream.benchmarks.load.LoadReport.Burst;
import dev.walstream.benchmarks.load.LoadReport.Results;
import dev.walstream.benchmarks.load.LoadReport.Setup;
import dev.walstream.benchmarks.load.LoadReport.Soak;
import dev.walstream.benchmarks.load.LoadReport.Steady;
import dev.walstream.core.Lsn;
import dev.walstream.core.spi.Sink;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.file.JsonLinesFileSink;
import dev.walstream.testkit.LogicalPostgresContainer;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Stream;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The end-to-end load test: a PostgreSQL in Docker, an application inserting rows, and WalStream
 * streaming them to the JSON Lines file sink (which forces what it appends to disk before it is
 * confirmed). It measures:
 *
 * <ul>
 *   <li><b>Overhead on PostgreSQL</b>: the application's insert rate with no slot, with a slot
 *       nobody reads, and with WalStream streaming at the same time.
 *   <li><b>End-to-end throughput</b>: events per second from the first insert to the last event
 *       on disk, while the application inserts as fast as it can.
 *   <li><b>Catch-up throughput</b>: events per second while WalStream drains a backlog, with no
 *       writes competing for the machine, to the file sink and to a sink that discards: the
 *       second is WalStream's own ceiling, the gap is the disk.
 *   <li><b>Latency</b>: from right before an insert commits to its event being delivered, at a
 *       steady rate of single-row transactions to both sinks, and under the burst.
 *   <li><b>Slot lag</b>: the most WAL the slot was behind during the burst.
 *   <li><b>One large transaction</b>, when asked for: {@code big-transaction-rows} rows in one
 *       transaction, a third of the way into {@code steady-seconds} of steady writes, to the file
 *       sink with 1 and 4 partitions, a Redis stream and a webhook: how long it takes to get
 *       through, how long the steady rows behind it wait, and the heap's peak, from JFR. Protocol 1
 *       holds the whole transaction in memory until its commit, so give the test a heap to match
 *       ({@code -Pwalstream.load.heap=4g}).
 *   <li><b>Soak</b>, when asked for: the steady rate for many minutes, with heartbeats on, to a sink
 *       that discards (a file would fill the disk): whether latency and lag stay flat, and how much
 *       heap stays in use, after a full collection, before and after.
 * </ul>
 *
 * <p>Everything (PostgreSQL, the application, WalStream) shares one machine, so the numbers are a
 * floor for what separate hosts would show. Sized with system properties, which the Gradle task
 * passes from {@code -Pwalstream.load.*}: {@code rows} (200,000), {@code writers} (4),
 * {@code rows-per-transaction} (100), {@code steady-rate} (1,000 rows/s), {@code steady-seconds}
 * (30), {@code big-transaction-rows} (0, none) and {@code soak-minutes} (0, no soak). {@code report} is where the Markdown report goes
 * besides stdout.
 */
public final class LoadTest {

    private static final String PREFIX = "walstream.load.";
    private static final String SLOT = "bench_slot";
    private static final String PUBLICATION = "bench_pub";

    private final int rows = setting("rows", 200_000, 1);
    private final int writers = setting("writers", 4, 1);
    private final int rowsPerTransaction = setting("rows-per-transaction", 100, 1);
    private final int steadyRate = setting("steady-rate", 1_000, 1);
    private final int steadySeconds = setting("steady-seconds", 30, 1);
    private final int soakMinutes = setting("soak-minutes", 0, 0);
    private final int bigTransactionRows = setting("big-transaction-rows", 0, 0);

    private SourceConfig source;
    private Workload workload;
    private Path directory;

    private LoadTest() {}

    public static void main(String[] args) throws Exception {
        String report = new LoadTest().run();
        System.out.println(report);
        String path = System.getProperty(PREFIX + "report");
        if (path != null) {
            Path file = Path.of(path);
            Files.createDirectories(file.getParent());
            Files.writeString(file, report, StandardCharsets.UTF_8);
        }
    }

    private String run() throws Exception {
        String password = randomPassword();
        PostgreSQLContainer postgres = new LogicalPostgresContainer()
                .withCommand("postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=4",
                        "-c", "max_wal_senders=4", "-c", "shared_buffers=256MB", "-c", "max_wal_size=4GB")
                .withPassword(password);
        postgres.start();
        directory = Files.createTempDirectory("walstream-load");
        try {
            source = new SourceConfig(postgres.getJdbcUrl(), postgres.getUsername(), password, SLOT, PUBLICATION);
            workload = new Workload(postgres.getJdbcUrl(), postgres.getUsername(), password);
            Setup setup = new Setup(serverVersion(), rows, writers, rowsPerTransaction);
            return LoadReport.markdown(setup, measure());
        } finally {
            postgres.stop();
            deleteRecursively(directory);
        }
    }

    private Results measure() throws Exception {
        execute(Workload.CREATE_TABLE, "CREATE PUBLICATION " + PUBLICATION + " FOR TABLE " + Workload.TABLE);
        progress("warming up PostgreSQL with " + rows / 10 + " rows");
        workload.burst(rows / 10, writers, rowsPerTransaction);

        progress("PostgreSQL alone: " + rows + " rows");
        double alone = burstRate();
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot(SLOT);
        }
        progress("warming up WalStream on a backlog of " + rows / 10 + " rows");
        workload.burst(rows / 10, writers, rowsPerTransaction);
        catchUp(rows / 10, Durability.DISCARD);
        progress("a backlog of " + rows + " rows behind an idle slot, then WalStream drains it to the file sink");
        double idleSlot = burstRate();
        double catchUpToFile = catchUp(rows, Durability.FILE);
        progress("another backlog, drained to a sink that discards");
        idleSlot = (idleSlot + burstRate()) / 2;
        double catchUpToDiscard = catchUp(rows, Durability.DISCARD);

        progress("PostgreSQL with WalStream streaming: " + rows + " rows");
        Burst burst = streamedBurst();

        progress("steady " + steadyRate + " single-row transactions/s for " + steadySeconds + " s, file sink");
        Steady steadyToFile = steady(Durability.FILE);
        progress("the same, to a sink that discards");
        Steady steadyToDiscard = steady(Durability.DISCARD);

        Optional<Soak> soak = Optional.empty();
        if (soakMinutes > 0) {
            progress("soak: steady " + steadyRate + " transactions/s for " + soakMinutes + " min, heartbeats on");
            soak = Optional.of(soak());
        }
        List<BigTransaction> bigTransactions = new ArrayList<>();
        if (bigTransactionRows > 0) {
            bigTransactions = new BigTransactionScenario(source, workload, directory, bigTransactionRows,
                    steadyRate, steadySeconds).run();
        }
        return new Results(alone, idleSlot, burst, catchUpToFile, catchUpToDiscard, steadyToFile, steadyToDiscard,
                soak, bigTransactions);
    }

    private double burstRate() throws InterruptedException, SQLException {
        return perSecond(rows, workload.burst(rows, writers, rowsPerTransaction));
    }

    private Burst streamedBurst() throws Exception {
        LatencySink sink = sink("burst", rows, Durability.FILE);
        try (RunningEngine engine = RunningEngine.start(source, sink).awaitStreaming();
                LagSampler lag = LagSampler.start(source)) {
            long started = System.nanoTime();
            Duration writing = workload.burst(rows, writers, rowsPerTransaction);
            engine.awaitDelivered(rows);
            Duration endToEnd = Duration.ofNanos(sink.lastDeliveryNanos() - started);
            return new Burst(perSecond(rows, writing), perSecond(rows, endToEnd), lag.maxBytes(), sink.percentiles());
        }
    }

    // From start-up to the last event: draining a backlog includes connecting to it.
    private double catchUp(int backlog, Durability durability) throws Exception {
        LatencySink sink = sink("catch-up-" + durability, backlog, durability);
        long started = System.nanoTime();
        try (RunningEngine engine = RunningEngine.start(source, sink)) {
            engine.awaitDelivered(backlog);
            return perSecond(backlog, Duration.ofNanos(sink.lastDeliveryNanos() - started));
        }
    }

    private Steady steady(Durability durability) throws Exception {
        int total = steadyRate * steadySeconds;
        LatencySink sink = sink("steady-" + durability, total, durability);
        try (RunningEngine engine = RunningEngine.start(source, sink).awaitStreaming()) {
            Duration writing = workload.steady(steadyRate, Duration.ofSeconds(steadySeconds));
            engine.awaitDelivered(total);
            return new Steady(perSecond(total, writing), sink.percentiles());
        }
    }

    private Soak soak() throws Exception {
        Duration length = Duration.ofMinutes(soakMinutes);
        int total = Math.toIntExact((long) steadyRate * length.toSeconds());
        LatencySink sink = sink("soak", total, Durability.DISCARD);
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0)
                .withHeartbeat(CaptureOptions.DEFAULT_HEARTBEAT_INTERVAL, CaptureOptions.DEFAULT_SILENCE_TIMEOUT);
        try (RunningEngine engine = RunningEngine.start(source, sink, options).awaitStreaming();
                LagSampler lag = LagSampler.start(source)) {
            long heapBefore = heapInUse();
            Duration writing = workload.steady(steadyRate, length);
            engine.awaitDelivered(total);
            return new Soak(soakMinutes, perSecond(total, writing), lag.maxBytes(), sink.percentiles(), heapBefore,
                    heapInUse());
        }
    }

    // After a full collection, so only what is still referenced counts.
    private static long heapInUse() {
        System.gc();
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    private LatencySink sink(String name, int capacity, Durability durability) throws IOException {
        Sink delegate = switch (durability) {
            case FILE -> JsonLinesFileSink.open("file", directory.resolve(name + ".jsonl"));
            case DISCARD -> new DiscardingSink();
        };
        return LatencySink.wrap(delegate, capacity);
    }

    private String serverVersion() throws SQLException {
        try (Connection connection = connect(); Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SHOW server_version")) {
            result.next();
            return result.getString(1).split(" ")[0];
        }
    }

    private void execute(String... statements) throws SQLException {
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(source.jdbcUrl(), source.user(), source.password());
    }

    static String randomPassword() {
        byte[] bytes = new byte[16];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private static double perSecond(int count, Duration duration) {
        return count / (duration.toNanos() / 1e9);
    }

    private static int setting(String name, int fallback, int min) {
        int value = Integer.getInteger(PREFIX + name, fallback);
        if (value < min) {
            throw new IllegalArgumentException(PREFIX + name + " must be at least " + min + ", got " + value);
        }
        return value;
    }

    static void progress(String step) {
        System.err.println("load test: " + step);
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    /** Where the events end up: on disk, or nowhere, which leaves only WalStream's own cost. */
    private enum Durability {
        FILE, DISCARD;

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
