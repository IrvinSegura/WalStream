package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.PASSWORD_ENV;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.jdbcUrl;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static dev.walstream.it.PostgresFixture.slotActive;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.awaitility.Awaitility.await;

import dev.walstream.cli.WalStreamCli;
import dev.walstream.core.Lsn;
import dev.walstream.core.event.EventId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The restart chaos test. {@code walstream watch --confirm} runs as a real process, its output
 * going to a file, while transactions keep committing; it is killed (SIGKILL on Linux,
 * TerminateProcess on Windows: no shutdown hook, no last confirmation) at random moments and
 * started again. In the end every committed change must be in the output at least once, and the
 * output, without duplicates and replayed in order, must equal the table.
 *
 * <p>{@code -Pwalstream.chaos.restarts=100} sets how many times it is killed; 10 by default.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class CrashRecoveryIT {

    private static final String TABLE = "chaos_items";
    private static final String PUBLICATION = "chaos_pub";
    private static final String SLOT = "chaos_slot";
    private static final int DEFAULT_RESTARTS = 10;
    // From before the process connects to well into streaming.
    private static final int MIN_RUN_MILLIS = 300;
    private static final int MAX_RUN_MILLIS = 3_000;
    // The server notices a killed client within this, and frees the slot for the next run.
    private static final String SERVER_OPTIONS = "-c wal_sender_timeout=10s";
    private static final Duration SLOT_RELEASE_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration CATCH_UP_TIMEOUT = Duration.ofMinutes(3);

    // One chaos_items change as `watch` prints it; the commit LSN appears twice and must agree.
    private static final Pattern CHANGE = Pattern.compile(
            "\\{\"id\":\"([0-9A-F]+/[0-9A-F]+):(\\d+)\",\"op\":\"([cud])\",\"source\":\\{\"database\":\"[^\"]+\","
                    + "\"schema\":\"public\",\"table\":\"" + TABLE + "\",\"commitLsn\":\"\\1\",\"xid\":(\\d+),"
                    + "\"commitTime\":\"[^\"]+\",\"snapshot\":false\\},\"key\":\\{\"id\":(\\d+)\\},"
                    + "\"before\":(?:null|\\{\"id\":\\d+\\}),\"after\":(?:null|\\{\"id\":\\d+,\"val\":(-?\\d+)\\}),"
                    + "\"unchangedToast\":\\[\\],\"schemaVersion\":1\\}");

    @Test
    void killingTheProcessNeverLosesAChange(@TempDir Path output) throws Exception {
        publishedTable(TABLE, "id int PRIMARY KEY, val int NOT NULL", PUBLICATION, SLOT);
        Lsn initial = confirmedFlush(SLOT);
        int restarts = Integer.getInteger("walstream.chaos.restarts", DEFAULT_RESTARTS);
        long seed = System.nanoTime();
        Random random = new Random(seed);

        Map<Long, Integer> committed;
        try (ChangeWriter writer = ChangeWriter.start(new Random(random.nextLong()))) {
            for (int run = 1; run <= restarts; run++) {
                awaitSlotReleased();
                Process process = launch(output, run);
                Thread.sleep(MIN_RUN_MILLIS + random.nextInt(MAX_RUN_MILLIS - MIN_RUN_MILLIS));
                requireAlive(process, output, run);
                process.destroyForcibly().waitFor();
            }
            committed = writer.stop();
        }
        awaitSlotReleased();
        int last = restarts + 1;
        int committedChanges = committed.values().stream().mapToInt(Integer::intValue).sum();
        Process catchingUp = launch(output, last);
        try {
            await().atMost(CATCH_UP_TIMEOUT).pollInterval(Duration.ofMillis(500)).until(() -> {
                requireAlive(catchingUp, output, last);
                Output printed = Output.read(output);
                // Counting lines is cheap; parsing every one only once there can be enough.
                return printed.lines().size() >= committedChanges && printed.changesByXid().equals(committed);
            });
        } finally {
            catchingUp.destroyForcibly().waitFor();
        }

        Output delivered = Output.read(output);
        assertThat(delivered.changesByXid()).as("changes per transaction, seed %d", seed).isEqualTo(committed);
        assertThat(delivered.replay()).as("the output replayed, seed %d", seed).isEqualTo(tableContents());
        assertThat(confirmedFlush(SLOT)).as("positions were confirmed along the way").isGreaterThan(initial);
        System.out.printf("%d kills, %d transactions, %d changes printed %d times, %d torn lines, seed %d%n",
                restarts, committed.size(), delivered.changes().size(), delivered.lines().size(), delivered.tornLines(),
                seed);
    }

    /** Starts {@code walstream watch --confirm} as a separate JVM, writing to run-N files. */
    private static Process launch(Path output, int run) throws IOException {
        String java = ProcessHandle.current().info().command().orElseThrow();
        ProcessBuilder builder = new ProcessBuilder(java, WalStreamCli.class.getName(), "watch", "--confirm",
                "--jdbc-url", jdbcUrl(SERVER_OPTIONS),
                "--user", POSTGRES.getUsername(),
                "--password-env", PASSWORD_ENV,
                "--slot", SLOT,
                "--publication", PUBLICATION)
                .redirectOutput(output.resolve("run-" + run + ".jsonl").toFile())
                .redirectError(output.resolve("run-" + run + ".err").toFile());
        // The test's classpath has the CLI and its dependencies. Through the environment, a long
        // classpath does not hit the command line length limit on Windows.
        builder.environment().put("CLASSPATH", System.getProperty("java.class.path"));
        return builder.start();
    }

    private static void requireAlive(Process process, Path output, int run) throws IOException {
        if (!process.isAlive()) {
            fail("Run " + run + " exited by itself with code " + process.exitValue() + ":\n"
                    + Files.readString(output.resolve("run-" + run + ".err")));
        }
    }

    // A killed process's connection lingers on the server until it notices; the slot is busy until then.
    private static void awaitSlotReleased() {
        await().atMost(SLOT_RELEASE_TIMEOUT).until(() -> !slotActive(SLOT));
    }

    private static Map<Integer, Integer> tableContents() throws SQLException {
        Map<Integer, Integer> rows = new HashMap<>();
        try (Connection connection = connect();
                PreparedStatement statement = connection.prepareStatement("SELECT id, val FROM " + TABLE);
                ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                rows.put(result.getInt(1), result.getInt(2));
            }
        }
        return rows;
    }

    /** One printed change. {@code value} is null for a delete. */
    private record Change(EventId id, long xid, char operation, int key, Integer value) {}

    /**
     * Everything the runs printed: the complete lines of every run's file. A run killed while
     * writing can leave its last line torn; that transaction was not confirmed, so a later run
     * prints it again.
     */
    private record Output(List<String> lines, int tornLines) {

        static Output read(Path directory) throws IOException {
            List<String> lines = new ArrayList<>();
            int torn = 0;
            try (Stream<Path> files = Files.list(directory)) {
                for (Path file : files.filter(path -> path.toString().endsWith(".jsonl")).toList()) {
                    // Decoded leniently: a torn line may end in half a UTF-8 character.
                    String text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
                    int end = text.lastIndexOf('\n') + 1;
                    if (end < text.length()) {
                        torn++;
                    }
                    text.substring(0, end).lines().forEach(lines::add);
                }
            }
            return new Output(lines, torn);
        }

        /** Every distinct change, in commit order; a change printed twice must be printed the same. */
        SortedMap<EventId, Change> changes() {
            SortedMap<EventId, Change> changes = new TreeMap<>();
            Map<EventId, String> firstLine = new HashMap<>();
            for (String line : lines) {
                Matcher match = CHANGE.matcher(line);
                if (!match.matches()) {
                    fail("Not a chaos_items change: " + line);
                }
                EventId id = new EventId(Lsn.parse(match.group(1)), Integer.parseInt(match.group(2)));
                String previous = firstLine.putIfAbsent(id, line);
                if (previous != null && !previous.equals(line)) {
                    fail("Change " + id + " was printed differently:\n" + previous + "\n" + line);
                }
                String value = match.group(6);
                changes.put(id, new Change(id, Long.parseLong(match.group(4)), match.group(3).charAt(0),
                        Integer.parseInt(match.group(5)), value == null ? null : Integer.valueOf(value)));
            }
            return changes;
        }

        /** How many distinct changes each transaction has in the output. */
        Map<Long, Integer> changesByXid() {
            Map<Long, Integer> counts = new HashMap<>();
            changes().values().forEach(change -> counts.merge(change.xid(), 1, Integer::sum));
            return counts;
        }

        /** The table as the output describes it: every distinct change applied in commit order. */
        Map<Integer, Integer> replay() {
            Map<Integer, Integer> rows = new HashMap<>();
            for (Change change : changes().values()) {
                switch (change.operation()) {
                    case 'c', 'u' -> rows.put(change.key(), change.value());
                    case 'd' -> rows.remove(change.key());
                    default -> fail("Unexpected operation in " + change);
                }
            }
            return rows;
        }
    }

    /**
     * Commits random transactions of inserts, updates and deletes, one row per statement, until
     * stopped, and remembers how many changes each one made.
     */
    private static final class ChangeWriter implements AutoCloseable {

        private static final int MAX_CHANGES = 20;
        private static final int MAX_PAUSE_MILLIS = 20;
        private static final int MAX_VALUE = 1_000_000;

        private final Map<Long, Integer> changesByXid = new ConcurrentHashMap<>();
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final Future<?> writing;

        private ChangeWriter(Random random) {
            writing = executor.submit(() -> {
                write(random);
                return null;
            });
        }

        static ChangeWriter start(Random random) {
            return new ChangeWriter(random);
        }

        /** Stops after the current transaction; returns the changes of each committed one, by xid. */
        Map<Long, Integer> stop() throws Exception {
            stopped.set(true);
            writing.get(1, TimeUnit.MINUTES);
            return Map.copyOf(changesByXid);
        }

        @Override
        public void close() {
            stopped.set(true);
            executor.shutdownNow();
        }

        private void write(Random random) throws SQLException, InterruptedException {
            List<Integer> live = new ArrayList<>();
            int nextId = 1;
            try (Connection connection = connect();
                    // The 32-bit xid that pgoutput sends, without the epoch.
                    PreparedStatement currentXid = connection.prepareStatement(
                            "SELECT pg_current_xact_id()::text::bigint % 4294967296");
                    PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO " + TABLE + " (id, val) VALUES (?, ?)");
                    PreparedStatement update = connection.prepareStatement(
                            "UPDATE " + TABLE + " SET val = ? WHERE id = ?");
                    PreparedStatement delete = connection.prepareStatement("DELETE FROM " + TABLE + " WHERE id = ?")) {
                connection.setAutoCommit(false);
                while (!stopped.get()) {
                    long xid = queryLong(currentXid);
                    int changes = 1 + random.nextInt(MAX_CHANGES);
                    for (int i = 0; i < changes; i++) {
                        int choice = random.nextInt(10);
                        if (live.isEmpty() || choice < 6) {
                            updateOneRow(insert, nextId, random.nextInt(MAX_VALUE));
                            live.add(nextId++);
                        } else if (choice < 9) {
                            updateOneRow(update, random.nextInt(MAX_VALUE), live.get(random.nextInt(live.size())));
                        } else {
                            int index = random.nextInt(live.size());
                            updateOneRow(delete, live.get(index));
                            live.set(index, live.getLast());
                            live.removeLast();
                        }
                    }
                    connection.commit();
                    changesByXid.put(xid, changes);
                    TimeUnit.MILLISECONDS.sleep(random.nextInt(MAX_PAUSE_MILLIS));
                }
            }
        }

        private static long queryLong(PreparedStatement query) throws SQLException {
            try (ResultSet result = query.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }

        private static void updateOneRow(PreparedStatement statement, int... parameters) throws SQLException {
            for (int i = 0; i < parameters.length; i++) {
                statement.setInt(i + 1, parameters[i]);
            }
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Expected one row changed by " + statement);
            }
        }
    }
}
