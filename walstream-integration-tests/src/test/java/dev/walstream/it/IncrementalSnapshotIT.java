package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.FileSnapshotProgressStore;
import dev.walstream.engine.SnapshotProgress;
import dev.walstream.engine.TableSnapshotRequestResult;
import dev.walstream.engine.TableSnapshotStatus;
import dev.walstream.postgres.SlotManager;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Snapshotting one table again while streaming: the chunks never overwrite a newer change. */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class IncrementalSnapshotIT {

    private static final Duration WAIT = Duration.ofSeconds(120);
    private static final int EXISTING_ROWS = 3_000;
    private static final int CHUNK_SIZE = 100;
    private static final int PARTITIONS = 4;
    private static final int SENTINEL = -1;

    @TempDir
    Path state;

    @Test
    void aSnapshotUnderConcurrentWritesReplaysToTheTable() throws Exception {
        String table = "resnap_items";
        // The slot is created after these rows, so without a snapshot the stream never shows them.
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, val int NOT NULL)",
                "INSERT INTO " + table + " SELECT i, i FROM generate_series(1, " + EXISTING_ROWS + ") i",
                "CREATE PUBLICATION resnap_pub FOR TABLE " + table);
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot("resnap_slot");
        }
        RecordingSink sink = new RecordingSink("recorder");
        // Several partitions, so the order per row is kept across parallel deliveries too.
        SinkConfig partitioned = new SinkConfig(sink, PARTITIONS, 500, RetryPolicy.NONE, Optional.empty());
        CaptureEngine engine = new CaptureEngine(config("resnap_slot", "resnap_pub"), List.of(partitioned),
                CaptureOptions.of(Lsn.ZERO, true, 0));
        EngineRunner runner = EngineRunner.start(engine);
        TableSnapshotStatus finished;
        try (RandomWriter writer = RandomWriter.start(table, EXISTING_ROWS + 1_000, 3)) {
            await().atMost(WAIT).until(() -> engine.status().phase() == CaptureStatus.Phase.STREAMING
                    || !runner.running());
            await().atMost(WAIT).until(() -> writer.transactions() >= 50);

            TableSnapshotRequestResult request = engine.snapshotTable(new TableId("public", table), CHUNK_SIZE);
            assertThat(request.outcome()).as(request.message()).isEqualTo(TableSnapshotRequestResult.Outcome.STARTED);
            assertThat(engine.snapshotTable(new TableId("public", table)).outcome())
                    .isEqualTo(TableSnapshotRequestResult.Outcome.BUSY);
            await().atMost(WAIT).until(() -> !tableSnapshot(engine).state().equals(TableSnapshotStatus.State.RUNNING)
                    || !runner.running());
            finished = tableSnapshot(engine);

            writer.stop();
            execute("INSERT INTO " + table + " VALUES (" + SENTINEL + ", 0)");
            await().atMost(WAIT).until(() -> seen(sink, SENTINEL) && everythingDelivered(engine) || !runner.running());
        } finally {
            runner.stop();
        }

        assertThat(finished.state()).as(finished.failure().orElse("")).isEqualTo(TableSnapshotStatus.State.FINISHED);
        assertThat(finished.chunks()).isGreaterThan(EXISTING_ROWS / CHUNK_SIZE / 2);
        List<ChangeEvent> events = events(sink);
        List<ChangeEvent> reads = events.stream().filter(event -> event.operation() == Operation.READ).toList();
        assertThat(reads).hasSize((int) (finished.rowsRead() - finished.rowsDropped()))
                .allMatch(event -> event.source().snapshot());
        System.out.printf("Table snapshot: %d chunks, %d rows read, %d dropped as changed by the stream%n",
                finished.chunks(), finished.rowsRead(), finished.rowsDropped());
        assertThat(replayInArrivalOrder(events)).isEqualTo(tableContents(table));
    }

    @Test
    void refusesWhatCannotBeReadInChunks() throws Exception {
        publishedTable("resnap_nokey", "id int, val int", "resnap_nokey_pub", "resnap_nokey_slot");
        execute("ALTER TABLE resnap_nokey REPLICA IDENTITY FULL",
                "CREATE TABLE resnap_unpublished (id int PRIMARY KEY)",
                // Ordered by an operator class neither in pg_catalog nor an extension's: a key
                // uses its type's default class, so a type of its own with one.
                "CREATE TYPE public.resnap_pair AS (v int)",
                "CREATE FUNCTION public.resnap_pair_eq(public.resnap_pair, public.resnap_pair) RETURNS bool"
                        + " LANGUAGE sql IMMUTABLE AS 'SELECT $1.v = $2.v'",
                "CREATE OPERATOR public.= (LEFTARG = public.resnap_pair, RIGHTARG = public.resnap_pair,"
                        + " FUNCTION = public.resnap_pair_eq)",
                "CREATE FUNCTION public.resnap_pair_cmp(public.resnap_pair, public.resnap_pair) RETURNS int"
                        + " LANGUAGE sql IMMUTABLE AS 'SELECT btint4cmp($1.v, $2.v)'",
                "CREATE OPERATOR CLASS public.resnap_pair_ops DEFAULT FOR TYPE public.resnap_pair USING btree AS"
                        + " OPERATOR 3 public.=, FUNCTION 1 public.resnap_pair_cmp(public.resnap_pair, public.resnap_pair)",
                "CREATE TABLE resnap_ops (id public.resnap_pair PRIMARY KEY)",
                // Published through its root, but one partition's deletes carry no key.
                "CREATE TABLE resnap_parted (id int PRIMARY KEY) PARTITION BY RANGE (id)",
                "CREATE TABLE resnap_parted_low PARTITION OF resnap_parted FOR VALUES FROM (0) TO (100)",
                "ALTER TABLE resnap_parted_low REPLICA IDENTITY NOTHING",
                "ALTER PUBLICATION resnap_nokey_pub SET (publish_via_partition_root = true)",
                "ALTER PUBLICATION resnap_nokey_pub ADD TABLE resnap_ops, resnap_parted");
        CaptureEngine engine = new CaptureEngine(config("resnap_nokey_slot", "resnap_nokey_pub"),
                List.of(SinkConfig.of(new RecordingSink("r"))), CaptureOptions.of(Lsn.ZERO, true, 0));
        assertThat(engine.snapshotTable(new TableId("public", "resnap_nokey")).outcome())
                .as("before it streams").isEqualTo(TableSnapshotRequestResult.Outcome.NOT_STREAMING);

        EngineRunner runner = EngineRunner.start(engine);
        try {
            await().atMost(WAIT).until(() -> engine.status().phase() == CaptureStatus.Phase.STREAMING);
            TableSnapshotRequestResult noKey = engine.snapshotTable(new TableId("public", "resnap_nokey"));
            TableSnapshotRequestResult unpublished = engine.snapshotTable(new TableId("public", "resnap_unpublished"));

            assertThat(noKey.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.REFUSED);
            assertThat(noKey.message()).contains("no primary key");
            assertThat(unpublished.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.REFUSED);
            assertThat(unpublished.message()).contains("does not publish");
            TableSnapshotRequestResult ops = engine.snapshotTable(new TableId("public", "resnap_ops"));
            assertThat(ops.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.REFUSED);
            assertThat(ops.message()).contains("operator class resnap_pair_ops", "nor installed by an extension");
            TableSnapshotRequestResult parted = engine.snapshotTable(new TableId("public", "resnap_parted"));
            assertThat(parted.outcome()).as(parted.message()).isEqualTo(TableSnapshotRequestResult.Outcome.REFUSED);
            assertThat(parted.message()).contains("Partition public.resnap_parted_low", "REPLICA IDENTITY NOTHING");
            assertThat(engine.status().tableSnapshot()).isEmpty();
        } finally {
            runner.stop();
        }
    }

    @Test
    void aKeyAnExtensionOrdersIsReadInItsOwnOrder() throws Exception {
        execute("CREATE EXTENSION IF NOT EXISTS citext");
        assertReadsInCitextOrder("resnap_citext", "citext", "int", "1", "2");
    }

    @Test
    void aKeyMixingAnExtensionsClassWithAnEnumIsReadInOrder() throws Exception {
        // The enum's class compares anyenum, a type no value can be cast to.
        execute("CREATE EXTENSION IF NOT EXISTS citext", "CREATE TYPE resnap_level AS ENUM ('low', 'high')");
        assertReadsInCitextOrder("resnap_mixed", "citext", "resnap_level", "'low'", "'high'");
    }

    @Test
    void operatorsSomeoneElseAddsToTheExtensionsSchemaAreNeverUsed() throws Exception {
        // A domain over citext, with operators of the same names for it in citext's schema (public),
        // as its owner, or before PostgreSQL 15 anyone, could create: chosen over citext's own if
        // the comparisons were not cast to citext, and failing the snapshot if they ran.
        execute("CREATE EXTENSION IF NOT EXISTS citext",
                "CREATE DOMAIN public.resnap_email AS citext",
                """
                CREATE FUNCTION public.resnap_hostile(public.resnap_email, public.resnap_email) RETURNS boolean
                LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'a planted operator ran'; END$$""",
                "CREATE OPERATOR public.< (LEFTARG = public.resnap_email, RIGHTARG = public.resnap_email,"
                        + " FUNCTION = public.resnap_hostile)",
                "CREATE OPERATOR public.= (LEFTARG = public.resnap_email, RIGHTARG = public.resnap_email,"
                        + " FUNCTION = public.resnap_hostile)",
                "CREATE OPERATOR public.>= (LEFTARG = public.resnap_email, RIGHTARG = public.resnap_email,"
                        + " FUNCTION = public.resnap_hostile)",
                "CREATE OPERATOR public.> (LEFTARG = public.resnap_email, RIGHTARG = public.resnap_email,"
                        + " FUNCTION = public.resnap_hostile)");
        assertReadsInCitextOrder("resnap_domain", "public.resnap_email", "int", "1", "2");
    }

    // citext orders 'a' < 'B' < 'c' < 'D'; text, compared byte by byte, 'B' < 'D' < 'a' < 'c'.
    // Chunks of one row compared as text would skip rows. The key's second column, of type
    // `secondType`, takes `first` and `second` in that order.
    private void assertReadsInCitextOrder(String table, String keyType, String secondType, String first,
            String second) throws Exception {
        execute("CREATE TABLE " + table + " (id " + keyType + ", n " + secondType + ", PRIMARY KEY (id, n))",
                "INSERT INTO " + table + " VALUES ('a', " + first + "), ('B', " + first + "), ('B', " + second
                        + "), ('c', " + first + "), ('D', " + first + ")",
                "CREATE PUBLICATION " + table + "_pub FOR TABLE " + table);
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot(table + "_slot");
        }
        RecordingSink sink = new RecordingSink("recorder");
        CaptureEngine engine = new CaptureEngine(config(table + "_slot", table + "_pub"),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0));
        EngineRunner runner = EngineRunner.start(engine);
        TableSnapshotStatus finished;
        try {
            await().atMost(WAIT).until(() -> engine.status().phase() == CaptureStatus.Phase.STREAMING
                    || !runner.running());
            TableSnapshotRequestResult request = engine.snapshotTable(new TableId("public", table), 1);
            assertThat(request.outcome()).as(request.message()).isEqualTo(TableSnapshotRequestResult.Outcome.STARTED);
            await().atMost(WAIT).until(() -> !tableSnapshot(engine).state().equals(TableSnapshotStatus.State.RUNNING)
                    || !runner.running());
            finished = tableSnapshot(engine);
            await().atMost(WAIT).until(() -> events(sink).size() >= 5 || !runner.running());
        } finally {
            runner.stop();
        }

        assertThat(finished.state()).as(finished.failure().orElse("")).isEqualTo(TableSnapshotStatus.State.FINISHED);
        assertThat(events(sink)).extracting(event -> event.after().orElseThrow().values().get("id"))
                .containsExactly(new ColumnValue.TextValue("a"), new ColumnValue.TextValue("B"),
                        new ColumnValue.TextValue("B"), new ColumnValue.TextValue("c"), new ColumnValue.TextValue("D"));
    }

    @Test
    void anIncrementalInitialSnapshotResumesWhereAStoppedRunLeftIt() throws Exception {
        int first = 1_500;
        int second = 30_000;
        execute("CREATE TABLE resinit_a (id int PRIMARY KEY, val int NOT NULL)",
                "CREATE TABLE resinit_b (id int PRIMARY KEY, val int NOT NULL)",
                "INSERT INTO resinit_a SELECT i, i FROM generate_series(1, " + first + ") i",
                "INSERT INTO resinit_b SELECT i, i FROM generate_series(1, " + second + ") i",
                "CREATE PUBLICATION resinit_pub FOR TABLE resinit_a, resinit_b");
        Path progressFile = state.resolve("snapshot.progress");
        FileSnapshotProgressStore progress = new FileSnapshotProgressStore(progressFile);
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)
                .withSnapshotProgressFile(Optional.of(progressFile)).withIncrementalSnapshot(true);
        TableId b = new TableId("public", "resinit_b");

        // The first run: stopped once some of the second table is delivered.
        RecordingSink before = new RecordingSink("before");
        CaptureEngine engine = new CaptureEngine(config("resinit_slot", "resinit_pub"), List.of(SinkConfig.of(before)),
                options);
        EngineRunner runner = EngineRunner.start(engine);
        try {
            await().atMost(WAIT).until(() -> progress.load()
                    .filter(saved -> saved.current().equals(b) && saved.after().isPresent())
                    .isPresent() || !runner.running());
        } finally {
            runner.stop();
        }
        Optional<SnapshotProgress> left = progress.load();
        assertThat(left).as("the second table was not finished yet").isPresent();
        int resumedAfter = left.flatMap(SnapshotProgress::after).map(key -> Integer.parseInt(key.getFirst())).orElse(0);
        assertThat(resumedAfter).isPositive();

        // The second run reads on from there, and only from there.
        RecordingSink after = new RecordingSink("after");
        CaptureEngine resumed = new CaptureEngine(config("resinit_slot", "resinit_pub"), List.of(SinkConfig.of(after)),
                options);
        EngineRunner resumedRunner = EngineRunner.start(resumed);
        try {
            await().atMost(WAIT).until(() -> !Files.exists(progressFile) && everythingDelivered(resumed)
                    || !resumedRunner.running());
        } finally {
            resumedRunner.stop();
        }

        List<ChangeEvent> secondRun = reads(after);
        assertThat(secondRun).allMatch(event -> event.source().table().equals(b));
        assertThat(secondRun).allMatch(event -> intValue(event.key(), "id") > resumedAfter);
        Set<Integer> readA = new HashSet<>();
        Set<Integer> readB = new HashSet<>();
        for (ChangeEvent event : concat(reads(before), secondRun)) {
            (event.source().table().equals(b) ? readB : readA).add(intValue(event.key(), "id"));
        }
        assertThat(readA).hasSize(first);
        assertThat(readB).hasSize(second);
        System.out.printf("Incremental initial snapshot: stopped after key %d of %s, %d rows read on resume%n",
                resumedAfter, left.map(SnapshotProgress::current).orElse(b), secondRun.size());
    }

    private static List<ChangeEvent> reads(RecordingSink sink) {
        return events(sink).stream().filter(event -> event.operation() == Operation.READ).toList();
    }

    private static List<ChangeEvent> concat(List<ChangeEvent> first, List<ChangeEvent> second) {
        List<ChangeEvent> all = new java.util.ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    private static TableSnapshotStatus tableSnapshot(CaptureEngine engine) {
        return engine.status().tableSnapshot().orElseThrow();
    }

    private static boolean everythingDelivered(CaptureEngine engine) {
        CaptureStatus status = engine.status();
        return status.deliveredLsn().equals(status.receivedLsn());
    }

    private static List<ChangeEvent> events(RecordingSink sink) {
        return sink.transactions().stream().flatMap(batch -> batch.events().stream()).toList();
    }

    private static boolean seen(RecordingSink sink, int id) {
        return events(sink).stream().anyMatch(event -> event.key().get("id") instanceof IntegerValue value
                && value.value() == id);
    }

    /**
     * The table as a consumer that applies each event as it arrives would keep it: a {@code READ}
     * as an upsert. Applying in arrival order rather than by id also checks the order per row
     * across partitions.
     */
    private static Map<Integer, Integer> replayInArrivalOrder(List<ChangeEvent> events) {
        Set<EventId> applied = new HashSet<>();
        Map<Integer, Integer> rows = new HashMap<>();
        for (ChangeEvent event : events) {
            if (!applied.add(event.id())) {
                continue;
            }
            int id = intValue(event.key(), "id");
            switch (event.operation()) {
                case READ, INSERT, UPDATE -> rows.put(id, intValue(event.after().orElseThrow().values(), "val"));
                case DELETE -> rows.remove(id);
                case TRUNCATE -> rows.clear();
            }
        }
        return rows;
    }

    private static int intValue(Map<String, ColumnValue> values, String column) {
        return (int) ((IntegerValue) values.get(column)).value();
    }

    private static Map<Integer, Integer> tableContents(String table) throws SQLException {
        Map<Integer, Integer> rows = new HashMap<>();
        try (Connection connection = connect();
                PreparedStatement statement = connection.prepareStatement("SELECT id, val FROM " + table);
                ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                rows.put(result.getInt(1), result.getInt(2));
            }
        }
        return rows;
    }
}
