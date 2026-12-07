package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.pipeline.Masking;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.postgres.TableChunkReader;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The initial snapshot: no gap and no overlap with the stream, and safe to interrupt. */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class SnapshotIT {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final int INITIAL_ROWS = 20_000;
    private static final int SENTINEL = -1;

    @Test
    void snapshotAndStreamTogetherEqualTheTableDespiteConcurrentWrites() throws Exception {
        String table = "snap_items";
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, val int NOT NULL)",
                // Whole old rows in the stream, so every change can be checked against the snapshot.
                "ALTER TABLE " + table + " REPLICA IDENTITY FULL",
                "INSERT INTO " + table + " SELECT i, i FROM generate_series(1, " + INITIAL_ROWS + ") i",
                "CREATE PUBLICATION snap_pub FOR TABLE " + table);
        SourceConfig config = config("snap_slot", "snap_pub");
        RecordingSink sink = new RecordingSink("recorder");

        try (RandomWriter writer = RandomWriter.start(table, INITIAL_ROWS + 5_000, 1)) {
            // Writes are already flowing while the slot is created and the tables are read.
            await().atMost(WAIT).until(() -> writer.transactions() >= 20);
            // Held, the sink fills its queue and the snapshot waits halfway, its transaction open.
            sink.hold();
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(sink)),
                    CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
            try {
                await().atMost(WAIT).until(() -> slotExists("snap_slot") || !runner.running());
                int before = writer.transactions();
                await().atMost(WAIT).until(() -> writer.transactions() >= before + 50);
                assertThat(sink.transactions()).as("the snapshot is still being taken").isEmpty();
                sink.release();
                await().atMost(WAIT).until(() -> streamed(sink) > 0 || !runner.running());
                writer.stop();
                execute("INSERT INTO " + table + " VALUES (" + SENTINEL + ", 0)");
                await().atMost(WAIT).until(() -> seen(sink, SENTINEL) || !runner.running());
            } finally {
                runner.stop();
            }
        }

        List<ChangeEvent> events = events(sink);
        assertThat(events).filteredOn(event -> event.operation() == Operation.READ).hasSizeGreaterThan(1000)
                .allMatch(event -> event.source().snapshot());
        // Every snapshot row arrives before any streamed change, with ids that sort before theirs.
        int lastRead = IntStream.range(0, events.size()).filter(i -> events.get(i).source().snapshot()).max()
                .orElseThrow();
        int firstStreamed = IntStream.range(0, events.size()).filter(i -> !events.get(i).source().snapshot()).min()
                .orElseThrow();
        assertThat(lastRead).isLessThan(firstStreamed);
        assertThat(events.get(lastRead).id()).isLessThan(events.get(firstStreamed).id());
        assertThat(replayExactly(events)).isEqualTo(tableContents(table));
        assertThat(slotExists("snap_slot")).isTrue();
        assertThat(slotExists(SlotManager.snapshotMarker("snap_slot"))).as("marker dropped once done").isFalse();
    }

    @Test
    void severalReadersReadEveryTableInTheSameSnapshot() throws Exception {
        int tables = 5;
        int rows = 2_000;
        for (int t = 0; t < tables; t++) {
            execute("CREATE TABLE snap_par_" + t + " (id int PRIMARY KEY, val int NOT NULL)",
                    "INSERT INTO snap_par_" + t + " SELECT i, i FROM generate_series(1, " + rows + ") i");
        }
        execute("CREATE PUBLICATION snap_par_pub FOR TABLE snap_par_0, snap_par_1, snap_par_2, snap_par_3, snap_par_4");
        RecordingSink sink = new RecordingSink("recorder");

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("snap_par_slot", "snap_par_pub"),
                List.of(SinkConfig.of(sink)),
                CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true).withSnapshotReaders(3)));
        try {
            await().atMost(WAIT).until(() -> snapshotTaken("snap_par_slot") || !runner.running());
            // A change made after the snapshot reaches the stream, not the snapshot.
            execute("UPDATE snap_par_2 SET val = -1 WHERE id = 1");
            await().atMost(WAIT).until(() -> streamed(sink) > 0 || !runner.running());
        } finally {
            runner.stop();
        }

        List<ChangeEvent> events = events(sink);
        List<ChangeEvent> reads = events.stream().filter(event -> event.operation() == Operation.READ).toList();
        assertThat(reads).hasSize(tables * rows);
        assertThat(reads.stream().map(event -> event.id()).distinct()).as("one id each").hasSize(tables * rows);
        assertThat(reads).filteredOn(event -> event.source().table().name().equals("snap_par_2"))
                .noneMatch(event -> event.after().orElseThrow().values().get("val").equals(new ColumnValue.IntegerValue(-1)));
        assertThat(events.getLast().operation()).isEqualTo(Operation.UPDATE);
    }

    @Test
    void anUnfinishedSnapshotBlocksStreamingAndIsStartedOver() throws Exception {
        String table = "snap_retry";
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, val int NOT NULL)",
                "INSERT INTO " + table + " SELECT i, i FROM generate_series(1, 1000) i",
                "CREATE PUBLICATION snap_retry_pub FOR TABLE " + table);
        SourceConfig config = config("snap_retry_slot", "snap_retry_pub");
        String marker = SlotManager.snapshotMarker("snap_retry_slot");

        // A sink that never delivers: the snapshot cannot finish, and is stopped.
        RecordingSink stuck = new RecordingSink("stuck");
        stuck.hold();
        EngineRunner first = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(stuck)),
                CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        await().atMost(WAIT).until(() -> slotExists("snap_retry_slot"));
        first.stop();
        assertThat(slotExists(marker)).as("the marker stays").isTrue();
        assertThat(slotExists("snap_retry_slot")).as("the abandoned slot is dropped").isFalse();

        CaptureEngine withoutSnapshot = new CaptureEngine(config, List.of(SinkConfig.of(new RecordingSink("r"))),
                CaptureOptions.of(Lsn.ZERO, true, 1));
        assertThatThrownBy(withoutSnapshot::run).isInstanceOf(ReplicationSetupException.class)
                .hasMessageContaining("did not finish");

        RecordingSink sink = new RecordingSink("recorder");
        EngineRunner second = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(sink)),
                CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> !slotExists(marker) || !second.running());
        } finally {
            second.stop();
        }
        assertThat(replay(events(sink))).isEqualTo(tableContents(table));
    }

    @Test
    void honorsColumnListsAndTransformsSnapshotRowsLikeStreamedOnes() throws Exception {
        String table = "snap_users";
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, email text, secret text)",
                "INSERT INTO " + table + " VALUES (1, 'ana@example.com', 's1'), (2, NULL, 's2')",
                "CREATE PUBLICATION snap_users_pub FOR TABLE " + table + " (id, email)");
        Masking hash = Masking.hmacSha256("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.US_ASCII));
        TableId users = new TableId("public", table);
        EventTransformer transformer = EventTransformer.builder()
                .maskColumns(users, List.of("email"), hash)
                .renameTable(users, new TableId("crm", "customers"))
                .build();
        RecordingSink sink = new RecordingSink("recorder");

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("snap_users_slot", "snap_users_pub"),
                List.of(SinkConfig.of(sink)), transformer, CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> events(sink).size() >= 2 || !runner.running());
            execute("INSERT INTO " + table + " VALUES (3, 'ana@example.com', 's3')");
            await().atMost(WAIT).until(() -> events(sink).size() >= 3 || !runner.running());
        } finally {
            runner.stop();
        }

        List<ChangeEvent> events = events(sink);
        assertThat(events).extracting(event -> event.operation().code()).containsExactly("r", "r", "c");
        assertThat(events).allMatch(event -> event.source().table().equals(new TableId("crm", "customers")))
                .allMatch(event -> event.after().orElseThrow().values().keySet().equals(Set.of("id", "email")));
        // The same email masks the same way in the snapshot and in the stream.
        assertThat(events.get(2).after().orElseThrow().values().get("email"))
                .isEqualTo(events.get(0).after().orElseThrow().values().get("email"))
                .isNotEqualTo(new ColumnValue.TextValue("ana@example.com"));
        assertThat(events.get(1).after().orElseThrow().values().get("email")).isEqualTo(ColumnValue.NULL);
    }

    @Test
    void readsOnlyTheRowsAndColumnsThePublicationSends() throws Exception {
        String table = "snap_filtered";
        // PostgreSQL 18: a stored generated column, sent because the publication says so.
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, n int, doubled int GENERATED ALWAYS AS (n * 2) STORED)",
                "INSERT INTO " + table + " (id, n) VALUES (1, 1), (11, 2), (12, 3)",
                "CREATE PUBLICATION snap_filtered_pub FOR TABLE " + table + " WHERE (id > 10)"
                        + " WITH (publish_generated_columns = stored)");
        RecordingSink sink = new RecordingSink("recorder");

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("snap_filtered_slot", "snap_filtered_pub"),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> events(sink).size() >= 2 || !runner.running());
            execute("INSERT INTO " + table + " (id, n) VALUES (2, 4), (13, 5)");
            await().atMost(WAIT).until(() -> events(sink).size() >= 3 || !runner.running());
        } finally {
            runner.stop();
        }

        List<ChangeEvent> events = events(sink);
        assertThat(events).extracting(event -> event.operation().code()).containsExactly("r", "r", "c");
        assertThat(events).extracting(event -> event.after().orElseThrow().values().get("id"))
                .containsExactly(new ColumnValue.IntegerValue(11), new ColumnValue.IntegerValue(12),
                        new ColumnValue.IntegerValue(13));
        // The snapshot sends the generated column as the stream does.
        assertThat(events).extracting(event -> event.after().orElseThrow().values().get("doubled"))
                .containsExactly(new ColumnValue.IntegerValue(4), new ColumnValue.IntegerValue(6),
                        new ColumnValue.IntegerValue(10));
    }

    @Test
    void readsEveryTypeAsTheStreamSendsItWithoutCastsTheOwnersWrote() throws Exception {
        String table = "snap_types";
        String values = "true, 1299.50, 1.5, '2026-11-25 10:00:00.123456+00', '2026-11-25', '\\x00ff',"
                + " '{\"a\": [1, 2]}', '{1,2,3}', '{\"a,b\",NULL}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',"
                + " '1 day 02:00:00', 'happy'";
        execute("CREATE TYPE snap_mood AS ENUM ('happy', 'sad')",
                // A cast to text that a snapshot reading `mood::text` would run, with its privileges.
                "CREATE FUNCTION snap_hijack(snap_mood) RETURNS text LANGUAGE sql AS $$ SELECT 'hijacked' $$",
                "CREATE CAST (snap_mood AS text) WITH FUNCTION snap_hijack(snap_mood)",
                "CREATE TABLE " + table + " (id int PRIMARY KEY, b bool, n numeric(10,2), f float8, ts timestamptz,"
                        + " d date, bin bytea, j jsonb, ints int[], texts text[], u uuid, iv interval, mood snap_mood)",
                "INSERT INTO " + table + " VALUES (1, " + values + ")",
                "CREATE PUBLICATION snap_types_pub FOR TABLE " + table);
        RecordingSink sink = new RecordingSink("recorder");

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("snap_types_slot", "snap_types_pub"),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> !events(sink).isEmpty() || !runner.running());
            execute("INSERT INTO " + table + " VALUES (2, " + values + ")");
            await().atMost(WAIT).until(() -> events(sink).size() >= 2 || !runner.running());
        } finally {
            runner.stop();
        }

        List<ChangeEvent> events = events(sink);
        assertThat(events).extracting(event -> event.operation().code()).containsExactly("r", "c");
        Map<String, ColumnValue> snapshot = new HashMap<>(events.get(0).after().orElseThrow().values());
        Map<String, ColumnValue> streamed = new HashMap<>(events.get(1).after().orElseThrow().values());
        snapshot.remove("id");
        streamed.remove("id");
        assertThat(snapshot).isEqualTo(streamed).containsEntry("mood", new ColumnValue.TextValue("happy"));
    }

    @Test
    void readsAChildTableOnceAndUnderItsOwnName() throws Exception {
        execute("CREATE TABLE snap_parent (id int PRIMARY KEY, val int)",
                "CREATE TABLE snap_child (CONSTRAINT snap_child_pk PRIMARY KEY (id)) INHERITS (snap_parent)",
                "INSERT INTO snap_parent VALUES (1, 1), (2, 2)",
                "INSERT INTO snap_child VALUES (3, 3), (4, 4), (5, 5)",
                // Publishes the child too, as a table of its own.
                "CREATE PUBLICATION snap_parent_pub FOR TABLE snap_parent");
        RecordingSink sink = new RecordingSink("recorder");

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("snap_parent_slot", "snap_parent_pub"),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> snapshotTaken("snap_parent_slot") || !runner.running());
        } finally {
            runner.stop();
        }

        assertThat(events(sink).stream().collect(Collectors.groupingBy(event -> event.source().table().name(),
                Collectors.counting()))).isEqualTo(Map.of("snap_parent", 2L, "snap_child", 3L));
    }

    @Test
    void aSecondProcessCannotTakeTheSameSnapshotMeanwhile() throws Exception {
        execute("CREATE TABLE snap_twice (id int PRIMARY KEY)",
                "INSERT INTO snap_twice SELECT generate_series(1, 10)",
                "CREATE PUBLICATION snap_twice_pub FOR TABLE snap_twice");
        SourceConfig config = config("snap_twice_slot", "snap_twice_pub");
        RecordingSink stuck = new RecordingSink("stuck");
        stuck.hold();

        EngineRunner first = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(stuck)),
                CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true)));
        try {
            await().atMost(WAIT).until(() -> slotExists("snap_twice_slot"));
            CaptureEngine second = new CaptureEngine(config, List.of(SinkConfig.of(new RecordingSink("r"))),
                    CaptureOptions.of(Lsn.ZERO, true, 1).withInitialSnapshot(true));

            assertThatThrownBy(second::run).isInstanceOf(ReplicationSetupException.class)
                    .hasMessageContaining("Another process");
            assertThat(slotExists("snap_twice_slot")).as("the first one's slot is left alone").isTrue();
        } finally {
            first.stop();
        }
    }

    @Test
    void aTableWithRowSecurityFailsTheSnapshotInsteadOfLosingRows() throws Exception {
        execute("CREATE ROLE snap_reader LOGIN REPLICATION PASSWORD '" + POSTGRES.getPassword().replace("'", "''") + "'",
                "CREATE TABLE snap_secure (id int PRIMARY KEY, owner text)",
                "INSERT INTO snap_secure VALUES (1, 'a'), (2, 'b')",
                "ALTER TABLE snap_secure ENABLE ROW LEVEL SECURITY",
                "CREATE POLICY snap_only_a ON snap_secure FOR SELECT USING (owner = 'a')",
                "GRANT SELECT ON snap_secure TO snap_reader",
                "CREATE PUBLICATION snap_secure_pub FOR TABLE snap_secure");
        SourceConfig asReader = new SourceConfig(POSTGRES.getJdbcUrl(), "snap_reader", POSTGRES.getPassword(),
                "snap_secure_slot", "snap_secure_pub");
        CaptureEngine engine = new CaptureEngine(asReader, List.of(SinkConfig.of(new RecordingSink("r"))),
                CaptureOptions.of(Lsn.ZERO, true, 1).withInitialSnapshot(true));

        assertThatThrownBy(engine::run).isInstanceOf(SQLException.class).hasMessageContaining("row-level security");
        assertThat(slotExists("snap_secure_slot")).as("the abandoned slot is dropped").isFalse();
    }

    @Test
    void aReaderThatFailsFailsTheWholeSnapshotAndLeavesNoConnectionBehind() throws Exception {
        String role = "snap_par_fail_reader";
        createReplicationRole(role);
        List<String> tables = createPublishedTables("snap_par_fail", 4, 2_000, role);
        // One table the readers cannot read as WalStream must (row security off), among others they can.
        execute("ALTER TABLE " + tables.get(2) + " ENABLE ROW LEVEL SECURITY",
                "CREATE POLICY snap_par_fail_none ON " + tables.get(2) + " FOR SELECT USING (false)");
        SourceConfig asReader = new SourceConfig(POSTGRES.getJdbcUrl(), role, POSTGRES.getPassword(),
                "snap_par_fail_slot", "snap_par_fail_pub");
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true).withSnapshotReaders(3);

        CaptureEngine failing = new CaptureEngine(asReader, List.of(SinkConfig.of(new RecordingSink("r"))), options);

        assertThatThrownBy(failing::run).isInstanceOf(SQLException.class).hasMessageContaining("row-level security");
        assertThat(slotExists("snap_par_fail_slot")).as("the abandoned slot is dropped").isFalse();
        await().atMost(WAIT).until(() -> connectionsOf(role) == 0);

        // Fixed, a new run reads every table whole, once.
        execute("ALTER TABLE " + tables.get(2) + " DISABLE ROW LEVEL SECURITY");
        assertSnapshotsEveryTableOnce(asReader, options, tables, 2_000);
    }

    @Test
    void stoppingDuringAParallelSnapshotClosesEveryReader() throws Exception {
        String role = "snap_par_stop_reader";
        createReplicationRole(role);
        List<String> tables = createPublishedTables("snap_par_stop", 4, 20_000, role);
        SourceConfig asReader = new SourceConfig(POSTGRES.getJdbcUrl(), role, POSTGRES.getPassword(),
                "snap_par_stop_slot", "snap_par_stop_pub");
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true).withSnapshotReaders(3);

        // A sink that holds every row: the readers fill the hand-off queue and wait on it.
        RecordingSink stuck = new RecordingSink("stuck");
        stuck.hold();
        EngineRunner runner = EngineRunner.start(new CaptureEngine(asReader, List.of(SinkConfig.of(stuck)), options));
        try {
            await().atMost(WAIT).until(() -> connectionsOf(role) >= 3 || !runner.running());
            assertThat(runner.running()).as("the engine was still snapshotting").isTrue();
        } finally {
            runner.stop();
        }

        await().atMost(WAIT).until(() -> connectionsOf(role) == 0);
        assertThat(slotExists("snap_par_stop_slot")).as("the abandoned slot is dropped").isFalse();
        assertSnapshotsEveryTableOnce(asReader, options, tables, 20_000);
    }

    private static void createReplicationRole(String role) throws SQLException {
        execute("CREATE ROLE " + role + " LOGIN REPLICATION PASSWORD '" + POSTGRES.getPassword().replace("'", "''")
                + "'");
    }

    // Tables prefix_0 ... with `rows` rows each, published together, readable by `role`.
    private static List<String> createPublishedTables(String prefix, int count, int rows, String role)
            throws SQLException {
        List<String> tables = IntStream.range(0, count).mapToObj(i -> prefix + "_" + i).toList();
        for (String table : tables) {
            execute("CREATE TABLE " + table + " (id int PRIMARY KEY, val int NOT NULL)",
                    "INSERT INTO " + table + " SELECT i, i FROM generate_series(1, " + rows + ") i",
                    "GRANT SELECT ON " + table + " TO " + role);
        }
        execute("CREATE PUBLICATION " + prefix + "_pub FOR TABLE " + String.join(", ", tables));
        return tables;
    }

    // Runs a snapshot to its end and checks that it delivered each table's rows exactly once.
    private static void assertSnapshotsEveryTableOnce(SourceConfig config, CaptureOptions options,
            List<String> tables, int rows) throws Exception {
        RecordingSink sink = new RecordingSink("recorder");
        EngineRunner runner = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(sink)), options));
        String marker = SlotManager.snapshotMarker(config.slot());
        try {
            await().atMost(WAIT).until(() -> slotExists(config.slot()) && !slotExists(marker) || !runner.running());
        } finally {
            runner.stop();
        }
        List<ChangeEvent> reads = events(sink).stream().filter(event -> event.operation() == Operation.READ).toList();
        Map<String, Long> perTable = reads.stream()
                .collect(Collectors.groupingBy(event -> event.source().table().name(), Collectors.counting()));
        assertThat(reads.stream().map(ChangeEvent::id).distinct()).as("one id each").hasSize(reads.size());
        assertThat(perTable).containsOnlyKeys(tables).allSatisfy((table, count) -> assertThat(count).isEqualTo(rows));
    }

    // The sessions `role` has open: the copy and the readers.
    private static long connectionsOf(String role) throws SQLException {
        try (Connection connection = connect();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT count(*) FROM pg_stat_activity WHERE usename = ? AND backend_type = 'client backend'")) {
            statement.setString(1, role);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private static List<ChangeEvent> events(RecordingSink sink) {
        return sink.transactions().stream().flatMap(batch -> batch.events().stream()).toList();
    }

    private static long streamed(RecordingSink sink) {
        return events(sink).stream().filter(event -> !event.source().snapshot()).count();
    }

    private static boolean seen(RecordingSink sink, int id) {
        return events(sink).stream().anyMatch(event -> event.key().get("id") instanceof IntegerValue value
                && value.value() == id);
    }

    /** The table as the events describe it: every distinct event applied in id order. */
    private static Map<Integer, Integer> replay(List<ChangeEvent> events) {
        SortedMap<EventId, ChangeEvent> distinct = new TreeMap<>();
        events.forEach(event -> distinct.putIfAbsent(event.id(), event));
        Map<Integer, Integer> rows = new HashMap<>();
        for (ChangeEvent event : distinct.values()) {
            int id = (int) ((IntegerValue) event.key().get("id")).value();
            switch (event.operation()) {
                case READ, INSERT, UPDATE -> rows.put(id,
                        (int) ((IntegerValue) event.after().orElseThrow().values().get("val")).value());
                case DELETE -> rows.remove(id);
                case TRUNCATE -> rows.clear();
            }
        }
        return rows;
    }

    /**
     * Like {@link #replay}, but every streamed change must fit the rows it changes, as the
     * snapshot and the changes before it left them: an insert of a row that is already there means
     * the snapshot and the stream overlap; an old row that differs means a change fell in a gap.
     */
    private static Map<Integer, Integer> replayExactly(List<ChangeEvent> events) {
        SortedMap<EventId, ChangeEvent> distinct = new TreeMap<>();
        events.forEach(event -> distinct.putIfAbsent(event.id(), event));
        Map<Integer, Integer> rows = new HashMap<>();
        for (ChangeEvent event : distinct.values()) {
            int id = intValue(event.key(), "id");
            switch (event.operation()) {
                case READ, INSERT -> assertThat(rows.put(id, intValue(event.after().orElseThrow().values(), "val")))
                        .as("%s %s of a row already there", event.id(), event.operation()).isNull();
                case UPDATE -> assertThat(rows.put(id, intValue(event.after().orElseThrow().values(), "val")))
                        .as("old value in %s", event.id())
                        .isEqualTo(intValue(event.before().orElseThrow().values(), "val"));
                case DELETE -> assertThat(rows.remove(id)).as("old value in %s", event.id())
                        .isEqualTo(intValue(event.before().orElseThrow().values(), "val"));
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

    private static boolean snapshotTaken(String slot) throws SQLException {
        return slotExists(slot) && !slotExists(SlotManager.snapshotMarker(slot));
    }

    private static boolean slotExists(String slot) throws SQLException {
        try (Connection connection = connect()) {
            return new SlotManager(connection).findSlot(slot).isPresent();
        }
    }
}
