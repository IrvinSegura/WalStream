package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;

import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.SlotManager;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Not a test: captures the golden files of {@code walstream-pgoutput} (one real message per file)
 * from the PostgreSQL version that Testcontainers runs. Skipped unless asked for:
 *
 * <pre>{@code
 * ./gradlew :walstream-integration-tests:test --tests '*GoldenFileCapture' \
 *     -Pwalstream.golden.dir=$PWD/walstream-pgoutput/src/test/resources/golden
 * }</pre>
 *
 * <p>LSNs, OIDs, xids and timestamps change on every capture, so the decoder's golden tests must
 * be updated to the new values after a recapture.
 */
@EnabledIfSystemProperty(named = GoldenFileCapture.DIR_PROPERTY, matches = ".+")
@Timeout(300)
class GoldenFileCapture {

    static final String DIR_PROPERTY = "walstream.golden.dir";

    private static final String PUBLICATION = "golden_pub";
    // A non-transactional message written after each scenario marks the end of its messages.
    private static final String END_PREFIX = "walstream-golden-end";

    private static final PgOutputDecoder DECODER = new PgOutputDecoder();
    private static Path dir;

    /** SQL that runs on one connection, so it can hold session state such as an origin. */
    @FunctionalInterface
    private interface Scenario {
        void run(Statement statement) throws SQLException;
    }

    @BeforeAll
    static void createSchema() throws Exception {
        dir = Files.createDirectories(Path.of(System.getProperty(DIR_PROPERTY)));
        execute("CREATE TYPE golden_mood AS ENUM ('happy', 'sad')",
                "CREATE TABLE golden_items (id int PRIMARY KEY, name text NOT NULL, note text)",
                "CREATE TABLE golden_audit (id int PRIMARY KEY, amount numeric(12, 2) NOT NULL, tags text[])",
                "ALTER TABLE golden_audit REPLICA IDENTITY FULL",
                // EXTERNAL: stored out of line and uncompressed, so an unchanged body is not resent.
                "CREATE TABLE golden_docs (id int PRIMARY KEY, title text NOT NULL, body text NOT NULL)",
                "ALTER TABLE golden_docs ALTER COLUMN body SET STORAGE EXTERNAL",
                "CREATE TABLE golden_moods (id int PRIMARY KEY, mood golden_mood NOT NULL)",
                "CREATE PUBLICATION " + PUBLICATION
                        + " FOR TABLE golden_items, golden_audit, golden_docs, golden_moods");
    }

    @Test
    void capture() throws Exception {
        List<RawMessage> basic = capture("golden_basic", statements(
                "INSERT INTO golden_items VALUES (1, 'keyboard', NULL)",
                "UPDATE golden_items SET name = 'mechanical keyboard', note = 'ünïcödé ✓' WHERE id = 1",
                "UPDATE golden_items SET id = 2 WHERE id = 1",
                "DELETE FROM golden_items WHERE id = 2"));
        save(basic, 'B', 0, "begin");
        save(basic, 'R', 0, "relation");
        save(basic, 'I', 0, "insert");
        save(basic, 'C', 0, "commit");
        save(basic, 'U', 0, "update");
        save(basic, 'U', 1, "update-key");
        save(basic, 'D', 0, "delete");

        List<RawMessage> full = capture("golden_full", statements(
                "INSERT INTO golden_audit VALUES (1, 12.50, '{a,b}')",
                "UPDATE golden_audit SET amount = 13.75 WHERE id = 1",
                "DELETE FROM golden_audit WHERE id = 1"));
        save(full, 'R', 0, "relation-full");
        save(full, 'U', 0, "update-full");
        save(full, 'D', 0, "delete-full");

        List<RawMessage> toast = capture("golden_toast", statements(
                "INSERT INTO golden_docs SELECT 1, 'draft', string_agg(md5(i::text), '') FROM generate_series(1, 100) i",
                "UPDATE golden_docs SET title = 'final' WHERE id = 1"));
        save(toast, 'U', 0, "update-unchanged-toast");

        save(capture("golden_type", statements("INSERT INTO golden_moods VALUES (1, 'happy')")), 'Y', 0, "type");

        save(capture("golden_truncate", statements("TRUNCATE golden_items, golden_audit RESTART IDENTITY CASCADE")),
                'T', 0, "truncate");

        List<RawMessage> messages = capture("golden_messages", statements(
                "SELECT pg_logical_emit_message(true, 'walstream', 'hello')",
                "SELECT pg_logical_emit_message(false, 'walstream', '\\xff00'::bytea)"));
        save(messages, 'M', 0, "message-transactional");
        save(messages, 'M', 1, "message-non-transactional");

        // A transaction replayed from another server carries its origin's name and position.
        save(capture("golden_origin", statement -> {
            statement.execute("SELECT pg_replication_origin_create('golden_origin')");
            statement.execute("SELECT pg_replication_origin_session_setup('golden_origin')");
            statement.getConnection().setAutoCommit(false);
            statement.execute("SELECT pg_replication_origin_xact_setup('0/ABCDEF', '2026-11-24 12:00:00+00')");
            statement.execute("INSERT INTO golden_items VALUES (3, 'replayed', NULL)");
            statement.getConnection().commit();
            statement.getConnection().setAutoCommit(true);
            statement.execute("SELECT pg_replication_origin_session_reset()");
        }), 'O', 0, "origin");
    }

    private static Scenario statements(String... sql) {
        return statement -> {
            for (String each : sql) {
                statement.execute(each);
            }
        };
    }

    /** Runs the scenario with a new slot and returns every message it produced. */
    private static List<RawMessage> capture(String slot, Scenario scenario) throws Exception {
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            SlotManager slots = new SlotManager(connection);
            slots.ensureSlot(slot);
            try {
                scenario.run(statement);
                statement.execute("SELECT pg_logical_emit_message(false, '" + END_PREFIX + "', '')");
                return StreamCollector.collect(config(slot, PUBLICATION),
                        received -> received.stream().anyMatch(GoldenFileCapture::isEnd));
            } finally {
                slots.dropSlot(slot);
            }
        }
    }

    private static boolean isEnd(RawMessage message) {
        return message.type() == 'M'
                && DECODER.decode(message.buffer()) instanceof LogicalMessage logical
                && logical.prefix().equals(END_PREFIX);
    }

    /** Writes the {@code occurrence}-th message of {@code type} (from 0) to {@code <name>.bin}. */
    private static void save(List<RawMessage> messages, char type, int occurrence, String name) throws Exception {
        RawMessage message = messages.stream()
                .filter(each -> each.type() == type)
                .skip(occurrence)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No " + type + " message #" + occurrence + " for " + name));
        Files.write(dir.resolve(name + ".bin"), message.data());
    }
}
