package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.Operation;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.postgres.SlotManager;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.security.SecureRandom;
import java.sql.Connection;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Large values stored out of line (TOAST) and every kind of replica identity, against a real
 * PostgreSQL: what {@code before}, {@code after}, {@code key} and {@code unchangedToast} hold.
 */
@Timeout(120)
class ToastAndReplicaIdentityIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    // Random hex does not compress, and with STORAGE EXTERNAL anything over about 2 kB is stored
    // out of line: exactly the values an update leaves out when they do not change.
    private static final String LARGE = HexFormat.of().formatHex(randomBytes(8 * 1024));

    @Test
    void anUnchangedLargeValueIsListedWithTheDefaultIdentityAndFilledInWithFull() throws Exception {
        execute("CREATE TABLE toast_default (id int PRIMARY KEY, body text, title text)",
                "CREATE TABLE toast_full (id int PRIMARY KEY, body text, title text)",
                "ALTER TABLE toast_default ALTER COLUMN body SET STORAGE EXTERNAL",
                "ALTER TABLE toast_full ALTER COLUMN body SET STORAGE EXTERNAL",
                "ALTER TABLE toast_full REPLICA IDENTITY FULL",
                "INSERT INTO toast_default VALUES (1, '" + LARGE + "', 'a')",
                "INSERT INTO toast_full VALUES (1, '" + LARGE + "', 'a')",
                "CREATE PUBLICATION toast_pub FOR TABLE toast_default, toast_full");
        createSlot("toast_slot");
        execute("UPDATE toast_default SET title = 'b' WHERE id = 1",
                "UPDATE toast_full SET title = 'b' WHERE id = 1");

        List<ChangeEvent> events = stream("toast_slot", "toast_pub", 2);

        ChangeEvent byDefault = events.get(0);
        assertThat(byDefault.source().table().name()).isEqualTo("toast_default");
        assertThat(byDefault.unchangedToast()).containsExactly("body");
        assertThat(byDefault.after().orElseThrow().values()).containsOnlyKeys("id", "title");
        assertThat(byDefault.before()).isEmpty();

        ChangeEvent full = events.get(1);
        assertThat(full.source().table().name()).isEqualTo("toast_full");
        assertThat(full.unchangedToast()).isEmpty();
        assertThat(full.after().orElseThrow().values()).containsEntry("body", new TextValue(LARGE))
                .containsEntry("title", new TextValue("b"));
        assertThat(full.before().orElseThrow().values()).containsEntry("body", new TextValue(LARGE))
                .containsEntry("title", new TextValue("a"));
    }

    @Test
    void anIdentityIndexKeysEventsByItsColumns() throws Exception {
        execute("CREATE TABLE identity_index (id int PRIMARY KEY, code text NOT NULL, name text)",
                "CREATE UNIQUE INDEX identity_index_code ON identity_index (code)",
                "ALTER TABLE identity_index REPLICA IDENTITY USING INDEX identity_index_code",
                "CREATE PUBLICATION index_pub FOR TABLE identity_index");
        createSlot("index_slot");
        execute("INSERT INTO identity_index VALUES (1, 'A-1', 'first')",
                "UPDATE identity_index SET code = 'A-2' WHERE id = 1",
                "DELETE FROM identity_index WHERE id = 1");

        List<ChangeEvent> events = stream("index_slot", "index_pub", 3);

        assertThat(events).extracting(ChangeEvent::operation)
                .containsExactly(Operation.INSERT, Operation.UPDATE, Operation.DELETE);
        assertThat(events.get(0).key()).containsOnlyKeys("code");
        ChangeEvent update = events.get(1);
        assertThat(update.key()).containsExactly(entry("code", "A-2"));
        assertThat(update.before().orElseThrow().values()).containsExactly(entry("code", "A-1"));
        ChangeEvent delete = events.get(2);
        assertThat(delete.key()).containsExactly(entry("code", "A-2"));
        assertThat(delete.before().orElseThrow().values()).containsExactly(entry("code", "A-2"));
    }

    @Test
    void aTableWithoutPrimaryKeyUsesTheWholeRowWithFull() throws Exception {
        execute("CREATE TABLE no_key (sku text, quantity int)",
                "ALTER TABLE no_key REPLICA IDENTITY FULL",
                "CREATE PUBLICATION no_key_pub FOR TABLE no_key");
        createSlot("no_key_slot");
        execute("INSERT INTO no_key VALUES ('kb', 1)",
                "UPDATE no_key SET quantity = 2",
                "DELETE FROM no_key");

        List<ChangeEvent> events = stream("no_key_slot", "no_key_pub", 3);

        ChangeEvent update = events.get(1);
        assertThat(update.key()).containsOnlyKeys("sku", "quantity");
        assertThat(update.before().orElseThrow().values()).containsOnlyKeys("sku", "quantity");
        ChangeEvent delete = events.get(2);
        assertThat(delete.key()).containsOnlyKeys("sku", "quantity");
        assertThat(delete.before().orElseThrow().values()).containsOnlyKeys("sku", "quantity");
    }

    private static List<ChangeEvent> stream(String slot, String publication, int transactions) throws Exception {
        RecordingSink sink = new RecordingSink("recorder");
        EngineRunner runner = EngineRunner.start(new CaptureEngine(config(slot, publication),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, false, 0)));
        try {
            await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && sink.transactions().size() >= transactions);
        } finally {
            runner.stop();
        }
        return sink.transactions().stream().flatMap(batch -> batch.events().stream()).toList();
    }

    private static void createSlot(String slot) throws Exception {
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot(slot);
        }
    }

    private static Map.Entry<String, ColumnValue> entry(String column, String value) {
        return Map.entry(column, new TextValue(value));
    }

    private static byte[] randomBytes(int count) {
        byte[] bytes = new byte[count];
        new SecureRandom().nextBytes(bytes);
        return bytes;
    }
}
