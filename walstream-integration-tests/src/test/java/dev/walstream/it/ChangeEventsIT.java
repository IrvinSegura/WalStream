package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.ArrayValue;
import dev.walstream.core.event.ColumnValue.BooleanValue;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pipeline.SchemaRegistry;
import dev.walstream.pipeline.TransactionAssembler;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.StringWriter;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A live stream through the decoder and the assembler: transactions of typed change events. */
@Timeout(120)
class ChangeEventsIT {

    @Test
    void turnsALiveStreamIntoTransactionsOfTypedEvents() throws Exception {
        execute("CREATE TYPE events_mood AS ENUM ('happy', 'sad')",
                "CREATE TABLE events_items (id int PRIMARY KEY, name text NOT NULL)",
                "CREATE TABLE events_types (id bigint PRIMARY KEY, flag bool, small int2, amount numeric(12, 2),"
                        + " ratio float8, missing float4, day date, local_at timestamp, at timestamptz, doc jsonb,"
                        + " raw json, bytes bytea, tags text[], grid int4[], uid uuid, mood events_mood, note text)",
                "CREATE PUBLICATION events_pub FOR TABLE events_items, events_types");
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot("events_slot");
        }
        SourceConfig config = config("events_slot", "events_pub");
        execute("BEGIN; INSERT INTO events_items VALUES (1, 'keyboard'), (2, 'mouse');"
                        + " UPDATE events_items SET name = 'trackball' WHERE id = 2;"
                        + " DELETE FROM events_items WHERE id = 1; COMMIT",
                "INSERT INTO events_types VALUES (1, true, -5, 1299.50, 1.5, 'NaN', '2026-11-24',"
                        + " '2026-11-24 13:06:27.5', '2026-11-24 19:06:27.341039+00', '{\"a\": [1, 2.50]}',"
                        + " E'{\\n \"b\": null}', '\\xcafe', ARRAY['x', NULL, 'y z'], '{{1,2},{3,4}}',"
                        + " 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'happy', NULL)",
                "BEGIN; ALTER TABLE events_items ADD COLUMN stock int; INSERT INTO events_items VALUES (3, 'pad', 7); COMMIT");

        List<TransactionBatch> batches = assemble(StreamCollector.collect(config, StreamCollector.commits(3)));

        assertThat(batches).hasSize(3);
        assertItemsTransaction(batches.get(0));
        assertTypedValues(batches.get(1).events().getFirst());
        // The new columns come first, as an event of their own, then the row that follows them.
        assertThat(batches.get(2).events()).extracting(ChangeEvent::operation)
                .containsExactly(Operation.SCHEMA, Operation.INSERT);
        ChangeEvent schema = batches.get(2).events().getFirst();
        assertThat(schema.schemaVersion()).isEqualTo(2);
        assertThat(schema.columns()).extracting(column -> column.name()).endsWith("stock");
        ChangeEvent afterAlter = batches.get(2).events().get(1);
        assertThat(afterAlter.schemaVersion()).isEqualTo(2);
        assertThat(afterAlter.after().orElseThrow().values()).containsEntry("stock", new IntegerValue(7));
    }

    private static void assertItemsTransaction(TransactionBatch batch) {
        assertThat(batch.events()).extracting(ChangeEvent::operation)
                .containsExactly(Operation.INSERT, Operation.INSERT, Operation.UPDATE, Operation.DELETE);
        assertThat(batch.events()).extracting(event -> event.id().toString()).containsExactly(
                batch.commitLsn() + ":0", batch.commitLsn() + ":1", batch.commitLsn() + ":2", batch.commitLsn() + ":3");
        assertThat(batch.events()).allSatisfy(event -> {
            assertThat(event.source().database()).isEqualTo(POSTGRES.getDatabaseName());
            assertThat(event.source().table().toString()).isEqualTo("public.events_items");
            assertThat(event.source().xid()).isEqualTo(batch.xid());
            assertThat(event.schemaVersion()).isEqualTo(1);
        });
        ChangeEvent update = batch.events().get(2);
        assertThat(update.before()).isEmpty();
        assertThat(update.key()).isEqualTo(Map.of("id", new IntegerValue(2)));
        assertThat(update.after().orElseThrow().values())
                .isEqualTo(Map.of("id", new IntegerValue(2), "name", new TextValue("trackball")));
        ChangeEvent delete = batch.events().get(3);
        assertThat(delete.before().orElseThrow().values()).isEqualTo(Map.of("id", new IntegerValue(1)));
    }

    private static void assertTypedValues(ChangeEvent insert) {
        SequencedMap<String, ColumnValue> after = insert.after().orElseThrow().values();
        assertThat(after.sequencedKeySet()).containsExactly("id", "flag", "small", "amount", "ratio", "missing",
                "day", "local_at", "at", "doc", "raw", "bytes", "tags", "grid", "uid", "mood", "note");
        assertThat(after).containsEntry("id", new IntegerValue(1))
                .containsEntry("flag", new BooleanValue(true))
                .containsEntry("small", new IntegerValue(-5))
                .containsEntry("amount", new TextValue("1299.50"))
                .containsEntry("ratio", new FloatValue(1.5))
                .containsEntry("missing", new TextValue("NaN"))
                .containsEntry("day", new TextValue("2026-11-24"))
                .containsEntry("local_at", new TextValue("2026-11-24T13:06:27.5"))
                // Sent in the session's time zone (the JVM's), written in UTC.
                .containsEntry("at", new TextValue("2026-11-24T19:06:27.341039Z"))
                .containsEntry("doc", new JsonValue("{\"a\": [1, 2.50]}"))
                .containsEntry("raw", new JsonValue("{\n \"b\": null}"))
                .containsEntry("bytes", new TextValue("yv4="))
                .containsEntry("tags", new ArrayValue(List.of(new TextValue("x"), ColumnValue.NULL, new TextValue("y z"))))
                .containsEntry("grid", new ArrayValue(List.of(
                        new ArrayValue(List.of(new IntegerValue(1), new IntegerValue(2))),
                        new ArrayValue(List.of(new IntegerValue(3), new IntegerValue(4))))))
                .containsEntry("uid", new TextValue("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"))
                .containsEntry("mood", new TextValue("happy"))
                .containsEntry("note", ColumnValue.NULL);

        StringWriter json = new StringWriter();
        ChangeEventJson.write(insert, json);
        assertThat(json.toString()).contains("\"doc\":{\"a\":[1,2.50]},\"raw\":{\"b\":null}", "\"grid\":[[1,2],[3,4]]");
    }

    private static List<TransactionBatch> assemble(List<RawMessage> messages) {
        PgOutputDecoder decoder = new PgOutputDecoder();
        TransactionAssembler assembler =
                new TransactionAssembler(POSTGRES.getDatabaseName(), new SchemaRegistry(), new TypeConverter());
        List<TransactionBatch> batches = new ArrayList<>();
        for (RawMessage message : messages) {
            assembler.process(decoder.decode(message.buffer())).ifPresent(batches::add);
        }
        assertThat(assembler.inTransaction()).isFalse();
        return batches;
    }
}
