package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.pgoutput.OldTuple;
import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pgoutput.PgOutputMessage;
import dev.walstream.pgoutput.PgOutputMessage.Begin;
import dev.walstream.pgoutput.PgOutputMessage.Commit;
import dev.walstream.pgoutput.PgOutputMessage.Delete;
import dev.walstream.pgoutput.PgOutputMessage.Insert;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.Truncate;
import dev.walstream.pgoutput.PgOutputMessage.Update;
import dev.walstream.pgoutput.TupleData;
import dev.walstream.pgoutput.TupleValue;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Decodes what the PostgreSQL in Docker sends right now, so a server upgrade cannot go unnoticed. */
@Timeout(120)
class PgOutputDecoderIT {

    private final PgOutputDecoder decoder = new PgOutputDecoder();

    @Test
    void decodesEveryOperationOfALiveStream() throws Exception {
        execute("CREATE TABLE decode_items (id int PRIMARY KEY, name text NOT NULL, note text)",
                "CREATE PUBLICATION decode_pub FOR TABLE decode_items");
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot("decode_slot");
        }
        SourceConfig config = config("decode_slot", "decode_pub");
        execute("INSERT INTO decode_items VALUES (1, 'keyboard', NULL)",
                "UPDATE decode_items SET note = 'ünïcödé ✓' WHERE id = 1",
                "UPDATE decode_items SET id = 2 WHERE id = 1",
                "DELETE FROM decode_items WHERE id = 2",
                "TRUNCATE decode_items",
                "SELECT pg_logical_emit_message(true, 'walstream', 'done')");

        List<PgOutputMessage> messages = StreamCollector.collect(config, StreamCollector.commits(6)).stream()
                .map(RawMessage::buffer)
                .map(decoder::decode)
                .toList();

        Relation relation = (Relation) messages.get(1);
        assertThat(relation.tableId().toString()).isEqualTo("public.decode_items");
        assertThat(relation.columns()).extracting(Relation.Column::name).containsExactly("id", "name", "note");
        long oid = relation.oid();
        assertThat(changes(messages)).containsExactly(
                new Insert(oid, row(text("1"), text("keyboard"), TupleValue.NULL)),
                new Update(oid, Optional.empty(), row(text("1"), text("keyboard"), text("ünïcödé ✓"))),
                new Update(oid, Optional.of(new OldTuple(OldTuple.Kind.KEY, row(text("1"), TupleValue.NULL, TupleValue.NULL))),
                        row(text("2"), text("keyboard"), text("ünïcödé ✓"))),
                new Delete(oid, new OldTuple(OldTuple.Kind.KEY, row(text("2"), TupleValue.NULL, TupleValue.NULL))),
                new Truncate(List.of(oid), false, false));
        LogicalMessage done = (LogicalMessage) messages.get(messages.size() - 2);
        assertThat(done.transactional()).isTrue();
        assertThat(new String(done.content(), StandardCharsets.UTF_8)).isEqualTo("done");
        assertBalancedTransactions(messages);
    }

    // Every Begin is followed by its Commit, and the Begin announces the Commit's position.
    private static void assertBalancedTransactions(List<PgOutputMessage> messages) {
        Begin open = null;
        for (PgOutputMessage message : messages) {
            switch (message) {
                case Begin begin -> {
                    assertThat(open).as("nested Begin").isNull();
                    open = begin;
                }
                case Commit commit -> {
                    assertThat(open).as("Commit without Begin").isNotNull();
                    assertThat(commit.commitLsn()).isEqualTo(open.finalLsn());
                    assertThat(commit.commitTime()).isEqualTo(open.commitTime());
                    open = null;
                }
                default -> { }
            }
        }
        assertThat(open).as("unfinished transaction").isNull();
    }

    private static List<PgOutputMessage> changes(List<PgOutputMessage> messages) {
        return messages.stream()
                .filter(m -> m instanceof Insert || m instanceof Update || m instanceof Delete || m instanceof Truncate)
                .toList();
    }

    private static TupleData row(TupleValue... values) {
        return TupleData.of(values);
    }

    private static TupleValue text(String value) {
        return new TupleValue.Text(value);
    }
}
