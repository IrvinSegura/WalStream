package dev.walstream.pgoutput;

import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.Lsn;
import dev.walstream.pgoutput.PgOutputMessage.Begin;
import dev.walstream.pgoutput.PgOutputMessage.Commit;
import dev.walstream.pgoutput.PgOutputMessage.Delete;
import dev.walstream.pgoutput.PgOutputMessage.Insert;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.pgoutput.PgOutputMessage.Origin;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.Relation.Column;
import dev.walstream.pgoutput.PgOutputMessage.Truncate;
import dev.walstream.pgoutput.PgOutputMessage.Type;
import dev.walstream.pgoutput.PgOutputMessage.Update;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Decodes messages captured byte for byte from PostgreSQL 18 ({@code src/test/resources/golden},
 * written by {@code GoldenFileCapture} in the integration tests, which lists the SQL behind each).
 */
class GoldenFilesTest {

    // OIDs the capture's tables got.
    private static final long ITEMS = 16391;
    private static final long AUDIT = 16400;
    private static final long DOCS = 16409;
    private static final long INT4 = 23;
    private static final long TEXT = 25;
    private static final long NUMERIC = 1700;
    private static final long TEXT_ARRAY = 1009;
    // numeric(12, 2): ((12 << 16) | 2) + 4 bytes of header.
    private static final int NUMERIC_12_2 = 786438;

    private static final Instant COMMIT_TIME = Instant.parse("2026-11-24T19:03:15.560634Z");

    private final PgOutputDecoder decoder = new PgOutputDecoder();

    @Test
    void begin() {
        assertThat(decode("begin")).isEqualTo(new Begin(Lsn.parse("0/1C244D8"), COMMIT_TIME, 762));
    }

    @Test
    void commitOfTheSameTransaction() {
        assertThat(decode("commit"))
                .isEqualTo(new Commit(0, Lsn.parse("0/1C244D8"), Lsn.parse("0/1C24508"), COMMIT_TIME));
    }

    @Test
    void relationWithDefaultIdentity() {
        assertThat(decode("relation")).isEqualTo(new Relation(ITEMS, "public", "golden_items", ReplicaIdentity.DEFAULT,
                List.of(new Column(true, "id", INT4, -1),
                        new Column(false, "name", TEXT, -1),
                        new Column(false, "note", TEXT, -1))));
    }

    @Test
    void relationWithFullIdentityMarksEveryColumnAsKey() {
        assertThat(decode("relation-full")).isEqualTo(new Relation(AUDIT, "public", "golden_audit",
                ReplicaIdentity.FULL,
                List.of(new Column(true, "id", INT4, -1),
                        new Column(true, "amount", NUMERIC, NUMERIC_12_2),
                        new Column(true, "tags", TEXT_ARRAY, -1))));
    }

    @Test
    void insertWithANull() {
        assertThat(decode("insert")).isEqualTo(new Insert(ITEMS, row(text("1"), text("keyboard"), TupleValue.NULL)));
    }

    @Test
    void updateOfANonKeyColumnHasNoOldRow() {
        assertThat(decode("update")).isEqualTo(new Update(ITEMS, Optional.empty(),
                row(text("1"), text("mechanical keyboard"), text("ünïcödé ✓"))));
    }

    @Test
    void updateOfTheKeySendsTheOldKeyWithOtherColumnsAsNull() {
        OldTuple oldKey = new OldTuple(OldTuple.Kind.KEY, row(text("1"), TupleValue.NULL, TupleValue.NULL));

        assertThat(decode("update-key")).isEqualTo(new Update(ITEMS, Optional.of(oldKey),
                row(text("2"), text("mechanical keyboard"), text("ünïcödé ✓"))));
    }

    @Test
    void updateWithFullIdentitySendsTheWholeOldRow() {
        OldTuple old = new OldTuple(OldTuple.Kind.FULL, row(text("1"), text("12.50"), text("{a,b}")));

        assertThat(decode("update-full"))
                .isEqualTo(new Update(AUDIT, Optional.of(old), row(text("1"), text("13.75"), text("{a,b}"))));
    }

    @Test
    void updateLeavesAnUnchangedLargeValueOut() {
        assertThat(decode("update-unchanged-toast"))
                .isEqualTo(new Update(DOCS, Optional.empty(), row(text("1"), text("final"), TupleValue.UNCHANGED_TOAST)));
    }

    @Test
    void deleteSendsTheOldKey() {
        assertThat(decode("delete")).isEqualTo(
                new Delete(ITEMS, new OldTuple(OldTuple.Kind.KEY, row(text("2"), TupleValue.NULL, TupleValue.NULL))));
    }

    @Test
    void deleteWithFullIdentitySendsTheWholeRow() {
        assertThat(decode("delete-full")).isEqualTo(
                new Delete(AUDIT, new OldTuple(OldTuple.Kind.FULL, row(text("1"), text("13.75"), text("{a,b}")))));
    }

    @Test
    void truncateOfTwoTablesWithOptions() {
        assertThat(decode("truncate")).isEqualTo(new Truncate(List.of(ITEMS, AUDIT), true, true));
    }

    @Test
    void transactionalLogicalMessage() {
        assertThat(decode("message-transactional")).isEqualTo(new LogicalMessage(
                true, Lsn.parse("0/1C27718"), "walstream", "hello".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void nonTransactionalLogicalMessageWithBinaryContent() {
        assertThat(decode("message-non-transactional")).isEqualTo(new LogicalMessage(
                false, Lsn.parse("0/1C27788"), "walstream", new byte[] {(byte) 0xFF, 0}));
    }

    @Test
    void typeOfAnEnum() {
        assertThat(decode("type")).isEqualTo(new Type(16386, "public", "golden_mood"));
    }

    @Test
    void originOfAReplayedTransaction() {
        assertThat(decode("origin")).isEqualTo(new Origin(Lsn.parse("0/ABCDEF"), "golden_origin"));
    }

    private PgOutputMessage decode(String name) {
        return decoder.decode(golden(name));
    }

    static byte[] golden(String name) {
        String resource = "/golden/" + name + ".bin";
        try (InputStream in = GoldenFilesTest.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("Missing golden file " + resource);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static TupleData row(TupleValue... values) {
        return TupleData.of(values);
    }

    private static TupleValue text(String value) {
        return new TupleValue.Text(value);
    }
}
