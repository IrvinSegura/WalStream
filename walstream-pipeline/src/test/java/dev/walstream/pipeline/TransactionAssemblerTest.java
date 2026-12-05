package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.pgoutput.OldTuple;
import dev.walstream.pgoutput.PgOutputMessage;
import dev.walstream.pgoutput.PgOutputMessage.Begin;
import dev.walstream.pgoutput.PgOutputMessage.Commit;
import dev.walstream.pgoutput.PgOutputMessage.Delete;
import dev.walstream.pgoutput.PgOutputMessage.Insert;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.pgoutput.PgOutputMessage.Origin;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.Relation.Column;
import dev.walstream.pgoutput.PgOutputMessage.StreamAbort;
import dev.walstream.pgoutput.PgOutputMessage.StreamCommit;
import dev.walstream.pgoutput.PgOutputMessage.StreamStart;
import dev.walstream.pgoutput.PgOutputMessage.StreamStop;
import dev.walstream.pgoutput.PgOutputMessage.Streamed;
import dev.walstream.pgoutput.PgOutputMessage.Truncate;
import dev.walstream.pgoutput.PgOutputMessage.Type;
import dev.walstream.pgoutput.PgOutputMessage.Update;
import dev.walstream.pgoutput.ReplicaIdentity;
import dev.walstream.pgoutput.TupleData;
import dev.walstream.pgoutput.TupleValue;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;

class TransactionAssemblerTest {

    private static final String DATABASE = "pricemonitor";
    private static final long ITEMS = 16_391;
    private static final long DOCS = 16_409;
    private static final Relation ITEMS_RELATION = new Relation(ITEMS, "public", "items", ReplicaIdentity.DEFAULT,
            List.of(new Column(true, "id", 23, -1), new Column(false, "name", 25, -1), new Column(false, "price", 1700, -1)));
    private static final Relation DOCS_RELATION = new Relation(DOCS, "public", "docs", ReplicaIdentity.FULL,
            List.of(new Column(true, "id", 23, -1), new Column(true, "body", 25, -1)));
    private static final Lsn COMMIT_LSN = Lsn.parse("0/1C244D8");
    private static final Lsn END_LSN = Lsn.parse("0/1C24508");
    private static final Instant TIME = Instant.parse("2026-11-24T19:03:15.560634Z");
    private static final long XID = 762;
    private static final Begin BEGIN = new Begin(COMMIT_LSN, TIME, XID);
    private static final Commit COMMIT = new Commit(0, COMMIT_LSN, END_LSN, TIME);

    private final TransactionAssembler assembler =
            new TransactionAssembler(DATABASE, new SchemaRegistry(), new TypeConverter());

    @Test
    void groupsTheChangesOfATransactionWithDeterministicIds() {
        TransactionBatch batch = transaction(ITEMS_RELATION,
                new Insert(ITEMS, row(text("1"), text("keyboard"), text("1299.00"))),
                new Insert(ITEMS, row(text("2"), text("mouse"), TupleValue.NULL)));

        assertThat(batch.xid()).isEqualTo(XID);
        assertThat(batch.commitLsn()).isEqualTo(COMMIT_LSN);
        assertThat(batch.endLsn()).isEqualTo(END_LSN);
        assertThat(batch.commitTime()).isEqualTo(TIME);
        assertThat(batch.events()).extracting(event -> event.id().toString())
                .containsExactly("0/1C244D8:0", "0/1C244D8:1");
        assertThat(batch.events().getFirst()).isEqualTo(new ChangeEvent(
                new EventId(COMMIT_LSN, 0), Operation.INSERT,
                new SourceInfo(DATABASE, new TableId("public", "items"), COMMIT_LSN, XID, TIME, false),
                columns("id", new IntegerValue(1)), Optional.empty(),
                Optional.of(Row.of(columns("id", new IntegerValue(1), "name", new TextValue("keyboard"),
                        "price", new TextValue("1299.00")))),
                1));
        assertThat(batch.events().get(1).after().orElseThrow().values()).containsEntry("price", ColumnValue.NULL);
    }

    @Test
    void emitsNothingBeforeTheCommit() {
        assertThat(assembler.process(BEGIN)).isEmpty();
        assertThat(assembler.process(ITEMS_RELATION)).isEmpty();
        assertThat(assembler.process(new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL)))).isEmpty();
        assertThat(assembler.inTransaction()).isTrue();

        assertThat(assembler.process(COMMIT)).hasValueSatisfying(batch -> assertThat(batch.events()).hasSize(1));
        assertThat(assembler.inTransaction()).isFalse();
    }

    @Test
    void anUpdateWithoutOldRowHasNoBeforeAndTakesItsKeyFromTheNewRow() {
        ChangeEvent update = single(ITEMS_RELATION,
                new Update(ITEMS, Optional.empty(), row(text("1"), text("b"), text("10.50"))));

        assertThat(update.operation()).isEqualTo(Operation.UPDATE);
        assertThat(update.before()).isEmpty();
        assertThat(update.key()).isEqualTo(columns("id", new IntegerValue(1)));
    }

    @Test
    void anOldKeyKeepsOnlyTheKeyColumns() {
        OldTuple oldKey = new OldTuple(OldTuple.Kind.KEY, row(text("1"), TupleValue.NULL, TupleValue.NULL));

        TransactionBatch batch = transaction(ITEMS_RELATION,
                new Update(ITEMS, Optional.of(oldKey), row(text("2"), text("b"), TupleValue.NULL)),
                new Delete(ITEMS, oldKey));

        ChangeEvent update = batch.events().get(0);
        assertThat(update.before()).contains(Row.of(columns("id", new IntegerValue(1))));
        assertThat(update.key()).isEqualTo(columns("id", new IntegerValue(2)));
        ChangeEvent delete = batch.events().get(1);
        assertThat(delete.operation()).isEqualTo(Operation.DELETE);
        assertThat(delete.before()).contains(Row.of(columns("id", new IntegerValue(1))));
        assertThat(delete.after()).isEmpty();
        assertThat(delete.key()).isEqualTo(columns("id", new IntegerValue(1)));
    }

    @Test
    void listsUnchangedLargeValuesWhenTheOldRowDoesNotHaveThem() {
        ChangeEvent update = single(ITEMS_RELATION,
                new Update(ITEMS, Optional.empty(), row(text("1"), TupleValue.UNCHANGED_TOAST, TupleValue.NULL)));

        assertThat(update.after().orElseThrow().values()).containsOnlyKeys("id", "price");
        assertThat(update.unchangedToast()).containsExactly("name");
    }

    @Test
    void fillsUnchangedLargeValuesFromAFullOldRowInTableOrder() {
        OldTuple oldRow = new OldTuple(OldTuple.Kind.FULL, row(text("1"), text("long text")));

        ChangeEvent update = single(DOCS_RELATION,
                new Update(DOCS, Optional.of(oldRow), row(text("1"), TupleValue.UNCHANGED_TOAST)));

        assertThat(update.after().orElseThrow()).isEqualTo(
                Row.of(columns("id", new IntegerValue(1), "body", new TextValue("long text"))));
        assertThat(update.unchangedToast()).isEmpty();
        assertThat(update.key()).isEqualTo(columns("id", new IntegerValue(1), "body", new TextValue("long text")));
    }

    @Test
    void keepsListingALargeValueThatTheOldRowDidNotSendEither() {
        OldTuple oldRow = new OldTuple(OldTuple.Kind.FULL, row(text("1"), TupleValue.UNCHANGED_TOAST));

        ChangeEvent update = single(DOCS_RELATION,
                new Update(DOCS, Optional.of(oldRow), row(text("2"), TupleValue.UNCHANGED_TOAST)));

        assertThat(update.after().orElseThrow().values()).containsOnlyKeys("id");
        assertThat(update.unchangedToast()).containsExactly("body");
    }

    @Test
    void aTruncateGivesOneEventPerTable() {
        TransactionBatch batch = transaction(ITEMS_RELATION, DOCS_RELATION, new Truncate(List.of(ITEMS, DOCS), true, false));

        assertThat(batch.events()).extracting(ChangeEvent::operation).containsOnly(Operation.TRUNCATE);
        assertThat(batch.events()).extracting(event -> event.source().table().name()).containsExactly("items", "docs");
        assertThat(batch.events()).extracting(event -> event.id().index()).containsExactly(0, 1);
        assertThat(batch.events()).allSatisfy(event -> assertThat(event.key()).isEmpty());
    }

    @Test
    void aSchemaChangeInsideATransactionIsAnEventBeforeTheChangesItAppliesTo() {
        Relation widened = new Relation(ITEMS, "public", "items", ReplicaIdentity.DEFAULT,
                List.of(new Column(true, "id", 23, -1), new Column(false, "name", 25, -1),
                        new Column(false, "price", 1700, -1), new Column(false, "stock", 23, -1)));

        TransactionBatch batch = transaction(ITEMS_RELATION,
                new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL)),
                widened,
                new Insert(ITEMS, row(text("2"), text("b"), TupleValue.NULL, text("5"))));

        assertThat(batch.events()).extracting(ChangeEvent::operation)
                .containsExactly(Operation.INSERT, Operation.SCHEMA, Operation.INSERT);
        assertThat(batch.events()).extracting(ChangeEvent::schemaVersion).containsExactly(1, 2, 2);
        assertThat(batch.events()).extracting(event -> event.id().index()).containsExactly(0, 1, 2);
        ChangeEvent schema = batch.events().get(1);
        assertThat(schema.columns()).extracting(ColumnSchema::name).containsExactly("id", "name", "price", "stock");
        assertThat(schema.columns().getFirst().key()).isTrue();
        assertThat(schema.key()).isEmpty();
        assertThat(batch.events().get(2).after().orElseThrow().values()).containsEntry("stock", new IntegerValue(5));
    }

    @Test
    void theFirstRelationOfATableIsNoSchemaChange() {
        TransactionBatch batch = transaction(ITEMS_RELATION, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL)));

        assertThat(batch.events()).extracting(ChangeEvent::operation).containsExactly(Operation.INSERT);
    }

    @Test
    void aRepeatedRelationKeepsTheVersion() {
        transaction(ITEMS_RELATION, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL)));

        // A new streaming session sends every Relation again before the table's next change.
        TransactionBatch batch = transaction(ITEMS_RELATION, new Insert(ITEMS, row(text("2"), text("b"), TupleValue.NULL)));

        assertThat(batch.events().getFirst().schemaVersion()).isEqualTo(1);
    }

    @Test
    void ignoresMessagesThatAreNotTableChanges() {
        assertThat(assembler.process(new LogicalMessage(false, COMMIT_LSN, "walstream", new byte[0]))).isEmpty();
        assertThat(assembler.process(new Type(16_386, "public", "mood"))).isEmpty();

        TransactionBatch batch = transaction(new Origin(COMMIT_LSN, "upstream"),
                new LogicalMessage(true, COMMIT_LSN, "walstream", new byte[] {1}));

        assertThat(batch.isEmpty()).isTrue();
    }

    @Test
    void numbersEachTransactionFromZero() {
        transaction(ITEMS_RELATION, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL)));
        Lsn next = Lsn.parse("0/1C30000");

        assembler.process(new Begin(next, TIME, XID + 1));
        assembler.process(new Insert(ITEMS, row(text("2"), text("b"), TupleValue.NULL)));
        TransactionBatch second = assembler.process(new Commit(0, next, Lsn.parse("0/1C30030"), TIME)).orElseThrow();

        assertThat(second.events()).extracting(event -> event.id().toString()).containsExactly("0/1C30000:0");
    }

    @Test
    void refusesMessagesThatBreakTheProtocol() {
        Insert insert = new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL));
        assertThatIllegalStateException().isThrownBy(() -> assembler.process(insert))
                .withMessage("Insert outside a transaction");
        assertThatIllegalStateException().isThrownBy(() -> assembler.process(COMMIT))
                .withMessage("Commit outside a transaction");

        assembler.process(BEGIN);
        assertThatIllegalStateException().isThrownBy(() -> assembler.process(insert))
                .withMessageContaining("before its Relation message");
        assertThatIllegalStateException().isThrownBy(() -> assembler.process(BEGIN))
                .withMessageContaining("is still open");
        assertThatIllegalStateException()
                .isThrownBy(() -> assembler.process(new Commit(0, END_LSN, END_LSN, TIME)))
                .withMessageContaining("does not match the Begin");
    }

    @Test
    void refusesARowThatDoesNotMatchItsRelation() {
        assembler.process(BEGIN);
        assembler.process(ITEMS_RELATION);

        assertThatIllegalStateException()
                .isThrownBy(() -> assembler.process(new Insert(ITEMS, row(text("1")))))
                .withMessageContaining("has 1 columns but its Relation has 3");
    }

    @Test
    void namesTheColumnOfAValueThatDoesNotMatchItsType() {
        assembler.process(BEGIN);
        assembler.process(ITEMS_RELATION);

        assertThatIllegalArgumentException()
                .isThrownBy(() -> assembler.process(new Insert(ITEMS, row(text("one"), text("a"), TupleValue.NULL))))
                .withMessageStartingWith("Column public.items.id (type OID 23): Unexpected integer format");
    }

    @Test
    void refusesBinaryValues() {
        assembler.process(BEGIN);
        assembler.process(ITEMS_RELATION);

        assertThatIllegalStateException()
                .isThrownBy(() -> assembler.process(new Insert(ITEMS,
                        row(TupleValue.Binary.of(new byte[] {1}), text("a"), TupleValue.NULL))))
                .withMessageContaining("binary format");
    }

    @Test
    void aStreamedTransactionComesOutWholeOnItsCommitWhileOthersCommitInBetween() {
        long streamedXid = 900;
        streamBlock(streamedXid, true, new Streamed(streamedXid, ITEMS_RELATION),
                new Streamed(streamedXid, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL))));
        assertThat(assembler.streamedInProgress()).isEqualTo(1);

        // Another transaction commits between two blocks of the streamed one.
        TransactionBatch between = transaction(new Insert(ITEMS, row(text("9"), text("z"), TupleValue.NULL)));
        assertThat(between.events()).hasSize(1);

        streamBlock(streamedXid, false,
                new Streamed(streamedXid, new Insert(ITEMS, row(text("2"), text("b"), TupleValue.NULL))));
        Lsn commitLsn = Lsn.parse("0/2000000");
        TransactionBatch batch = assembler.process(new StreamCommit(streamedXid, 0, commitLsn,
                Lsn.parse("0/2000030"), TIME)).orElseThrow();

        assertThat(batch.xid()).isEqualTo(streamedXid);
        assertThat(batch.commitLsn()).isEqualTo(commitLsn);
        assertThat(batch.events()).extracting(event -> event.id().toString())
                .containsExactly("0/2000000:0", "0/2000000:1");
        assertThat(batch.events()).extracting(event -> event.key().get("id"))
                .containsExactly(new IntegerValue(1), new IntegerValue(2));
        assertThat(assembler.streamedInProgress()).isZero();
    }

    @Test
    void anAbortedSubtransactionDropsOnlyItsOwnStreamedChanges() {
        long streamedXid = 900;
        long savepoint = 901;
        streamBlock(streamedXid, true, new Streamed(streamedXid, ITEMS_RELATION),
                new Streamed(streamedXid, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL))),
                new Streamed(savepoint, new Insert(ITEMS, row(text("2"), text("b"), TupleValue.NULL))));

        assertThat(assembler.process(new StreamAbort(streamedXid, savepoint))).isEmpty();
        TransactionBatch batch = assembler.process(new StreamCommit(streamedXid, 0, COMMIT_LSN, END_LSN, TIME))
                .orElseThrow();

        assertThat(batch.events()).extracting(event -> event.key().get("id")).containsExactly(new IntegerValue(1));
    }

    @Test
    void anAbortedStreamedTransactionLeavesNothing() {
        streamBlock(900, true, new Streamed(900, ITEMS_RELATION),
                new Streamed(900, new Insert(ITEMS, row(text("1"), text("a"), TupleValue.NULL))));

        assertThat(assembler.process(new StreamAbort(900, 900))).isEmpty();

        assertThat(assembler.streamedInProgress()).isZero();
        assertThatIllegalStateException()
                .isThrownBy(() -> assembler.process(new StreamCommit(900, 0, COMMIT_LSN, END_LSN, TIME)))
                .withMessageContaining("streamed nothing");
    }

    @Test
    void rejectsABeginInsideAStreamBlock() {
        assertThat(assembler.process(new StreamStart(900, true))).isEmpty();

        assertThatIllegalStateException().isThrownBy(() -> assembler.process(BEGIN))
                .withMessageContaining("inside the stream block of transaction 900");
    }

    private void streamBlock(long xid, boolean first, PgOutputMessage... changes) {
        assertThat(assembler.process(new StreamStart(xid, first))).isEmpty();
        for (PgOutputMessage change : changes) {
            assertThat(assembler.process(change)).isEmpty();
        }
        assertThat(assembler.process(new StreamStop())).isEmpty();
    }

    private TransactionBatch transaction(PgOutputMessage... messages) {
        assertThat(assembler.process(BEGIN)).isEmpty();
        for (PgOutputMessage message : messages) {
            assertThat(assembler.process(message)).isEmpty();
        }
        return assembler.process(COMMIT).orElseThrow();
    }

    private ChangeEvent single(PgOutputMessage... messages) {
        List<ChangeEvent> events = transaction(messages).events();
        assertThat(events).hasSize(1);
        return events.getFirst();
    }

    private static SequencedMap<String, ColumnValue> columns(Object... namesAndValues) {
        SequencedMap<String, ColumnValue> columns = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            columns.put((String) namesAndValues[i], (ColumnValue) namesAndValues[i + 1]);
        }
        return columns;
    }

    private static TupleData row(TupleValue... values) {
        return TupleData.of(values);
    }

    private static TupleValue text(String value) {
        return new TupleValue.Text(value);
    }
}
