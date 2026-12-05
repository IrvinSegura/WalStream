package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The merge of one chunk with the stream around it: which rows survive, and where they go. */
class SnapshotWindowTest {

    private static final TableId ITEMS = new TableId("public", "items");
    private static final TableId OTHER = new TableId("public", "other");
    private static final TableSchema SCHEMA = new TableSchema(ITEMS, 1, List.of(
            new ColumnSchema("id", 23, -1, true), new ColumnSchema("val", 23, -1, false)));
    private static final Instant AT = Instant.parse("2026-11-26T10:00:00Z");
    // Sees every transaction before 100, and none from 100 on.
    private static final SnapshotVisibility SEES_BEFORE_100 = SnapshotVisibility.parse("100:100:");
    private static final Lsn HIGH = new Lsn(0x9000);

    private final SnapshotWindow window = new SnapshotWindow("db", ITEMS, List.of("id"));

    @Test
    void deliversTheUntouchedChunkAtTheHighWatermarkAsReadEvents() {
        window.chunkRead(chunk(1, 2, 3));

        SnapshotWindow.Merged merged = window.close(highWatermark());

        TransactionBatch batch = merged.transaction();
        assertThat(batch.commitLsn()).isEqualTo(HIGH);
        assertThat(batch.endLsn()).isEqualTo(new Lsn(0x9030));
        assertThat(batch.xid()).isEqualTo(500);
        assertThat(batch.events()).extracting(ChangeEvent::id)
                .containsExactly(new EventId(HIGH, 0), new EventId(HIGH, 1), new EventId(HIGH, 2));
        ChangeEvent first = batch.events().getFirst();
        assertThat(first.operation()).isEqualTo(Operation.READ);
        assertThat(first.source()).isEqualTo(new SourceInfo("db", ITEMS, HIGH, SnapshotAssembler.SNAPSHOT_XID, AT, true));
        assertThat(first.key()).containsExactly(Map.entry("id", new IntegerValue(1)));
        assertThat(first.after()).hasValueSatisfying(row -> assertThat(row.values()).containsEntry("val",
                new IntegerValue(10)));
        assertThat(merged.keptRows()).isEqualTo(3);
        assertThat(merged.droppedRows()).isZero();
    }

    @Test
    void dropsEveryRowTheStreamChangedBetweenTheWatermarks() {
        window.record(transaction(101, insert(ITEMS, 2)));
        window.record(transaction(102, update(ITEMS, 3)));
        window.chunkRead(chunk(1, 2, 3, 4, 5));
        window.record(transaction(103, delete(ITEMS, 4), insert(OTHER, 5)));

        SnapshotWindow.Merged merged = window.close(highWatermark());

        assertThat(ids(merged)).containsExactly(1L, 5L);
        assertThat(merged.droppedRows()).isEqualTo(3);
        // Numbered without gaps.
        assertThat(merged.transaction().events()).extracting(event -> event.id().index()).containsExactly(0, 1);
    }

    @Test
    void aChangeBetweenTheWatermarksThatTheChunkSawKeepsTheWholeRow() {
        // An update that left a large value unchanged sends only part of the row; it committed
        // before the chunk was read, so the chunk's row holds it, large value included.
        Row partial = new Row(values("id", 2), List.of("val"));
        window.record(transaction(99, event(ITEMS, Operation.UPDATE, Optional.empty(), Optional.of(partial))));
        window.chunkRead(chunk(1, 2));

        SnapshotWindow.Merged merged = window.close(highWatermark());

        assertThat(ids(merged)).containsExactly(1L, 2L);
        assertThat(merged.transaction().events().get(1).after()).hasValueSatisfying(row ->
                assertThat(row.values()).containsEntry("val", new IntegerValue(20)));
    }

    @Test
    void aTruncateTheChunkSawKeepsTheRowsInsertedAfterIt() {
        window.record(transaction(99, truncate(ITEMS)));
        window.chunkRead(chunk(1, 2));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L, 2L);
    }

    @Test
    void dropsBothKeysOfAnUpdateThatChangedTheKey() {
        window.record(transaction(101, keyChange(2, 7)));
        window.chunkRead(chunk(1, 2, 3, 7));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L, 3L);
    }

    @Test
    void visibleChangesBeforeTheLowWatermarkAreAlreadyInTheChunk() {
        window.record(transaction(90, update(ITEMS, 1)));
        window.chunkRead(chunk(1, 2));
        window.record(transaction(95, delete(ITEMS, 2)));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L, 2L);
    }

    @Test
    void anInvisibleChangeBeforeTheLowWatermarkDropsItsRow() {
        // Its commit record came before the low watermark, but the chunk's snapshot could not see it
        // yet: the chunk holds the row as it was before that change.
        window.record(transaction(100, update(ITEMS, 1)));
        window.record(transaction(90, update(ITEMS, 2)));
        window.chunkRead(chunk(1, 2, 3));

        SnapshotWindow.Merged merged = window.close(highWatermark());

        assertThat(ids(merged)).containsExactly(2L, 3L);
        assertThat(merged.droppedRows()).isEqualTo(1);
    }

    @Test
    void theLowWatermarksSnapshotLetsItForgetEarlierChangesBeforeTheChunkIsRead() {
        window.record(transaction(80, update(ITEMS, 1)));
        window.lowWatermarkWritten(SnapshotVisibility.parse("85:85:"));
        // Seen by the low watermark's snapshot, so by the chunk's: not even kept.
        window.record(transaction(82, update(ITEMS, 2)));
        window.record(transaction(100, update(ITEMS, 3)));
        window.chunkRead(chunk(1, 2, 3));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L, 2L);
    }

    @Test
    void anInvisibleChangeStreamedAfterTheChunkWasReadButBeforeTheLowWatermarkCountsToo() {
        window.chunkRead(chunk(1, 2));
        window.record(transaction(105, delete(ITEMS, 2)));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L);
    }

    @Test
    void aTruncateInsideTheWindowDropsTheWholeChunk() {
        window.record(transaction(101, truncate(ITEMS)));
        window.chunkRead(chunk(1, 2));

        SnapshotWindow.Merged merged = window.close(highWatermark());

        assertThat(merged.transaction().events()).isEmpty();
        assertThat(merged.droppedRows()).isEqualTo(2);
    }

    @Test
    void aTruncateOfAnotherTableChangesNothing() {
        window.record(transaction(101, truncate(OTHER)));
        window.chunkRead(chunk(1, 2));

        assertThat(ids(window.close(highWatermark()))).containsExactly(1L, 2L);
    }

    @Test
    void aChangeWhoseKeyIsNotKnownDropsTheWholeChunk() {
        // The key's large value was not sent.
        Row after = new Row(values("val", 1), List.of("id"));
        window.record(transaction(101, event(ITEMS, Operation.UPDATE, Optional.empty(), Optional.of(after))));
        window.chunkRead(chunk(1, 2));

        assertThat(window.close(highWatermark()).transaction().events()).isEmpty();
    }

    @Test
    void anEmptyChunkGivesTheHighWatermarkBack() {
        window.chunkRead(chunk());

        SnapshotWindow.Merged merged = window.close(highWatermark());

        assertThat(merged.transaction()).isEqualTo(highWatermark());
    }

    @Test
    void closingBeforeTheChunkIsReadOrReadingTwiceIsAMistake() {
        assertThatIllegalStateException().isThrownBy(() -> window.close(highWatermark()));
        window.chunkRead(chunk(1));
        assertThatIllegalStateException().isThrownBy(() -> window.chunkRead(chunk(1)));
    }

    private static List<Long> ids(SnapshotWindow.Merged merged) {
        return merged.transaction().events().stream()
                .map(event -> ((IntegerValue) event.key().get("id")).value()).toList();
    }

    private static SnapshotChunk chunk(int... ids) {
        List<List<String>> rows = IntStream.of(ids).mapToObj(id -> List.of(Integer.toString(id), Integer.toString(id * 10)))
                .toList();
        return SnapshotChunk.fromText(SCHEMA, rows, SEES_BEFORE_100, new TypeConverter());
    }

    private static TransactionBatch highWatermark() {
        return new TransactionBatch(500, HIGH, new Lsn(0x9030), AT, List.of());
    }

    private static TransactionBatch transaction(long xid, ChangeEvent... events) {
        Lsn lsn = new Lsn(xid * 0x10);
        List<ChangeEvent> renumbered = new ArrayList<>();
        for (ChangeEvent event : events) {
            renumbered.add(new ChangeEvent(new EventId(lsn, renumbered.size()), event.operation(),
                    new SourceInfo("db", event.source().table(), lsn, xid, AT, false), event.key(), event.before(),
                    event.after(), 1));
        }
        return new TransactionBatch(xid, lsn, new Lsn(lsn.value() + 8), AT, renumbered);
    }

    private static ChangeEvent insert(TableId table, int id) {
        return event(table, Operation.INSERT, Optional.empty(), Optional.of(Row.of(values("id", id, "val", 1))));
    }

    private static ChangeEvent update(TableId table, int id) {
        return event(table, Operation.UPDATE, Optional.empty(), Optional.of(Row.of(values("id", id, "val", 2))));
    }

    private static ChangeEvent delete(TableId table, int id) {
        return event(table, Operation.DELETE, Optional.of(Row.of(values("id", id))), Optional.empty());
    }

    private static ChangeEvent keyChange(int from, int to) {
        return event(ITEMS, Operation.UPDATE, Optional.of(Row.of(values("id", from))),
                Optional.of(Row.of(values("id", to, "val", 3))));
    }

    private static ChangeEvent truncate(TableId table) {
        return new ChangeEvent(new EventId(Lsn.ZERO, 0), Operation.TRUNCATE,
                new SourceInfo("db", table, Lsn.ZERO, 1, AT, false), new LinkedHashMap<>(), Optional.empty(),
                Optional.empty(), 1);
    }

    private static ChangeEvent event(TableId table, Operation operation, Optional<Row> before, Optional<Row> after) {
        Row keyed = after.orElseGet(before::orElseThrow);
        SequencedMap<String, ColumnValue> key = new LinkedHashMap<>();
        ColumnValue id = keyed.values().get("id");
        if (id != null) {
            key.put("id", id);
        }
        return new ChangeEvent(new EventId(Lsn.ZERO, 0), operation, new SourceInfo("db", table, Lsn.ZERO, 1, AT, false),
                key, before, after, 1);
    }

    private static SequencedMap<String, ColumnValue> values(Object... namesAndValues) {
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            values.put((String) namesAndValues[i], new IntegerValue((Integer) namesAndValues[i + 1]));
        }
        return values;
    }
}
