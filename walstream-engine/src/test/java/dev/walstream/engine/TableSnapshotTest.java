package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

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
import dev.walstream.engine.TransactionReader.CompletedTransaction;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.TableChunkReader;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The two threads of a table snapshot, against a scripted database and a scripted stream. */
@Timeout(30)
class TableSnapshotTest {

    private static final TableId ITEMS = new TableId("public", "items");
    private static final TableSchema SCHEMA = new TableSchema(ITEMS, 1, List.of(
            new ColumnSchema("id", 23, -1, true), new ColumnSchema("val", 23, -1, false)));
    private static final Instant AT = Instant.parse("2026-11-26T10:00:00Z");
    private static final Duration WAIT = Duration.ofSeconds(10);

    // What the database commits, in commit order: the stream reads it from here.
    private final BlockingQueue<CompletedTransaction> wal = new LinkedBlockingQueue<>();
    private final AtomicLong nextXid = new AtomicLong(1_000);
    // What the stream hands to the sinks.
    private final List<TransactionBatch> handedOver = new CopyOnWriteArrayList<>();
    private final List<Exception> failures = new CopyOnWriteArrayList<>();
    // Where the sinks delivered up to: what the stream handed over, unless a test holds it back.
    private final AtomicReference<Lsn> delivered = new AtomicReference<>(Lsn.ZERO);
    private volatile boolean holdDelivery;
    private volatile boolean streaming = true;
    private Thread stream;

    @AfterEach
    void stopStream() throws InterruptedException {
        streaming = false;
        if (stream != null) {
            stream.join(WAIT);
        }
    }

    @Test
    void readsEveryChunkAndDropsTheRowsTheStreamChangedMeanwhile() {
        ScriptedTable table = new ScriptedTable(List.of(1, 2, 3, 4, 5));
        // While the first chunk is read, row 2 is updated: its commit lands between the watermarks.
        table.duringRead = chunk -> {
            if (chunk == 1) {
                commit(update(2, 99));
            }
        };
        TableSnapshot snapshot = snapshot(table, 2);
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        TableSnapshotStatus status = snapshot.status();
        assertThat(status.state()).isEqualTo(TableSnapshotStatus.State.FINISHED);
        assertThat(status.chunks()).isEqualTo(3);
        assertThat(status.rowsRead()).isEqualTo(5);
        assertThat(status.rowsDropped()).isEqualTo(1);
        assertThat(status.endedAt()).isPresent();
        assertThat(readIds()).containsExactly(1L, 3L, 4L, 5L);
        // The update reached the sinks before the chunk that would have overwritten it.
        int update = indexOf(batch -> batch.events().stream().anyMatch(e -> e.operation() == Operation.UPDATE));
        int firstChunk = indexOf(batch -> batch.events().stream().anyMatch(e -> e.operation() == Operation.READ));
        assertThat(update).isLessThan(firstChunk);
        assertThat(table.closed).isTrue();
        assertThat(failures).isEmpty();
    }

    @Test
    void aChangeStreamedJustBeforeTheSnapshotThatItsChunkCannotSeeStillDropsTheRow() {
        ScriptedTable table = new ScriptedTable(List.of(1, 2, 3));
        // Streamed and delivered before the snapshot started, but still invisible to the chunk's
        // snapshot (a commit becomes visible a moment after it reaches the WAL).
        TransactionBatch earlier = update(2, 99).batch();
        TableSnapshot snapshot = new TableSnapshot("db", ITEMS, table, 10, new TypeConverter(), delivered::get,
                Clock.fixed(AT, ZoneOffset.UTC), (failed, failure) -> failures.add(failure), List.of(earlier));
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        assertThat(snapshot.status().state()).isEqualTo(TableSnapshotStatus.State.FINISHED);
        assertThat(readIds()).containsExactly(1L, 3L);
        assertThat(snapshot.status().rowsDropped()).isEqualTo(1);
    }

    @Test
    void readsTheNextChunkAfterTheLastKeyOfThePreviousOne() {
        ScriptedTable table = new ScriptedTable(List.of(1, 2, 3, 4));
        TableSnapshot snapshot = snapshot(table, 2);
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        // A full last chunk needs one more, empty read to know it was the last.
        assertThat(table.afterKeys).containsExactly(Optional.empty(), Optional.of(List.of("2")),
                Optional.of(List.of("4")));
        assertThat(snapshot.status().chunks()).isEqualTo(3);
    }

    @Test
    void watermarksOfAnotherWindowAreIgnored() {
        ScriptedTable table = new ScriptedTable(List.of(1));
        table.duringRead = chunk -> commit(watermark("high:someone-else"));
        TableSnapshot snapshot = snapshot(table, 10);
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        assertThat(readIds()).containsExactly(1L);
        assertThat(snapshot.status().chunks()).isEqualTo(1);
    }

    @Test
    void itFinishesOnlyOnceTheSinksDeliveredTheLastChunk() {
        holdDelivery = true;
        ScriptedTable table = new ScriptedTable(List.of(1));
        TableSnapshot snapshot = snapshot(table, 10);
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !readIds().isEmpty());
        assertThat(snapshot.status().state()).isEqualTo(TableSnapshotStatus.State.RUNNING);
        delivered.set(handedOver.getLast().endLsn());
        await().atMost(WAIT).until(() -> !snapshot.running());
        assertThat(snapshot.status().state()).isEqualTo(TableSnapshotStatus.State.FINISHED);
    }

    @Test
    void anObserverThatThrowsNeitherReachesTheStreamNorHidesTheFailure() {
        ScriptedTable table = new ScriptedTable(List.of(1));
        table.failure = new SQLException("connection lost", "08006");
        TableSnapshot snapshot = new TableSnapshot("db", ITEMS, table, 10, new TypeConverter(), delivered::get,
                Clock.fixed(AT, ZoneOffset.UTC), (failed, failure) -> {
                    throw new IllegalStateException("observer failed");
                });
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        assertThat(snapshot.status().failure()).contains("The database refused a chunk read (SQLSTATE 08006)");
    }

    @Test
    void aFailedChunkFailsTheSnapshotWithoutRowDataAndTheStreamGoesOn() {
        ScriptedTable table = new ScriptedTable(List.of(1, 2));
        table.failure = new SQLException("invalid input syntax for type integer: \"secret\"", "22P02");
        TableSnapshot snapshot = snapshot(table, 10);
        startStream(snapshot);

        snapshot.start();

        await().atMost(WAIT).until(() -> !snapshot.running());
        TableSnapshotStatus status = snapshot.status();
        assertThat(status.state()).isEqualTo(TableSnapshotStatus.State.FAILED);
        assertThat(status.failure()).contains("The database refused a chunk read (SQLSTATE 22P02)");
        assertThat(failures).containsExactly(table.failure);
        assertThat(table.closed).isTrue();
        commit(update(1, 5));
        await().atMost(WAIT).until(() -> handedOver.stream().anyMatch(batch -> !batch.isEmpty()));
        assertThat(readIds()).isEmpty();
    }

    @Test
    void aStopWhileWaitingForTheHighWatermarkEndsIt() {
        ScriptedTable table = new ScriptedTable(List.of(1, 2));
        TableSnapshot snapshot = snapshot(table, 10);
        // No stream: the high watermark is never reached.

        snapshot.start();
        await().atMost(WAIT).until(() -> table.afterKeys.size() == 1 && wal.size() == 2);
        snapshot.stop();

        assertThat(snapshot.status().state()).isEqualTo(TableSnapshotStatus.State.STOPPED);
        assertThat(table.aborted).isTrue();
        await().atMost(WAIT).until(() -> table.closed);
        assertThat(snapshot.observe(wal.poll())).isNotNull();
        assertThat(failures).isEmpty();
    }

    private TableSnapshot snapshot(ScriptedTable table, int chunkSize) {
        return new TableSnapshot("db", ITEMS, table, chunkSize, new TypeConverter(), delivered::get, Clock.fixed(AT, ZoneOffset.UTC),
                (failed, failure) -> failures.add(failure));
    }

    private void startStream(TableSnapshot snapshot) {
        stream = Thread.ofPlatform().name("test-stream").start(() -> {
            try {
                while (streaming) {
                    CompletedTransaction next = wal.poll(10, TimeUnit.MILLISECONDS);
                    if (next != null) {
                        TransactionBatch batch = snapshot.observe(next);
                        handedOver.add(batch);
                        if (!holdDelivery) {
                            delivered.set(batch.endLsn());
                        }
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private List<Long> readIds() {
        return handedOver.stream().flatMap(batch -> batch.events().stream())
                .filter(event -> event.operation() == Operation.READ)
                .map(event -> ((IntegerValue) event.key().get("id")).value()).toList();
    }

    private int indexOf(Predicate<TransactionBatch> test) {
        for (int i = 0; i < handedOver.size(); i++) {
            if (test.test(handedOver.get(i))) {
                return i;
            }
        }
        return -1;
    }

    private void commit(CompletedTransaction transaction) {
        wal.add(transaction);
    }

    private CompletedTransaction watermark(String content) {
        return new CompletedTransaction(batch(List.of()), List.of(content));
    }

    private CompletedTransaction update(int id, int val) {
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        values.put("id", new IntegerValue(id));
        values.put("val", new IntegerValue(val));
        TransactionBatch shell = batch(List.of());
        ChangeEvent event = new ChangeEvent(new EventId(shell.commitLsn(), 0), Operation.UPDATE,
                new SourceInfo("db", ITEMS, shell.commitLsn(), shell.xid(), AT, false),
                new LinkedHashMap<>(Map.of("id", new IntegerValue(id))), Optional.empty(),
                Optional.of(Row.of(values)), 1);
        return new CompletedTransaction(new TransactionBatch(shell.xid(), shell.commitLsn(), shell.endLsn(), AT,
                List.of(event)), List.of());
    }

    private TransactionBatch batch(List<ChangeEvent> events) {
        long xid = nextXid.getAndIncrement();
        Lsn lsn = new Lsn(xid * 0x100);
        return new TransactionBatch(xid, lsn, new Lsn(lsn.value() + 0x30), AT, events);
    }

    /** A table of rows {@code (id, id * 10)} read by key; its watermarks go to the scripted WAL. */
    private final class ScriptedTable implements TableChunkSource {

        private final List<Integer> ids;
        final List<Optional<List<String>>> afterKeys = new CopyOnWriteArrayList<>();
        // Runs during the read of chunk n (from 1), as a concurrent writer would.
        volatile Consumer<Integer> duringRead = chunk -> { };
        volatile SQLException failure;
        volatile boolean aborted;
        volatile boolean closed;

        ScriptedTable(List<Integer> ids) {
            this.ids = ids;
        }

        @Override
        public List<String> keyColumns() {
            return List.of("id");
        }

        @Override
        public String writeWatermark(String content) {
            commit(watermark(content));
            // Like the chunks: sees no transaction of the test.
            return "1:1:";
        }

        @Override
        public TableChunkReader.Chunk read(Optional<List<String>> afterKey, int limit) throws SQLException {
            afterKeys.add(afterKey);
            if (failure != null) {
                throw failure;
            }
            duringRead.accept(afterKeys.size());
            int after = afterKey.map(key -> Integer.parseInt(key.getFirst())).orElse(Integer.MIN_VALUE);
            List<List<String>> rows = ids.stream().filter(id -> id > after).limit(limit)
                    .map(id -> List.of(Integer.toString(id), Integer.toString(id * 10))).toList();
            Optional<List<String>> last = rows.isEmpty() ? Optional.empty() : Optional.of(List.of(rows.getLast().getFirst()));
            // Sees no transaction of the test (they start at 1,000): every change counts.
            return new TableChunkReader.Chunk(SCHEMA, "1:1:", rows, last);
        }

        @Override
        public void abort() {
            aborted = true;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
