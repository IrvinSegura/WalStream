package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.MessageHandler;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.TableChunkReader;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class TableSnapshotCoordinatorTest {

    private static final TableId ORDERS = new TableId("public", "orders");
    private static final TableId ITEMS = new TableId("public", "items");
    private static final TableSnapshotRequestResult NOT_STREAMING = new TableSnapshotRequestResult(
            TableSnapshotRequestResult.Outcome.NOT_STREAMING, "not streaming");

    private final FakeSource source = new FakeSource();

    @Test
    void aTableTheDatabaseRefusesIsRefusedAndTheNextRequestMayStart() {
        TableSnapshotCoordinator coordinator = coordinator(Optional.empty());
        source.opening = table -> {
            throw new ReplicationSetupException("Table " + table + " has no primary key");
        };

        TableSnapshotRequestResult refused = coordinator.start(ORDERS, 10, () -> true, () -> NOT_STREAMING);

        assertThat(refused.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.REFUSED);
        assertThat(refused.message()).contains("no primary key");
        source.opening = table -> {
            throw new SQLException("connection refused", "08001");
        };
        TableSnapshotRequestResult unavailable = coordinator.start(ORDERS, 10, () -> true, () -> NOT_STREAMING);
        assertThat(unavailable.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.UNAVAILABLE);
        assertThat(unavailable.message()).contains("08001");
    }

    @Test
    void oneSnapshotAtATimeAndNoneOnceTheStreamEnded() throws Exception {
        TableSnapshotCoordinator coordinator = coordinator(Optional.empty());
        BlockingChunks first = new BlockingChunks();
        source.opening = table -> first;

        assertThat(coordinator.start(ORDERS, 10, () -> true, () -> NOT_STREAMING).outcome())
                .isEqualTo(TableSnapshotRequestResult.Outcome.STARTED);
        assertThat(first.watermarkAsked.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(coordinator.start(ITEMS, 10, () -> true, () -> NOT_STREAMING).outcome())
                .isEqualTo(TableSnapshotRequestResult.Outcome.BUSY);

        coordinator.streamEnded();

        assertThat(first.aborted.await(10, TimeUnit.SECONDS)).as("the running snapshot is stopped").isTrue();
        assertThat(coordinator.start(ITEMS, 10, () -> true, () -> NOT_STREAMING)).isSameAs(NOT_STREAMING);
    }

    @Test
    void aStartWhileNotStreamingDoesNotTouchTheDatabase() {
        TableSnapshotCoordinator coordinator = coordinator(Optional.empty());
        source.opening = table -> {
            throw new AssertionError("opened " + table);
        };

        assertThat(coordinator.start(ORDERS, 10, () -> false, () -> NOT_STREAMING)).isSameAs(NOT_STREAMING);
    }

    @Test
    void snapshotsQueuedForSeveralTablesAreNotReplacedByARequest() throws Exception {
        MemoryProgressStore store = new MemoryProgressStore();
        TableSnapshotCoordinator coordinator = coordinator(Optional.of(store));
        coordinator.queue(List.of(ORDERS, ITEMS), 100);

        TableSnapshotRequestResult busy = coordinator.start(ORDERS, 10, () -> true, () -> NOT_STREAMING);

        assertThat(busy.outcome()).isEqualTo(TableSnapshotRequestResult.Outcome.BUSY);
        assertThat(busy.message()).contains("queued, from table " + ORDERS);
        assertThat(store.saved.get()).contains(SnapshotProgress.start(List.of(ORDERS, ITEMS), 100));
    }

    @Test
    void aStartedSnapshotIsSavedSoARestartResumesIt() throws Exception {
        MemoryProgressStore store = new MemoryProgressStore();
        TableSnapshotCoordinator coordinator = coordinator(Optional.of(store));
        BlockingChunks chunks = new BlockingChunks();
        source.opening = table -> chunks;

        coordinator.start(ORDERS, 10, () -> true, () -> NOT_STREAMING);

        assertThat(store.saved.get()).contains(SnapshotProgress.start(List.of(ORDERS), 10));
        coordinator.streamEnded();
        assertThat(chunks.aborted.await(10, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void queuingNeedsAProgressStore() {
        assertThatIllegalStateException()
                .isThrownBy(() -> coordinator(Optional.empty()).queue(List.of(ORDERS), 10))
                .withMessageContaining("progress store");
    }

    private TableSnapshotCoordinator coordinator(Optional<SnapshotProgressStore> store) {
        return new TableSnapshotCoordinator("db", source, new TypeConverter(), () -> Lsn.ZERO, (table, e) -> { },
                store);
    }

    @FunctionalInterface
    private interface Opening {
        TableChunkSource open(TableId table) throws SQLException;
    }

    /** A source whose only use here is opening chunk readers. */
    private static final class FakeSource implements ChangeSource {

        volatile Opening opening = table -> {
            throw new AssertionError("no chunks expected");
        };

        @Override
        public TableChunkSource openTableChunks(TableId table) throws SQLException {
            return opening.open(table);
        }

        @Override
        public void stream(Lsn startLsn, MessageHandler handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void confirm(Lsn lsn) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void stop() {
        }

        @Override
        public InitialSnapshot.Outcome snapshotIfNeeded(InitialSnapshot.Handler handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void requireNoPendingSnapshot() {
        }

        @Override
        public Set<TableId> publishedTables() {
            return Set.of(ORDERS, ITEMS);
        }

        @Override
        public void emitHeartbeat() {
        }

        @Override
        public void close() {
        }
    }

    /** A table whose first watermark never lands, so its snapshot runs until stopped. */
    private static final class BlockingChunks implements TableChunkSource {

        final CountDownLatch watermarkAsked = new CountDownLatch(1);
        final CountDownLatch aborted = new CountDownLatch(1);

        @Override
        public List<String> keyColumns() {
            return List.of("id");
        }

        @Override
        public String writeWatermark(String content) throws SQLException {
            watermarkAsked.countDown();
            try {
                aborted.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new SQLException("aborted");
        }

        @Override
        public TableChunkReader.Chunk read(Optional<List<String>> afterKey, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void abort() {
            aborted.countDown();
        }

        @Override
        public void close() {
            aborted.countDown();
        }
    }

    private static final class MemoryProgressStore implements SnapshotProgressStore {

        final AtomicReference<Optional<SnapshotProgress>> saved = new AtomicReference<>(Optional.empty());

        @Override
        public Optional<SnapshotProgress> load() {
            return saved.get();
        }

        @Override
        public void save(SnapshotProgress progress) {
            saved.set(Optional.of(progress));
        }

        @Override
        public void clear() {
            saved.set(Optional.empty());
        }
    }
}
