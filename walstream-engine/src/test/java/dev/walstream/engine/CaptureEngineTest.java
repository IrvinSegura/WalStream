package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.pipeline.Masking;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.MessageHandler;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.StreamControl;
import dev.walstream.sinks.DeliveryException;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The engine's rules, against a scripted stream instead of PostgreSQL. */
@Timeout(30)
class CaptureEngineTest {

    private static final int RELATION_OID = 16_391;
    private static final int INT4_OID = 23;
    private static final long WAIT_SECONDS = 10;
    private static final TableId ITEMS = new TableId("public", "items");
    // Snapshot batches carry no transaction id.
    private static final long SNAPSHOT_XID = 0;

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    @Test
    void confirmsWhatEverySinkDeliveredAndStopsAtTheLimit() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2, 3));
        RecordingSink first = new RecordingSink("first");
        RecordingSink second = new RecordingSink("second");

        engine(source, List.of(first, second), CaptureOptions.of(Lsn.ZERO, true, 3)).run();

        assertThat(xids(first)).containsExactly(1L, 2L, 3L);
        assertThat(xids(second)).containsExactly(1L, 2L, 3L);
        assertThat(source.confirmed()).isEqualTo(end(3));
    }

    @Test
    void withoutConfirmationNothingIsConfirmed() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));
        CaptureEngine engine = engine(source, List.of(new RecordingSink("sink")), CaptureOptions.of(Lsn.ZERO, false, 1));

        engine.run();

        assertThat(source.confirmed()).isEqualTo(Lsn.ZERO);
        assertThat(engine.deliveredLsn()).isEqualTo(end(1));
    }

    @Test
    void theLimitCountsOnlyTransactionsWithChanges() throws Exception {
        List<RawMessage> messages = new ArrayList<>(List.of(relation()));
        messages.addAll(List.of(begin(1), commit(1))); // changes no published table
        messages.addAll(transactions(2, 3, 4).subList(1, 10));
        ScriptedSource source = new ScriptedSource(messages);
        RecordingSink sink = new RecordingSink("sink");

        engine(source, List.of(sink), CaptureOptions.of(Lsn.ZERO, true, 2)).run();

        assertThat(xids(sink)).containsExactly(2L, 3L);
        assertThat(source.confirmed()).isEqualTo(end(3));
    }

    @Test
    void aFailingSinkStopsTheStreamAndNothingFromItsFailureOnIsConfirmed() {
        ScriptedSource source = new ScriptedSource(transactions(1, 2, 3));
        CaptureEngine engine = engine(source, List.of(new RecordingSink("healthy"), new FailingSink(2)),
                CaptureOptions.of(Lsn.ZERO, true, 0));

        assertThatThrownBy(engine::run)
                .isInstanceOf(DeliveryException.class)
                .hasMessageStartingWith("Sink failing failed to deliver transaction 2");
        // The healthy sink may not have reached the first transaction when the stream stopped.
        assertThat(source.confirmed()).isLessThanOrEqualTo(end(1));
    }

    @Test
    void aStopDeliversWhatIsQueuedAndConfirmsIt() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2, 3));
        RecordingSink sink = new RecordingSink("sink");
        sink.hold();
        CaptureEngine engine = engine(source, List.of(sink), CaptureOptions.of(Lsn.ZERO, true, 0));
        Future<?> running = start(engine);
        source.awaitFed();

        engine.stop();
        sink.release();

        running.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(xids(sink)).containsExactly(1L, 2L, 3L);
        assertThat(source.confirmed()).isEqualTo(end(3));
    }

    @Test
    void whatIsStillQueuedAfterTheDrainTimeoutIsNotConfirmed() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2));
        RecordingSink stuck = new RecordingSink("stuck");
        stuck.hold();
        CaptureEngine engine = engine(source, List.of(stuck), new CaptureOptions(Lsn.ZERO, true, 0, Duration.ofMillis(100)),
                4);
        Future<?> running = start(engine);
        source.awaitFed();

        engine.stop();

        running.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(stuck.transactions()).isEmpty();
        assertThat(source.confirmed()).isEqualTo(Lsn.ZERO);
    }

    @Test
    void aFullQueueKeepsTheStreamAliveUntilThereIsRoom() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2, 3, 4));
        RecordingSink slow = new RecordingSink("slow");
        slow.hold();
        CaptureEngine engine = engine(source, List.of(slow), CaptureOptions.of(Lsn.ZERO, true, 4), 1);
        Future<?> running = start(engine);

        source.awaitKeepAlive();
        slow.release();

        running.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(xids(slow)).containsExactly(1L, 2L, 3L, 4L);
        assertThat(source.confirmed()).isEqualTo(end(4));
    }

    @Test
    void runsOnlyOnce() throws Exception {
        CaptureEngine engine = engine(new ScriptedSource(transactions(1)), List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 1));
        engine.run();

        assertThatIllegalStateException().isThrownBy(engine::run);
    }

    @Test
    void deliversTheSnapshotBeforeStreamingAndTransformsBoth() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2));
        source.snapshotRows = List.of(List.of("10"), List.of("11"), List.of("12"));
        RecordingSink sink = new RecordingSink("sink");
        EventTransformer renamed = EventTransformer.builder()
                .renameTable(ITEMS, new TableId("catalog", "products"))
                .build();

        new CaptureEngine("db", source, List.of(SinkConfig.of(sink)), renamed,
                CaptureOptions.of(Lsn.ZERO, true, 2).withInitialSnapshot(true), CaptureObserver.NONE).run();

        List<ChangeEvent> events = sink.transactions().stream().flatMap(batch -> batch.events().stream()).toList();
        assertThat(events).extracting(event -> event.operation().code()).containsExactly("r", "r", "r", "c", "c");
        assertThat(events).allMatch(event -> event.source().table().equals(new TableId("catalog", "products")));
        assertThat(events.getFirst().id().toString()).isEqualTo("0/FF:0");
        assertThat(events.getFirst().source().snapshot()).isTrue();
        assertThat(source.confirmed()).isEqualTo(end(2));
    }

    @Test
    void aSinkThatFailsDuringTheSnapshotFailsTheRunBeforeStreaming() {
        ScriptedSource source = new ScriptedSource(transactions(1));
        source.snapshotRows = List.of(List.of("10"), List.of("11"));
        CaptureEngine engine = engine(source, List.of(new FailingSink(SNAPSHOT_XID)),
                CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true));

        assertThatThrownBy(engine::run).isInstanceOf(DeliveryException.class);
        assertThat(source.snapshotOutcome).as("the snapshot did not complete").isNull();
        assertThat(source.streamed).isFalse();
        assertThat(source.confirmed()).isEqualTo(Lsn.ZERO);
    }

    @Test
    void aRuleOnATableThatIsNotPublishedStopsTheRunBeforeAnything() {
        ScriptedSource source = new ScriptedSource(transactions(1));
        EventTransformer misspelled = EventTransformer.builder()
                .maskColumns(new TableId("public", "Items"), List.of("id"), Masking.redact())
                .build();
        CaptureEngine engine = new CaptureEngine("db", source, List.of(SinkConfig.of(new RecordingSink("sink"))),
                misspelled, CaptureOptions.of(Lsn.ZERO, true, 0), CaptureObserver.NONE);

        assertThatThrownBy(engine::run).isInstanceOf(ReplicationSetupException.class).hasMessageContaining("Items");
        assertThat(source.streamed).isFalse();
    }

    @Test
    void aStopDuringTheSnapshotAbandonsItAndDoesNotStream() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));
        source.snapshotRows = List.of(List.of("10"), List.of("11"));
        RecordingSink sink = new RecordingSink("sink");
        CaptureEngine engine = engine(source, List.of(sink), CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true));
        source.beforeFirstRow = engine::stop;

        engine.run();

        assertThat(source.snapshotOutcome).isEqualTo(InitialSnapshot.Outcome.STOPPED);
        assertThat(source.streamed).isFalse();
    }

    @Test
    void withoutTheSnapshotAnUnfinishedOneStopsTheRun() {
        ScriptedSource source = new ScriptedSource(transactions(1));
        source.snapshotPending = true;

        assertThatThrownBy(() -> engine(source, List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 0)).run())
                .isInstanceOf(ReplicationSetupException.class);
        assertThat(source.streamed).isFalse();
    }

    @Test
    void statusShowsThePhasePositionsAndSinks() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2));
        CaptureEngine engine = engine(source, List.of(new RecordingSink("first"), new RecordingSink("second")),
                CaptureOptions.of(Lsn.ZERO, true, 2));
        assertThat(engine.status().phase()).isEqualTo(CaptureStatus.Phase.NOT_STARTED);

        engine.run();

        CaptureStatus status = engine.status();
        assertThat(status.phase()).isEqualTo(CaptureStatus.Phase.STOPPED);
        assertThat(status.receivedLsn()).isEqualTo(end(2));
        assertThat(status.deliveredLsn()).isEqualTo(end(2));
        // The scripted Begin messages carry commit time 0: the PostgreSQL epoch.
        assertThat(status.lastDeliveredCommit()).contains(Instant.parse("2000-01-01T00:00:00Z"));
        assertThat(status.lastHeartbeat()).isEmpty();
        assertThat(status.sinks()).extracting(CaptureStatus.SinkStatus::name).containsExactly("first", "second");
        assertThat(status.sinks()).allSatisfy(sink -> {
            assertThat(sink.deliveredLsn()).isEqualTo(end(2));
            assertThat(sink.paused()).isFalse();
        });
        assertThat(source.closed).isTrue();
    }

    @Test
    void aFailedRunShowsAsFailed() {
        ScriptedSource source = new ScriptedSource(transactions(1));
        CaptureEngine engine = engine(source, List.of(new FailingSink(1)), CaptureOptions.of(Lsn.ZERO, true, 0));

        assertThatThrownBy(engine::run).isInstanceOf(DeliveryException.class);

        assertThat(engine.status().phase()).isEqualTo(CaptureStatus.Phase.FAILED);
        assertThat(source.closed).isTrue();
    }

    @Test
    void theObserverHearsEveryTransactionAndBatch() throws Exception {
        RecordingObserver observer = new RecordingObserver();

        engine(new ScriptedSource(transactions(1, 2, 3)), List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 3), observer).run();

        assertThat(observer.events.get()).isEqualTo(3);
        assertThat(observer.batches.get()).isEqualTo(3);
    }

    @Test
    void aPausedSinkHoldsTheConfirmedPositionBackUntilItIsResumed() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1, 2, 3));
        RecordingSink running = new RecordingSink("running");
        RecordingSink paused = new RecordingSink("paused");
        CaptureEngine engine = engine(source, List.of(running, paused), CaptureOptions.of(Lsn.ZERO, true, 0));
        assertThat(engine.pauseSink("paused")).isTrue();
        assertThat(engine.pauseSink("missing")).isFalse();
        Future<?> run = start(engine);

        source.awaitFed();
        awaitUntil(() -> running.transactions().size() == 3);
        assertThat(paused.transactions()).isEmpty();
        assertThat(source.confirmed()).isEqualTo(Lsn.ZERO);
        assertThat(engine.status().sinks()).filteredOn(CaptureStatus.SinkStatus::paused)
                .extracting(CaptureStatus.SinkStatus::name).containsExactly("paused");

        assertThat(engine.resumeSink("paused")).isTrue();
        awaitUntil(() -> source.confirmed().equals(end(3)));
        engine.stop();
        run.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(xids(paused)).containsExactly(1L, 2L, 3L);
    }

    @Test
    void writesHeartbeatsWhileStreaming() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));
        RecordingObserver observer = new RecordingObserver();
        CaptureEngine engine = engine(source, List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(Duration.ofMillis(5), Duration.ZERO), observer);
        Future<?> run = start(engine);

        awaitUntil(() -> observer.heartbeatsSent.get() >= 2);
        assertThat(engine.status().lastHeartbeat()).isPresent();
        engine.stop();
        run.get(WAIT_SECONDS, TimeUnit.SECONDS);

        int afterStop = source.heartbeats.get();
        // No heartbeat after the run: the count holds still for a while.
        await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(1))
                .until(() -> source.heartbeats.get() == afterStop);
    }

    @Test
    void aFailedHeartbeatIsReportedAndStreamingGoesOn() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));
        source.heartbeatFailure = new SQLException("database restarting");
        RecordingObserver observer = new RecordingObserver();
        CaptureEngine engine = engine(source, List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(Duration.ofMillis(5), Duration.ZERO), observer);
        Future<?> run = start(engine);

        awaitUntil(() -> observer.heartbeatsFailed.get() >= 2);
        assertThat(engine.status().phase()).isEqualTo(CaptureStatus.Phase.STREAMING);
        assertThat(engine.status().lastHeartbeat()).isEmpty();
        assertThat(engine.status().heartbeatFailure()).contains("SQLException");
        source.heartbeatFailure = null;
        awaitUntil(() -> engine.status().heartbeatFailure().isEmpty());
        engine.stop();
        run.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    @Test
    void aReadOnlyServerStopsTheHeartbeatsAndTheStatusSaysWhy() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));
        source.heartbeatFailure = new SQLException("cannot execute in a read-only transaction", "25006");
        RecordingObserver observer = new RecordingObserver();
        CaptureEngine engine = engine(source, List.of(new RecordingSink("sink")),
                CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(Duration.ofMillis(5), Duration.ZERO), observer);
        Future<?> run = start(engine);

        awaitUntil(() -> observer.heartbeatsFailed.get() >= 1);
        // No retry every interval: the server would refuse each one the same way.
        await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(1))
                .until(() -> source.heartbeats.get() == 1);
        assertThat(engine.status().heartbeatFailure()).hasValueSatisfying(
                reason -> assertThat(reason).contains("read-only"));
        assertThat(engine.status().phase()).isEqualTo(CaptureStatus.Phase.STREAMING);
        engine.stop();
        run.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    @Test
    void withoutAHeartbeatIntervalNoHeartbeatIsWritten() throws Exception {
        ScriptedSource source = new ScriptedSource(transactions(1));

        engine(source, List.of(new RecordingSink("sink")), CaptureOptions.of(Lsn.ZERO, true, 1)).run();

        assertThat(source.heartbeats.get()).isZero();
    }

    private static void awaitUntil(BooleanSupplier condition) {
        await().atMost(WAIT_SECONDS, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(1))
                .until(condition::getAsBoolean);
    }

    private static CaptureEngine engine(ChangeSource source, List<? extends Sink> sinks, CaptureOptions options) {
        return engine(source, sinks, options, CaptureObserver.NONE);
    }

    // Each sink with this queue capacity.
    private static CaptureEngine engine(ChangeSource source, List<? extends Sink> sinks, CaptureOptions options,
            int queueCapacity) {
        return new CaptureEngine("db", source,
                sinks.stream().map(sink -> SinkConfig.of(sink).withQueueCapacity(queueCapacity)).toList(),
                EventTransformer.NONE, options, CaptureObserver.NONE);
    }

    private static CaptureEngine engine(ChangeSource source, List<? extends Sink> sinks, CaptureOptions options,
            CaptureObserver observer) {
        return new CaptureEngine("db", source, sinks.stream().map(SinkConfig::of).toList(), EventTransformer.NONE,
                options, observer);
    }

    private Future<?> start(CaptureEngine engine) {
        return executor.submit(() -> {
            engine.run();
            return null;
        });
    }

    private static List<Long> xids(RecordingSink sink) {
        return sink.transactions().stream().map(TransactionBatch::xid).toList();
    }

    private static Lsn commitLsn(int xid) {
        return new Lsn(xid * 0x100L);
    }

    private static Lsn end(int xid) {
        return new Lsn(xid * 0x100L + 0x30);
    }

    /** A Relation for table public.items (id int4, the key), then one insert per transaction. */
    private static List<RawMessage> transactions(int... xids) {
        List<RawMessage> messages = new ArrayList<>(List.of(relation()));
        for (int xid : xids) {
            messages.add(begin(xid));
            messages.add(insert(xid));
            messages.add(commit(xid));
        }
        return messages;
    }

    private static RawMessage relation() {
        ByteBuffer bytes = ByteBuffer.allocate(64).put((byte) 'R').putInt(RELATION_OID);
        cstring(bytes, "public");
        cstring(bytes, "items");
        bytes.put((byte) 'd').putShort((short) 1).put((byte) 1);
        cstring(bytes, "id");
        bytes.putInt(INT4_OID).putInt(-1);
        return message(Lsn.ZERO, bytes);
    }

    private static RawMessage begin(int xid) {
        return message(commitLsn(xid), ByteBuffer.allocate(21).put((byte) 'B').putLong(commitLsn(xid).value())
                .putLong(0).putInt(xid));
    }

    private static RawMessage insert(int xid) {
        byte[] id = Integer.toString(xid).getBytes(StandardCharsets.UTF_8);
        return message(commitLsn(xid), ByteBuffer.allocate(16 + id.length).put((byte) 'I').putInt(RELATION_OID)
                .put((byte) 'N').putShort((short) 1).put((byte) 't').putInt(id.length).put(id));
    }

    private static RawMessage commit(int xid) {
        return message(commitLsn(xid), ByteBuffer.allocate(26).put((byte) 'C').put((byte) 0)
                .putLong(commitLsn(xid).value()).putLong(end(xid).value()).putLong(0));
    }

    private static void cstring(ByteBuffer bytes, String value) {
        bytes.put(value.getBytes(StandardCharsets.UTF_8)).put((byte) 0);
    }

    private static RawMessage message(Lsn walStart, ByteBuffer bytes) {
        byte[] data = new byte[bytes.position()];
        bytes.flip().get(data);
        return RawMessage.of(walStart, data);
    }

    /**
     * Hands its messages to the handler like {@link dev.walstream.postgres.ReplicationSource}: in
     * order, until stopped, then {@code beforeClose}. Records what is confirmed.
     */
    private static final class ScriptedSource implements ChangeSource {

        private final List<RawMessage> messages;
        private final AtomicLong confirmed = new AtomicLong();
        private final CountDownLatch fed = new CountDownLatch(1);
        private final CountDownLatch keptAlive = new CountDownLatch(1);
        private final AtomicInteger keepAlives = new AtomicInteger();
        private volatile boolean running = true;
        private final CountDownLatch stopped = new CountDownLatch(1);
        // The initial snapshot: rows of public.items (id int4, the key), at consistent point 0/100.
        List<List<String>> snapshotRows = List.of();
        boolean snapshotPending;
        Runnable beforeFirstRow = () -> { };
        volatile InitialSnapshot.Outcome snapshotOutcome;
        volatile boolean streamed;
        volatile boolean closed;
        volatile SQLException heartbeatFailure;
        final AtomicInteger heartbeats = new AtomicInteger();

        ScriptedSource(List<RawMessage> messages) {
            this.messages = messages;
        }

        @Override
        public void stream(Lsn startLsn, MessageHandler handler) throws SQLException, InterruptedException {
            if (!running) {
                return;
            }
            streamed = true;
            StreamControl control = new StreamControl() {
                @Override
                public void keepAlive() {
                    keepAlives.incrementAndGet();
                    keptAlive.countDown();
                }

                @Override
                public boolean isStopping() {
                    return !running;
                }
            };
            for (RawMessage message : messages) {
                if (!running) {
                    break;
                }
                handler.handle(message, control);
            }
            fed.countDown();
            stopped.await();
            handler.beforeClose(control);
        }

        @Override
        public void confirm(Lsn lsn) {
            confirmed.accumulateAndGet(lsn.value(), Math::max);
        }

        @Override
        public void stop() {
            running = false;
            stopped.countDown();
        }

        @Override
        public InitialSnapshot.Outcome snapshotIfNeeded(InitialSnapshot.Handler handler) throws InterruptedException {
            snapshotOutcome = takeSnapshot(handler);
            return snapshotOutcome;
        }

        private InitialSnapshot.Outcome takeSnapshot(InitialSnapshot.Handler handler) throws InterruptedException {
            TableSchema schema = new TableSchema(ITEMS, 1, List.of(new ColumnSchema("id", INT4_OID, -1, true)));
            handler.started(new Lsn(0x100), Instant.parse("2026-11-25T10:00:00Z"));
            beforeFirstRow.run();
            for (List<String> row : snapshotRows) {
                if (!handler.row(schema, row)) {
                    return InitialSnapshot.Outcome.STOPPED;
                }
            }
            return handler.finished() ? InitialSnapshot.Outcome.TAKEN : InitialSnapshot.Outcome.STOPPED;
        }

        @Override
        public void requireNoPendingSnapshot() {
            if (snapshotPending) {
                throw new ReplicationSetupException("unfinished snapshot");
            }
        }

        @Override
        public Set<TableId> publishedTables() {
            return Set.of(ITEMS);
        }

        @Override
        public TableChunkSource openTableChunks(TableId table) {
            throw new UnsupportedOperationException("Table snapshots are tested in TableSnapshotTest");
        }

        @Override
        public void emitHeartbeat() throws SQLException {
            heartbeats.incrementAndGet();
            if (heartbeatFailure != null) {
                throw heartbeatFailure;
            }
        }

        @Override
        public void close() {
            closed = true;
        }

        Lsn confirmed() {
            return new Lsn(confirmed.get());
        }

        void awaitFed() throws InterruptedException {
            assertThat(fed.await(WAIT_SECONDS, TimeUnit.SECONDS)).as("every message handed over").isTrue();
        }

        void awaitKeepAlive() throws InterruptedException {
            assertThat(keptAlive.await(WAIT_SECONDS, TimeUnit.SECONDS)).as("a keepalive while waiting").isTrue();
        }
    }

    /** Counts what it hears. */
    private static final class RecordingObserver implements CaptureObserver {

        final AtomicInteger events = new AtomicInteger();
        final AtomicInteger batches = new AtomicInteger();
        final AtomicInteger heartbeatsSent = new AtomicInteger();
        final AtomicInteger heartbeatsFailed = new AtomicInteger();

        @Override
        public void transactionHandedOver(TransactionBatch transaction) {
            events.addAndGet(transaction.events().size());
        }

        @Override
        public void batchDelivered(String sink, int count, Duration duration) {
            batches.incrementAndGet();
        }

        @Override
        public void heartbeatSent() {
            heartbeatsSent.incrementAndGet();
        }

        @Override
        public void heartbeatFailed(Exception failure) {
            heartbeatsFailed.incrementAndGet();
        }
    }

    /** Delivers until the transaction {@code failOn}, which it refuses. */
    private static final class FailingSink implements Sink {

        private final long failOn;

        FailingSink(long failOn) {
            this.failOn = failOn;
        }

        @Override
        public String name() {
            return "failing";
        }

        @Override
        public void deliver(TransactionBatch transaction) throws SinkException {
            if (transaction.xid() == failOn) {
                throw new SinkException("down");
            }
        }
    }
}
