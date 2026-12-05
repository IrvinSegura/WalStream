package dev.walstream.sinks;

import static dev.walstream.sinks.TestEvents.endLsn;
import static dev.walstream.sinks.TestEvents.insert;
import static dev.walstream.sinks.TestEvents.inserts;
import static dev.walstream.sinks.TestEvents.transaction;
import static dev.walstream.sinks.TestEvents.truncate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Retries, dead letters, batches and partitions. */
@Timeout(30)
class SinkDispatcherDeliveryTest {

    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT = Duration.ofMillis(200);
    private static final RetryPolicy THREE_QUICK_ATTEMPTS = new RetryPolicy(3, Duration.ofMillis(1), Duration.ofMillis(5));

    private final Map<String, Lsn> delivered = new ConcurrentHashMap<>();
    private final AtomicReference<DeliveryException> failure = new AtomicReference<>();
    private final SinkDispatcher.Listener listener = new SinkDispatcher.Listener() {
        @Override
        public void delivered(String sink, Lsn endLsn) {
            delivered.merge(sink, endLsn, (a, b) -> a.compareTo(b) >= 0 ? a : b);
        }

        @Override
        public void failed(DeliveryException failed) {
            failure.set(failed);
        }
    };
    private final RecordingDeadLetterQueue deadLetters = new RecordingDeadLetterQueue();
    private SinkDispatcher dispatcher;

    @AfterEach
    void close() {
        if (dispatcher != null) {
            dispatcher.close();
        }
    }

    @Test
    void retriesARetryableFailureUntilItSucceeds() throws Exception {
        FlakySink sink = new FlakySink("flaky", 2, true);
        dispatcher = start(new SinkConfig(sink, 1, 0, THREE_QUICK_ATTEMPTS, Optional.of(deadLetters)));

        dispatcher.offer(inserts(1, 10), WAIT);

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.attempts.get()).isEqualTo(3);
        assertThat(sink.received).extracting(TransactionBatch::xid).containsExactly(1L);
        assertThat(deadLetters.batches).isEmpty();
        assertThat(delivered).containsEntry("flaky", endLsn(1));
    }

    @Test
    void deadLettersABatchOnceTheRetriesRunOutAndGoesOn() throws Exception {
        FlakySink sink = new FlakySink("down", Integer.MAX_VALUE, true);
        dispatcher = start(new SinkConfig(sink, 1, 0, THREE_QUICK_ATTEMPTS, Optional.of(deadLetters)));

        dispatcher.offer(inserts(1, 10), WAIT);
        dispatcher.offer(inserts(2, 11), WAIT);

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.attempts.get()).isEqualTo(6);
        assertThat(deadLetters.batches).extracting(TransactionBatch::xid).containsExactly(1L, 2L);
        assertThat(deadLetters.attempts).containsExactly(3, 3);
        // Dead-lettered counts as delivered: the position moves on.
        assertThat(delivered).containsEntry("down", endLsn(2));
        assertThat(failure.get()).isNull();
    }

    @Test
    void aFailureThatIsNotRetryableGoesStraightToTheDeadLetterQueue() throws Exception {
        FlakySink sink = new FlakySink("rejecting", 1, false);
        dispatcher = start(new SinkConfig(sink, 1, 0, THREE_QUICK_ATTEMPTS, Optional.of(deadLetters)));

        dispatcher.offer(inserts(1, 10), WAIT);
        dispatcher.offer(inserts(2, 11), WAIT);

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.attempts.get()).isEqualTo(2);
        assertThat(deadLetters.attempts).containsExactly(1);
        assertThat(sink.received).extracting(TransactionBatch::xid).containsExactly(2L);
    }

    @Test
    void withoutADeadLetterQueueRunningOutOfRetriesStopsTheStream() throws Exception {
        FlakySink sink = new FlakySink("down", Integer.MAX_VALUE, true);
        dispatcher = start(new SinkConfig(sink, 1, 0, THREE_QUICK_ATTEMPTS, Optional.empty()));

        dispatcher.offer(inserts(1, 10), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessageEndingWith(": unavailable");
        assertThat(sink.attempts.get()).isEqualTo(3);
        assertThat(delivered).isEmpty();
    }

    @Test
    void aFatalFailureStopsTheStreamEvenWithADeadLetterQueue() throws Exception {
        Sink damaged = new RecordingSink("file") {
            @Override
            public void deliver(TransactionBatch batch) throws SinkException {
                throw SinkException.fatal("file damaged", null);
            }
        };
        dispatcher = start(new SinkConfig(damaged, 1, 0, THREE_QUICK_ATTEMPTS, Optional.of(deadLetters)));

        dispatcher.offer(inserts(1, 10), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessageEndingWith(": file damaged");
        assertThat(deadLetters.batches).isEmpty();
        assertThat(delivered).isEmpty();
    }

    @Test
    void aDeadLetterQueueThatFailsStopsTheStream() throws Exception {
        FlakySink sink = new FlakySink("rejecting", Integer.MAX_VALUE, false);
        deadLetters.failing = true;
        dispatcher = start(new SinkConfig(sink, 1, 0, THREE_QUICK_ATTEMPTS, Optional.of(deadLetters)));

        dispatcher.offer(inserts(1, 10), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessageContaining("Cannot write to the dead letter queue: disk full");
        assertThat(delivered).isEmpty();
    }

    @Test
    void closeInterruptsThePauseBetweenRetries() throws Exception {
        FlakySink sink = new FlakySink("down", Integer.MAX_VALUE, true);
        RetryPolicy slow = new RetryPolicy(5, Duration.ofMinutes(1), Duration.ofMinutes(1));
        dispatcher = start(new SinkConfig(sink, 1, 0, slow, Optional.of(deadLetters)));
        dispatcher.offer(inserts(1, 10), WAIT);
        sink.awaitFirstAttempt();

        long started = System.nanoTime();
        dispatcher.close();

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        assertThat(deadLetters.batches).isEmpty();
        assertThat(failure.get()).isNull();
    }

    @Test
    void splitsALargeTransactionIntoBatchesInOrder() throws Exception {
        RecordingSink sink = new RecordingSink("batched");
        dispatcher = start(new SinkConfig(sink, 1, 2, RetryPolicy.NONE, Optional.empty()));

        dispatcher.offer(inserts(1, 1, 2, 3, 4, 5), WAIT);

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.received).extracting(batch -> batch.events().size()).containsExactly(2, 2, 1);
        assertThat(sink.ids()).containsExactly(1L, 2L, 3L, 4L, 5L);
        assertThat(delivered).containsEntry("batched", endLsn(1));
    }

    @Test
    void partitionsKeepTheChangesOfEachRowInOrder() throws Exception {
        RecordingSink sink = new RecordingSink("partitioned");
        dispatcher = start(new SinkConfig(sink, 4, 0, RetryPolicy.NONE, Optional.empty()));

        for (long xid = 1; xid <= 50; xid++) {
            dispatcher.offer(inserts(xid, xid % 5, 5 + xid % 7, 20 + xid % 3), WAIT);
        }

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.received.size()).isGreaterThan(50);
        for (long id : List.of(0L, 3L, 6L, 11L, 21L)) {
            List<Long> xids = sink.xidsOf(id);
            assertThat(xids).isNotEmpty().isSorted();
        }
        assertThat(delivered).containsEntry("partitioned", endLsn(50));
    }

    @Test
    void aPartitionAheadDoesNotMoveThePositionPastOneBehind() throws Exception {
        // Rows 1 and 2 land in different partitions; the one with row 1 is held.
        EventPartitioner partitioner = new EventPartitioner(2);
        long held = 1;
        long free = 2;
        while (partitioner.partitionOf(insert(1, 0, free)).equals(partitioner.partitionOf(insert(1, 0, held)))) {
            free++;
        }
        long freeId = free;
        GatedSink sink = new GatedSink("gated", batch -> batch.events().stream().anyMatch(e -> idOf(e) == held));
        dispatcher = start(new SinkConfig(sink, 2, 0, RetryPolicy.NONE, Optional.empty()));

        dispatcher.offer(inserts(1, held, freeId), WAIT);
        dispatcher.offer(inserts(2, freeId), WAIT);

        sink.awaitHeld();
        assertThat(dispatcher.awaitDelivered(SHORT)).isFalse();
        assertThat(sink.received).hasSize(2); // both parts of the free partition
        assertThat(delivered).doesNotContainKey("gated");

        sink.release();
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(delivered).containsEntry("gated", endLsn(2));
    }

    @Test
    void aTruncateWaitsForEveryPartitionAndNothingPassesIt() throws Exception {
        RecordingSink sink = new RecordingSink("barrier");
        dispatcher = start(new SinkConfig(sink, 4, 0, RetryPolicy.NONE, Optional.empty()));

        for (long xid = 1; xid <= 20; xid++) {
            dispatcher.offer(inserts(xid, xid, xid + 100, xid + 200), WAIT);
        }
        dispatcher.offer(transaction(21, List.of(insert(21, 0, 7), truncate(21, 1))), WAIT);
        for (long xid = 22; xid <= 40; xid++) {
            dispatcher.offer(inserts(xid, xid, xid + 100), WAIT);
        }

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        List<Long> order = sink.received.stream().map(TransactionBatch::xid).toList();
        int barrier = order.indexOf(21L);
        assertThat(order.subList(0, barrier)).allMatch(xid -> xid < 21);
        assertThat(order.subList(barrier + 1, order.size())).allMatch(xid -> xid > 21);
        // Delivered whole, in one call.
        assertThat(sink.received.get(barrier).events()).hasSize(2);
        assertThat(delivered).containsEntry("barrier", endLsn(40));
    }

    @Test
    void aBarrierThatFailsStopsEveryPartitionAndNothingPassesIt() throws Exception {
        FailingSink sink = new FailingSink("barrier", batch -> batch.events().stream()
                .anyMatch(event -> event.operation() == Operation.TRUNCATE));
        dispatcher = start(new SinkConfig(sink, 4, 0, RetryPolicy.NONE, Optional.empty()));

        for (long xid = 1; xid <= 10; xid++) {
            dispatcher.offer(inserts(xid, xid, xid + 100, xid + 200), WAIT);
        }
        dispatcher.offer(transaction(11, List.of(insert(11, 0, 7), truncate(11, 1))), WAIT);
        try {
            for (long xid = 12; xid <= 30; xid++) {
                dispatcher.offer(inserts(xid, xid, xid + 100), WAIT);
            }
        } catch (DeliveryException alreadyFailed) {
            // The barrier may fail before everything is offered.
        }

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessageEndingWith(": cannot truncate");
        assertThat(sink.received).extracting(TransactionBatch::xid).allMatch(xid -> xid < 11);
        assertThat(sink.ids()).contains(1L, 101L, 201L, 10L, 110L, 210L);
        assertThat(delivered.get("barrier")).isEqualTo(endLsn(10));
        assertThat(failure.get()).isNotNull();
    }

    private SinkDispatcher start(SinkConfig config) {
        return SinkDispatcher.start(List.of(config), 4, listener);
    }

    private static long idOf(ChangeEvent event) {
        return ((dev.walstream.core.event.ColumnValue.IntegerValue) event.key().get("id")).value();
    }

    /** Keeps what it receives; thread-safe. */
    private static class RecordingSink implements Sink {

        final List<TransactionBatch> received = new CopyOnWriteArrayList<>();
        private final String name;

        RecordingSink(String name) {
            this.name = name;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            received.add(batch);
        }

        List<Long> ids() {
            return received.stream().flatMap(batch -> batch.events().stream()).map(SinkDispatcherDeliveryTest::idOf)
                    .toList();
        }

        List<Long> xidsOf(long id) {
            List<Long> xids = new ArrayList<>();
            for (TransactionBatch batch : received) {
                if (batch.events().stream().anyMatch(event -> idOf(event) == id)) {
                    xids.add(batch.xid());
                }
            }
            return xids;
        }
    }

    /** Fails the first {@code failures} attempts, retryable or not, then records. */
    private static final class FlakySink extends RecordingSink {

        final AtomicInteger attempts = new AtomicInteger();
        private final CountDownLatch firstAttempt = new CountDownLatch(1);
        private final int failures;
        private final boolean retryable;

        FlakySink(String name, int failures, boolean retryable) {
            super(name);
            this.failures = failures;
            this.retryable = retryable;
        }

        void awaitFirstAttempt() throws InterruptedException {
            assertThat(firstAttempt.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            firstAttempt.countDown();
            if (attempts.incrementAndGet() <= failures) {
                throw retryable ? SinkException.retryable("unavailable", null) : new SinkException("unavailable");
            }
            super.deliver(batch);
        }
    }

    /** Fails every batch that matches, without retry; records the others. */
    private static final class FailingSink extends RecordingSink {

        private final Predicate<TransactionBatch> failing;

        FailingSink(String name, Predicate<TransactionBatch> failing) {
            super(name);
            this.failing = failing;
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            if (failing.test(batch)) {
                throw new SinkException("cannot truncate");
            }
            super.deliver(batch);
        }
    }

    /** Holds the batches that match until released. */
    private static final class GatedSink extends RecordingSink {

        private final Predicate<TransactionBatch> held;
        private final CountDownLatch gate = new CountDownLatch(1);
        private final CountDownLatch holding = new CountDownLatch(1);

        GatedSink(String name, Predicate<TransactionBatch> held) {
            super(name);
            this.held = held;
        }

        void awaitHeld() throws InterruptedException {
            assertThat(holding.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        }

        void release() {
            gate.countDown();
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            if (held.test(batch)) {
                holding.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SinkException("Interrupted", e);
                }
                return;
            }
            super.deliver(batch);
        }
    }

    private static final class RecordingDeadLetterQueue implements DeadLetterQueue {

        final List<TransactionBatch> batches = new CopyOnWriteArrayList<>();
        final List<Integer> attempts = new CopyOnWriteArrayList<>();
        volatile boolean failing;

        @Override
        public void write(String sink, TransactionBatch batch, Throwable cause, int attempts) throws IOException {
            if (failing) {
                throw new IOException("disk full");
            }
            batches.add(batch);
            this.attempts.add(attempts);
        }

        @Override
        public void close() {}
    }
}
