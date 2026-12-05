package dev.walstream.sinks;

import static dev.walstream.sinks.TestEvents.endLsn;
import static dev.walstream.sinks.TestEvents.inserts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.SinkException;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A sink that delivers groups gets what waits in its queue in one call, and one at a time if that fails. */
@Timeout(30)
class SinkDispatcherGroupCommitTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    private final Map<String, Lsn> delivered = new ConcurrentHashMap<>();
    private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    private final List<Long> deadLettered = new CopyOnWriteArrayList<>();
    private final AtomicInteger retries = new AtomicInteger();
    private final SinkDispatcher.Listener listener = new SinkDispatcher.Listener() {
        @Override
        public void delivered(String sink, Lsn endLsn) {
            delivered.merge(sink, endLsn, (a, b) -> a.compareTo(b) >= 0 ? a : b);
        }

        @Override
        public void failed(DeliveryException failure) {}

        @Override
        public void batchDelivered(String sink, int events, Duration duration) {
            batchSizes.add(events);
        }

        @Override
        public void retrying(String sink) {
            retries.incrementAndGet();
        }
    };
    private SinkDispatcher dispatcher;

    @AfterEach
    void close() {
        if (dispatcher != null) {
            dispatcher.close();
        }
    }

    @Test
    void whatWaitsInTheQueueIsDeliveredInOneCall() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(sink)), 8, listener);

        queueWhilePaused(5);

        assertThat(sink.groups).containsExactly(List.of(1L, 2L, 3L, 4L, 5L));
        assertThat(sink.singles).isEmpty();
        assertThat(batchSizes).containsExactly(5);
        assertThat(delivered).containsEntry("grouping", endLsn(5));
    }

    @Test
    void aFailedGroupIsDeliveredOneTransactionAtATimeAndOnlyTheBadOneIsDeadLettered() throws Exception {
        // The group always fails; on its own, transaction 3 fails too, and has no retries left.
        GroupingSink sink = new GroupingSink(group -> true);
        sink.badXid = 3;
        dispatcher = SinkDispatcher.start(List.of(new SinkConfig(sink, 1, 0, RetryPolicy.NONE,
                Optional.of(new RecordingDeadLetterQueue()))), 8, listener);

        queueWhilePaused(4);

        assertThat(sink.groups).isEmpty();
        assertThat(sink.singles).containsExactly(1L, 2L, 4L);
        assertThat(deadLettered).containsExactly(3L);
        assertThat(delivered).containsEntry("grouping", endLsn(4));
        // The failed group shows up as a retry.
        assertThat(retries.get()).isEqualTo(1);
    }

    @Test
    void aGroupStopsAtTheEventCap() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(sink)), 8, listener);
        int large = SinkConfig.DEFAULT_MAX_GROUP_EVENTS * 3 / 5;

        dispatcher.pause("grouping");
        assertThat(dispatcher.offer(inserts(1, 1), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2, LongStream.rangeClosed(1, large).toArray()), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(3, LongStream.rangeClosed(1, large).toArray()), WAIT)).isTrue();
        dispatcher.resume("grouping");
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();

        // The first and the second fit; the third would go past the cap, so it comes alone.
        assertThat(sink.groups).containsExactly(List.of(1L, 2L));
        assertThat(sink.singles).containsExactly(3L);
        assertThat(delivered).containsEntry("grouping", endLsn(3));
    }

    @Test
    void aLargeFirstTransactionCountsTowardsTheCap() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(sink)), 8, listener);
        int large = SinkConfig.DEFAULT_MAX_GROUP_EVENTS * 3 / 5;

        dispatcher.pause("grouping");
        assertThat(dispatcher.offer(inserts(1, LongStream.rangeClosed(1, large).toArray()), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2, LongStream.rangeClosed(1, large).toArray()), WAIT)).isTrue();
        dispatcher.resume("grouping");
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();

        // Together they would go past the cap: each comes alone.
        assertThat(sink.groups).isEmpty();
        assertThat(sink.singles).containsExactly(1L, 2L);
    }

    @Test
    void emptyTransactionsInAGroupAreReportedWithoutBeingDelivered() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(sink)), 8, listener);

        dispatcher.pause("grouping");
        assertThat(dispatcher.offer(inserts(1, 1), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(3, 3), WAIT)).isTrue();
        dispatcher.resume("grouping");
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();

        assertThat(sink.groups).containsExactly(List.of(1L, 3L));
        assertThat(delivered).containsEntry("grouping", endLsn(3));
    }

    @Test
    void aGroupNeverCrossesABarrier() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(new SinkConfig(sink, 2, 0, RetryPolicy.NONE, Optional.empty())),
                8, listener);

        // Row 1 always lands in the same partition; a TRUNCATE has no key, so it is a barrier
        // every partition waits at.
        dispatcher.pause("grouping");
        assertThat(dispatcher.offer(inserts(1, 1), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2, 1), WAIT)).isTrue();
        assertThat(dispatcher.offer(TestEvents.transaction(3, List.of(TestEvents.truncate(3, 0))), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(4, 1), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(5, 1), WAIT)).isTrue();
        dispatcher.resume("grouping");
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();

        assertThat(sink.groups).containsExactly(List.of(1L, 2L), List.of(4L, 5L));
        assertThat(sink.singles).containsExactly(3L);
        assertThat(delivered).containsEntry("grouping", endLsn(5));
    }

    @Test
    void aFatalFailureOfTheGroupStopsTheSink() throws Exception {
        GroupingSink sink = new GroupingSink(group -> true);
        sink.fatal = true;
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(sink)), 8, listener);

        dispatcher.pause("grouping");
        for (long xid = 1; xid <= 3; xid++) {
            assertThat(dispatcher.offer(inserts(xid, xid), WAIT)).isTrue();
        }
        dispatcher.resume("grouping");

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT)).isInstanceOf(DeliveryException.class)
                .hasRootCauseMessage("disk gone");
        assertThat(sink.singles).isEmpty();
    }

    @Test
    void aSinkWithAMaximumBatchSizeIsNeverGrouped() throws Exception {
        GroupingSink sink = new GroupingSink(group -> false);
        dispatcher = SinkDispatcher.start(List.of(new SinkConfig(sink, 1, 10, RetryPolicy.NONE, Optional.empty())),
                8, listener);

        queueWhilePaused(3);

        assertThat(sink.groups).isEmpty();
        assertThat(sink.singles).containsExactly(1L, 2L, 3L);
    }

    // Queues `count` single-row transactions while the sink is paused, then lets it deliver them.
    @Test
    void closingInTheMiddleOfAGroupReportsNoneOfItDelivered() throws Exception {
        CountDownLatch inGroup = new CountDownLatch(1);
        GroupCommitSink stuck = new GroupCommitSink() {
            @Override
            public String name() {
                return "grouping";
            }

            @Override
            public void deliver(TransactionBatch batch) {}

            @Override
            public void deliverGroup(List<TransactionBatch> batches) throws SinkException {
                inGroup.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw SinkException.retryable("interrupted", e);
                }
            }
        };
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(stuck)), 8, listener);
        dispatcher.pause("grouping");
        for (long xid = 1; xid <= 3; xid++) {
            assertThat(dispatcher.offer(inserts(xid, xid), WAIT)).isTrue();
        }
        dispatcher.resume("grouping");
        assertThat(inGroup.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();

        long start = System.nanoTime();
        dispatcher.close();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(WAIT);
        assertThat(delivered).doesNotContainKey("grouping");
    }

    private void queueWhilePaused(int count) throws Exception {
        dispatcher.pause("grouping");
        for (long xid = 1; xid <= count; xid++) {
            assertThat(dispatcher.offer(inserts(xid, xid), WAIT)).isTrue();
        }
        dispatcher.resume("grouping");
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
    }

    /** Records each call by transaction id; fails a group when {@code failGroup} says so. */
    private static final class GroupingSink implements GroupCommitSink {

        final List<List<Long>> groups = new CopyOnWriteArrayList<>();
        final List<Long> singles = new CopyOnWriteArrayList<>();
        private final Predicate<List<TransactionBatch>> failGroup;
        volatile long badXid = -1;
        volatile boolean fatal;

        GroupingSink(Predicate<List<TransactionBatch>> failGroup) {
            this.failGroup = failGroup;
        }

        @Override
        public String name() {
            return "grouping";
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            if (batch.xid() == badXid) {
                throw SinkException.retryable("bad transaction", null);
            }
            singles.add(batch.xid());
        }

        @Override
        public void deliverGroup(List<TransactionBatch> batches) throws SinkException {
            if (failGroup.test(batches)) {
                throw fatal ? SinkException.fatal("disk gone", null) : SinkException.retryable("group failed", null);
            }
            groups.add(batches.stream().map(TransactionBatch::xid).toList());
        }
    }

    private final class RecordingDeadLetterQueue implements DeadLetterQueue {

        @Override
        public void write(String sink, TransactionBatch batch, Throwable cause, int attempts) {
            deadLettered.add(batch.xid());
        }

        @Override
        public void close() throws IOException {}
    }
}
