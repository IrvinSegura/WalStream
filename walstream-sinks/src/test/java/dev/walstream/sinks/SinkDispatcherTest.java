package dev.walstream.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class SinkDispatcherTest {

    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Instant TIME = Instant.parse("2026-11-24T19:03:15Z");

    private final Map<String, Lsn> delivered = new ConcurrentHashMap<>();
    private final AtomicReference<DeliveryException> failure = new AtomicReference<>();
    private final SinkDispatcher.Listener listener = new SinkDispatcher.Listener() {
        @Override
        public void delivered(String sink, Lsn endLsn) {
            delivered.put(sink, endLsn);
        }

        @Override
        public void failed(DeliveryException failed) {
            failure.set(failed);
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
    void deliversEveryTransactionToEverySinkInCommitOrder() throws Exception {
        TestSink first = new TestSink("first");
        TestSink second = new TestSink("second");
        dispatcher = start(4, first, second);

        for (int i = 1; i <= 10; i++) {
            assertThat(dispatcher.offer(transaction(i), WAIT)).isTrue();
        }

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        List<Long> xids = List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        assertThat(first.received).extracting(TransactionBatch::xid).isEqualTo(xids);
        assertThat(second.received).extracting(TransactionBatch::xid).isEqualTo(xids);
        assertThat(delivered).containsEntry("first", endLsn(10)).containsEntry("second", endLsn(10));
    }

    @Test
    void reportsAnEmptyTransactionWithoutCallingTheSink() throws Exception {
        TestSink sink = new TestSink("sink");
        dispatcher = start(4, sink);
        TransactionBatch empty = new TransactionBatch(7, commitLsn(7), endLsn(7), TIME, List.of());

        assertThat(dispatcher.offer(empty, WAIT)).isTrue();

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(sink.received).isEmpty();
        assertThat(delivered).containsEntry("sink", endLsn(7));
    }

    @Test
    void aFullQueueMakesTheOfferWaitThenResumeWithTheSameTransaction() throws Exception {
        TestSink fast = new TestSink("fast");
        TestSink slow = new TestSink("slow");
        slow.hold();
        dispatcher = start(1, fast, slow);
        // The slow sink takes the first and blocks; its queue holds the second.
        assertThat(dispatcher.offer(transaction(1), WAIT)).isTrue();
        slow.awaitDelivering();
        assertThat(dispatcher.offer(transaction(2), WAIT)).isTrue();

        TransactionBatch third = transaction(3);
        assertThat(dispatcher.offer(third, SHORT)).isFalse();
        assertThatIllegalStateException().isThrownBy(() -> dispatcher.offer(transaction(4), SHORT))
                .withMessageContaining("Transaction 3 is not queued for every sink yet");
        assertThat(dispatcher.awaitDelivered(SHORT)).isFalse();
        assertThat(delivered).doesNotContainKey("slow");

        slow.release();
        assertThat(dispatcher.offer(third, WAIT)).isTrue();
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        // The fast sink got the third transaction once, though it was offered twice.
        assertThat(fast.received).extracting(TransactionBatch::xid).containsExactly(1L, 2L, 3L);
        assertThat(slow.received).extracting(TransactionBatch::xid).containsExactly(1L, 2L, 3L);
    }

    @Test
    void aFailingSinkStopsAndIsReportedOnce() throws Exception {
        TestSink healthy = new TestSink("healthy");
        TestSink broken = new TestSink("broken");
        broken.failOn(2);
        dispatcher = start(4, healthy, broken);

        dispatcher.offer(transaction(1), WAIT);
        dispatcher.offer(transaction(2), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessage("Sink broken failed to deliver transaction 2 committed at " + commitLsn(2) + ": down")
                .hasCauseInstanceOf(SinkException.class)
                .isSameAs(failure.get());
        assertThat(delivered).containsEntry("broken", endLsn(1));
        assertThatThrownBy(() -> dispatcher.offer(transaction(3), WAIT)).isSameAs(failure.get());
    }

    @Test
    void anUnexpectedExceptionIsAFailureToo() throws Exception {
        Sink throwing = new TestSink("throwing") {
            @Override
            public void deliver(TransactionBatch transaction) {
                throw new IllegalArgumentException("bad value");
            }
        };
        dispatcher = start(4, throwing);

        dispatcher.offer(transaction(1), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(delivered).isEmpty();
    }

    @Test
    void aSinkThatLeavesItsThreadInterruptedIsAFailure() throws Exception {
        Sink interrupting = new TestSink("interrupting") {
            @Override
            public void deliver(TransactionBatch transaction) {
                Thread.currentThread().interrupt(); // say, after cancelling some work of its own
            }
        };
        dispatcher = start(4, interrupting);

        dispatcher.offer(transaction(1), WAIT);

        // The worker fails when it next waits for work, just after delivering; until then the
        // dispatcher looks idle. Offering more raced that failure, so look again until it shows.
        DeliveryException thrown = null;
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (thrown == null && System.nanoTime() < deadline) {
            try {
                dispatcher.awaitDelivered(WAIT);
                Thread.sleep(10);
            } catch (DeliveryException e) {
                thrown = e;
            }
        }
        assertThat(thrown).isNotNull()
                .hasMessageStartingWith("Sink interrupting stopped")
                .hasCauseInstanceOf(InterruptedException.class)
                .isSameAs(failure.get());
        assertThat(delivered).containsEntry("interrupting", endLsn(1));
    }

    @Test
    void anUndeclaredCheckedExceptionIsAFailureToo() throws Exception {
        Sink sneaky = new TestSink("sneaky") {
            @Override
            public void deliver(TransactionBatch transaction) {
                throwUnchecked(new java.io.IOException("disk gone"));
            }
        };
        dispatcher = start(4, sneaky);

        dispatcher.offer(transaction(1), WAIT);

        assertThatThrownBy(() -> dispatcher.awaitDelivered(WAIT))
                .isInstanceOf(DeliveryException.class)
                .hasMessageEndingWith(": disk gone");
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwUnchecked(Throwable e) throws E {
        throw (E) e;
    }

    @Test
    void closeInterruptsADeliveryAndDropsTheQueue() throws Exception {
        TestSink stuck = new TestSink("stuck");
        stuck.hold();
        dispatcher = start(4, stuck);
        dispatcher.offer(transaction(1), WAIT);
        dispatcher.offer(transaction(2), WAIT);
        stuck.awaitDelivering();

        dispatcher.close();

        assertThat(stuck.received).isEmpty();
        assertThat(delivered).isEmpty();
        assertThat(failure.get()).isNull();
        assertThatIllegalStateException().isThrownBy(() -> dispatcher.offer(transaction(3), WAIT));
    }

    @Test
    void rejectsRepeatedNamesAndNoSinks() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> start(1, new TestSink("a"), new TestSink("a")))
                .withMessageContaining("unique");
        assertThatIllegalArgumentException().isThrownBy(() -> SinkDispatcher.start(List.of(), 1, listener));
        assertThatIllegalArgumentException().isThrownBy(() -> start(0, new TestSink("a")));
    }

    private SinkDispatcher start(int queueCapacity, Sink... sinks) {
        return SinkDispatcher.start(Stream.of(sinks).map(SinkConfig::of).toList(), queueCapacity, listener);
    }

    private static Lsn commitLsn(long xid) {
        return new Lsn(xid * 0x100);
    }

    private static Lsn endLsn(long xid) {
        return new Lsn(xid * 0x100 + 0x30);
    }

    private static TransactionBatch transaction(long xid) {
        LinkedHashMap<String, ColumnValue> row = new LinkedHashMap<>();
        row.put("id", new IntegerValue(xid));
        SourceInfo source = new SourceInfo("db", new TableId("public", "items"), commitLsn(xid), xid, TIME, false);
        ChangeEvent insert = new ChangeEvent(new EventId(commitLsn(xid), 0), Operation.INSERT, source, row,
                Optional.empty(), Optional.of(Row.of(row)), 1);
        return new TransactionBatch(xid, commitLsn(xid), endLsn(xid), TIME, List.of(insert));
    }

    /** Records what it receives; can be held mid-delivery or made to fail. */
    private static class TestSink implements Sink {

        final List<TransactionBatch> received = new CopyOnWriteArrayList<>();
        private final String name;
        private volatile CountDownLatch gate = new CountDownLatch(0);
        private final CountDownLatch delivering = new CountDownLatch(1);
        private volatile long failOn = -1;

        TestSink(String name) {
            this.name = name;
        }

        void hold() {
            gate = new CountDownLatch(1);
        }

        void release() {
            gate.countDown();
        }

        void failOn(long xid) {
            failOn = xid;
        }

        void awaitDelivering() throws InterruptedException {
            assertThat(delivering.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void deliver(TransactionBatch transaction) throws SinkException {
            delivering.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SinkException("Interrupted", e);
            }
            if (transaction.xid() == failOn) {
                throw new SinkException("down");
            }
            received.add(transaction);
        }
    }
}
