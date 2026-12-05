package dev.walstream.sinks;

import static dev.walstream.sinks.TestEvents.endLsn;
import static dev.walstream.sinks.TestEvents.inserts;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Pausing, queue depths, and what the listener hears about batches, retries and dead letters. */
@Timeout(30)
class SinkDispatcherControlTest {

    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT = Duration.ofMillis(200);

    private final Map<String, Lsn> delivered = new ConcurrentHashMap<>();
    private final List<String> heard = new CopyOnWriteArrayList<>();
    private final SinkDispatcher.Listener listener = new SinkDispatcher.Listener() {
        @Override
        public void delivered(String sink, Lsn endLsn) {
            delivered.merge(sink, endLsn, (a, b) -> a.compareTo(b) >= 0 ? a : b);
        }

        @Override
        public void failed(DeliveryException failure) {
            heard.add("failed " + failure.getMessage());
        }

        @Override
        public void batchDelivered(String sink, int events, Duration duration) {
            heard.add("delivered " + sink + " " + events);
        }

        @Override
        public void retrying(String sink) {
            heard.add("retrying " + sink);
        }

        @Override
        public void deadLettered(String sink, int events) {
            heard.add("dead-lettered " + sink + " " + events);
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
    void aPausedSinkDeliversNothingUntilResumedWhileTheOthersGoOn() throws Exception {
        CountingSink paused = new CountingSink("paused", 0);
        CountingSink other = new CountingSink("other", 0);
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(paused), SinkConfig.of(other)), 4, listener);

        assertThat(dispatcher.pause("paused")).isTrue();
        assertThat(dispatcher.isPaused("paused")).isTrue();
        assertThat(dispatcher.offer(inserts(1, 10), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2, 11), WAIT)).isTrue();

        assertThat(dispatcher.awaitDelivered(SHORT)).isFalse();
        assertThat(other.calls.get()).isEqualTo(2);
        assertThat(paused.calls.get()).isZero();
        assertThat(delivered).containsOnlyKeys("other");
        assertThat(dispatcher.queueDepths().get("paused").getFirst()).isBetween(1, 2);

        assertThat(dispatcher.resume("paused")).isTrue();
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(paused.calls.get()).isEqualTo(2);
        assertThat(delivered).containsEntry("paused", endLsn(2));
        assertThat(dispatcher.isPaused("paused")).isFalse();
    }

    @Test
    void pausingAPartitionedSinkHoldsEveryPartitionUntilResumed() throws Exception {
        CountingSink paused = new CountingSink("partitioned", 0);
        dispatcher = SinkDispatcher.start(List.of(
                new SinkConfig(paused, 3, 0, RetryPolicy.NONE, Optional.empty()),
                SinkConfig.of(new CountingSink("other", 0))), 4, listener);

        assertThat(dispatcher.pause("partitioned")).isTrue();
        // Twelve rows, so every one of the three partitions gets some of each transaction.
        assertThat(dispatcher.offer(inserts(1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12), WAIT)).isTrue();
        assertThat(dispatcher.offer(inserts(2, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24), WAIT)).isTrue();

        assertThat(dispatcher.awaitDelivered(SHORT)).isFalse();
        assertThat(paused.calls.get()).isZero();
        assertThat(delivered).containsOnlyKeys("other");
        assertThat(dispatcher.queueDepths().get("partitioned")).hasSize(3).allSatisfy(depth -> assertThat(depth)
                .isPositive());

        assertThat(dispatcher.resume("partitioned")).isTrue();
        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        assertThat(delivered).containsEntry("partitioned", endLsn(2));
        assertThat(dispatcher.queueDepths().get("partitioned")).containsOnly(0);
    }

    @Test
    void pausingAnUnknownSinkFindsNothing() {
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(new CountingSink("sink", 0))), 4, listener);

        assertThat(dispatcher.pause("missing")).isFalse();
        assertThat(dispatcher.resume("missing")).isFalse();
        assertThat(dispatcher.isPaused("missing")).isFalse();
    }

    @Test
    void closeEndsAPausedSinkThatWaits() throws Exception {
        dispatcher = SinkDispatcher.start(List.of(SinkConfig.of(new CountingSink("sink", 0))), 4, listener);
        dispatcher.pause("sink");
        assertThat(dispatcher.offer(inserts(1, 10), WAIT)).isTrue();

        dispatcher.close();
        dispatcher = null;

        assertThat(heard).noneMatch(line -> line.startsWith("failed"));
    }

    @Test
    void queueDepthsListEveryPartitionOfEverySink() {
        dispatcher = SinkDispatcher.start(List.of(
                new SinkConfig(new CountingSink("partitioned", 0), 3, 0, RetryPolicy.NONE, Optional.empty()),
                SinkConfig.of(new CountingSink("single", 0))), 4, listener);

        assertThat(dispatcher.queueDepths()).containsExactly(
                Map.entry("partitioned", List.of(0, 0, 0)), Map.entry("single", List.of(0)));
    }

    @Test
    void theListenerHearsEveryBatchRetryAndDeadLetter() throws Exception {
        CountingSink flaky = new CountingSink("flaky", 1);
        CountingSink broken = new CountingSink("broken", Integer.MAX_VALUE);
        RetryPolicy twoQuickAttempts = new RetryPolicy(2, Duration.ofMillis(1), Duration.ofMillis(1));
        dispatcher = SinkDispatcher.start(List.of(
                new SinkConfig(flaky, 1, 2, twoQuickAttempts, Optional.empty()),
                new SinkConfig(broken, 1, 0, twoQuickAttempts, Optional.of(new DiscardingDeadLetterQueue()))),
                4, listener);

        assertThat(dispatcher.offer(inserts(1, 10, 11, 12), WAIT)).isTrue();

        assertThat(dispatcher.awaitDelivered(WAIT)).isTrue();
        // The flaky sink takes the three events in batches of two: one retry, then two batches.
        assertThat(heard).filteredOn(line -> line.endsWith("flaky") || line.contains("flaky "))
                .containsExactly("retrying flaky", "delivered flaky 2", "delivered flaky 1");
        assertThat(heard).filteredOn(line -> line.contains("broken"))
                .containsExactly("retrying broken", "dead-lettered broken 3");
    }

    /** Fails its first {@code failures} calls with a retryable error, then accepts every batch. */
    private static final class CountingSink implements Sink {

        private final String name;
        private final int failures;
        final AtomicInteger calls = new AtomicInteger();

        CountingSink(String name, int failures) {
            this.name = name;
            this.failures = failures;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void deliver(TransactionBatch batch) throws SinkException {
            if (calls.getAndIncrement() < failures) {
                throw SinkException.retryable("down", null);
            }
        }
    }

    private static final class DiscardingDeadLetterQueue implements DeadLetterQueue {

        @Override
        public void write(String sink, TransactionBatch batch, Throwable cause, int attempts) {}

        @Override
        public void close() throws IOException {}
    }
}
