package dev.walstream.benchmarks.load;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Wraps the sink under test and measures, for every event it delivers, the time since the row was
 * written: the {@code sent_nanos} column holds {@link System#nanoTime()} as the writer took it
 * right before its commit, in this same JVM, so the two clocks are one. An event whose
 * {@code sent_nanos} is negative is counted but not timed. Also counts deliveries.
 *
 * <p>Wrapping a {@link GroupCommitSink}, it is one too, so the dispatcher still hands the sink
 * under test its groups: see {@link #wrap}.
 *
 * <p>Thread-safe; holds at most {@code capacity} measurements.
 */
sealed class LatencySink implements Sink permits LatencySink.Grouping {

    private final Sink delegate;
    private final long[] latencies;
    private final AtomicInteger recorded = new AtomicInteger();
    private final AtomicInteger timed = new AtomicInteger();
    private final AtomicLong delivered = new AtomicLong();
    private volatile long lastDeliveryNanos;
    // When the last batch with an untimed event was delivered.
    private volatile long lastUntimedDeliveryNanos;

    private LatencySink(Sink delegate, int capacity) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.latencies = new long[capacity];
    }

    /** Measures {@code delegate}, delivering groups when it does. */
    static LatencySink wrap(Sink delegate, int capacity) {
        return delegate instanceof GroupCommitSink grouping ? new Grouping(grouping, capacity)
                : new LatencySink(delegate, capacity);
    }

    @Override
    public String name() {
        return delegate.name();
    }

    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        delegate.deliver(batch);
        record(List.of(batch), System.nanoTime());
    }

    /** Records the latency of every event of {@code batches}, delivered at {@code now}. */
    final void record(List<TransactionBatch> batches, long now) {
        int events = 0;
        int toTime = 0;
        for (TransactionBatch batch : batches) {
            for (ChangeEvent event : batch.events()) {
                events++;
                if (sentNanos(event) >= 0) {
                    toTime++;
                }
            }
        }
        int index = recorded.getAndAdd(toTime);
        for (TransactionBatch batch : batches) {
            for (ChangeEvent event : batch.events()) {
                long sent = sentNanos(event);
                if (sent < 0) {
                    continue;
                }
                if (index < latencies.length) {
                    latencies[index] = now - sent;
                }
                index++;
            }
        }
        // The time before the counts: whoever sees them also sees this batch's time and latencies.
        if (toTime < events) {
            lastUntimedDeliveryNanos = now;
        }
        lastDeliveryNanos = now;
        timed.addAndGet(toTime);
        delivered.addAndGet(events);
    }

    @Override
    public void close() throws SinkException {
        delegate.close();
    }

    /** Events delivered so far. */
    long delivered() {
        return delivered.get();
    }

    /**
     * When the last batch holding an event with a negative {@code sent_nanos} was delivered, on the
     * {@link System#nanoTime()} clock.
     */
    long lastUntimedDeliveryNanos() {
        return lastUntimedDeliveryNanos;
    }

    /** When the last batch was delivered, on the {@link System#nanoTime()} clock. */
    long lastDeliveryNanos() {
        return lastDeliveryNanos;
    }

    /** The latency percentiles of everything delivered so far, in milliseconds. */
    Percentiles percentiles() {
        // What `timed` counts was written before it was counted; what `recorded` counts may not be.
        long[] sorted = Arrays.copyOf(latencies, Math.min(timed.get(), latencies.length));
        Arrays.sort(sorted);
        return new Percentiles(sorted.length, millis(sorted, 0.50), millis(sorted, 0.99), millis(sorted, 0.999),
                sorted.length == 0 ? 0 : sorted[sorted.length - 1] / 1e6);
    }

    private static double millis(long[] sorted, double quantile) {
        if (sorted.length == 0) {
            return 0;
        }
        int rank = (int) Math.ceil(quantile * sorted.length) - 1;
        return sorted[Math.max(rank, 0)] / 1e6;
    }

    private static long sentNanos(ChangeEvent event) {
        ColumnValue value = event.after().map(Row::values).map(values -> values.get("sent_nanos"))
                .orElseThrow(() -> new IllegalStateException("Event " + event.id() + " has no sent_nanos"));
        if (!(value instanceof ColumnValue.IntegerValue(long nanos))) {
            throw new IllegalStateException("Event " + event.id() + " has a sent_nanos that is not an integer");
        }
        return nanos;
    }

    /** Latency percentiles, in milliseconds, over {@code count} events. */
    record Percentiles(int count, double p50, double p99, double p999, double max) {}

    /** Measures a sink that delivers groups, and delivers them to it. */
    static final class Grouping extends LatencySink implements GroupCommitSink {

        private final GroupCommitSink grouping;

        private Grouping(GroupCommitSink delegate, int capacity) {
            super(delegate, capacity);
            this.grouping = delegate;
        }

        @Override
        public void deliverGroup(List<TransactionBatch> batches) throws SinkException {
            grouping.deliverGroup(batches);
            record(batches, System.nanoTime());
        }
    }
}
