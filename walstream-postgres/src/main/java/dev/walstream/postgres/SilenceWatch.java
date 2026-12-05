package dev.walstream.postgres;

import java.util.function.LongSupplier;

/**
 * Tells when a stream has heard nothing for too long. The caller decides what counts as hearing:
 * {@link ReplicationSource} calls {@link #heard()} after the handler returns, so time a sink spends
 * holding the reader up never counts as the server being silent.
 *
 * <p>Not thread-safe: used by the streaming thread only.
 */
final class SilenceWatch {

    private final long limitNanos;
    private final LongSupplier clock;
    private long lastHeardNanos;

    /**
     * @param limitNanos how long silence may last; 0 for no limit
     * @param clock a monotonic clock in nanoseconds, such as {@link System#nanoTime()}
     */
    SilenceWatch(long limitNanos, LongSupplier clock) {
        if (limitNanos < 0) {
            throw new IllegalArgumentException("The silence limit must not be negative, got " + limitNanos);
        }
        this.limitNanos = limitNanos;
        this.clock = clock;
        this.lastHeardNanos = clock.getAsLong();
    }

    /** Something arrived, or the stream was busy elsewhere: the silence starts over. */
    void heard() {
        lastHeardNanos = clock.getAsLong();
    }

    /** True once nothing was heard for the limit; never without one. */
    boolean expired() {
        return limitNanos > 0 && clock.getAsLong() - lastHeardNanos >= limitNanos;
    }
}
