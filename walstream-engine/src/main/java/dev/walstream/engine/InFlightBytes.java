package dev.walstream.engine;

import java.time.Duration;

/**
 * The {@code pgoutput} bytes of the transactions handed to the sinks that not every sink has
 * delivered yet, held under a budget: the reader waits for room before it hands over the next.
 * One transaction is always let through when none is in flight, however large, so a budget never
 * stops the stream for good; the transaction limit is what bounds a single one.
 *
 * <p>Thread-safe: the streaming thread acquires, the sink threads release.
 */
final class InFlightBytes {

    private final long budget;
    // Guarded by this.
    private long used;

    /** @param budget the most bytes in flight; 0 for no budget */
    InFlightBytes(long budget) {
        if (budget < 0) {
            throw new IllegalArgumentException("budget must not be negative, got " + budget);
        }
        this.budget = budget;
    }

    /**
     * Takes {@code bytes} of the budget, waiting up to {@code timeout} for room.
     *
     * @return whether it took them; if not, nothing was taken
     */
    synchronized boolean acquire(long bytes, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (budget > 0 && used > 0 && used + bytes > budget) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return false;
            }
            // Never 0, which would wait without end.
            wait(Math.max(1, left / 1_000_000));
        }
        used += bytes;
        return true;
    }

    /** Gives back {@code bytes} that the sinks delivered. */
    synchronized void release(long bytes) {
        used = Math.max(0, used - bytes);
        notifyAll();
    }

    /** The bytes in flight now. */
    synchronized long used() {
        return used;
    }
}
