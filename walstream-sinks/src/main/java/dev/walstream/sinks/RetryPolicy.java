package dev.walstream.sinks;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * How often, and how far apart, a sink retries a batch that failed with a retryable error.
 *
 * <p>The pause doubles after each attempt, from {@code initialDelay} up to {@code maxDelay}, and
 * is then drawn at random between half of it and all of it ("equal jitter"), so that sinks that
 * failed together, after an outage of their endpoint, do not all retry at the same moment.
 *
 * @param maxAttempts how many times a batch is delivered at most, the first time included; 1 never
 *     retries
 * @param initialDelay the pause after the first failed attempt
 * @param maxDelay the longest pause between two attempts
 */
public record RetryPolicy(int maxAttempts, Duration initialDelay, Duration maxDelay) {

    /** One attempt, no retries. */
    public static final RetryPolicy NONE = new RetryPolicy(1, Duration.ZERO, Duration.ZERO);

    public RetryPolicy {
        Objects.requireNonNull(initialDelay, "initialDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("A batch needs at least 1 attempt, got " + maxAttempts);
        }
        if (initialDelay.isNegative() || maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("Retry delays need 0 <= initialDelay <= maxDelay, got "
                    + initialDelay + " and " + maxDelay);
        }
    }

    /**
     * The pause after {@code failedAttempts} attempts failed, with jitter.
     *
     * @param failedAttempts from 1
     */
    public Duration delayAfter(int failedAttempts) {
        return delayAfter(failedAttempts, ThreadLocalRandom.current().nextDouble());
    }

    /** {@link #delayAfter(int)} with the random draw given, in [0, 1). */
    Duration delayAfter(int failedAttempts, double random) {
        if (failedAttempts < 1) {
            throw new IllegalArgumentException("Failed attempts count from 1, got " + failedAttempts);
        }
        long initial = initialDelay.toNanos();
        long max = maxDelay.toNanos();
        // Doubling stops at the cap, so a long outage cannot overflow the shift.
        long base = initial;
        for (int i = 1; i < failedAttempts && base < max; i++) {
            base = base > max / 2 ? max : base * 2;
        }
        base = Math.min(base, max);
        long half = base / 2;
        return Duration.ofNanos(half + (long) ((base - half) * random));
    }
}
