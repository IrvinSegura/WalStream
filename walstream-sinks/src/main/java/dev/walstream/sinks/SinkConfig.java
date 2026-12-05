package dev.walstream.sinks;

import dev.walstream.core.spi.Sink;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * A sink, and how the {@link SinkDispatcher} delivers to it.
 *
 * @param sink where the events go
 * @param partitions how many parallel delivery lanes (a queue and a thread each) it has. With 1,
 *     each transaction is delivered whole and in commit order. With more, the events of a
 *     transaction are split by table and primary key and delivered in parallel: the changes of one
 *     row stay in commit order, but a consumer can see part of a transaction before the rest. The
 *     sink must then be thread-safe
 * @param maxBatchSize the most events handed to the sink in one call; a larger transaction (or
 *     partition of one) is delivered in several calls, in order. 0 for no limit
 * @param retryPolicy how retryable failures are retried
 * @param deadLetterQueue where events go when they cannot be delivered; without one, such a
 *     failure stops the stream
 * @param queueCapacity how many transactions may wait in each of its partitions' queues before the
 *     stream stops reading
 * @param maxGroupEvents for a {@link dev.walstream.core.spi.GroupCommitSink} that falls behind,
 *     the most events a group adds to its first transaction (an empty transaction counts as one)
 */
public record SinkConfig(Sink sink, int partitions, int maxBatchSize, RetryPolicy retryPolicy,
        Optional<DeadLetterQueue> deadLetterQueue, int queueCapacity, int maxGroupEvents) {

    /** The most partitions a sink may have: each one is a thread and a queue. */
    public static final int MAX_PARTITIONS = 256;
    /** The transactions each partition's queue holds unless configured. */
    public static final int DEFAULT_QUEUE_CAPACITY = 32;
    /** The events a group holds besides its first transaction, unless configured. */
    public static final int DEFAULT_MAX_GROUP_EVENTS = 10_000;
    /**
     * What a sink name may look like: it shows up in metric labels, admin API paths and dead
     * letters. 1 to 64 letters, digits, {@code _}, {@code .} or {@code -}, starting with a letter
     * or digit.
     */
    public static final String NAME_PATTERN = "[A-Za-z0-9][A-Za-z0-9_.-]{0,63}";
    private static final Pattern NAME = Pattern.compile(NAME_PATTERN);

    public SinkConfig {
        Objects.requireNonNull(sink, "sink");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        Objects.requireNonNull(deadLetterQueue, "deadLetterQueue");
        if (partitions < 1 || partitions > MAX_PARTITIONS) {
            throw new IllegalArgumentException(
                    "A sink needs 1 to " + MAX_PARTITIONS + " partitions, got " + partitions);
        }
        if (maxBatchSize < 0) {
            throw new IllegalArgumentException("The batch size must be 0 (no limit) or more, got " + maxBatchSize);
        }
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("The queue capacity must be at least 1, got " + queueCapacity);
        }
        if (maxGroupEvents < 1) {
            throw new IllegalArgumentException("A group holds at least 1 event, got " + maxGroupEvents);
        }
    }

    /** With the default queue capacity and group size. */
    public SinkConfig(Sink sink, int partitions, int maxBatchSize, RetryPolicy retryPolicy,
            Optional<DeadLetterQueue> deadLetterQueue) {
        this(sink, partitions, maxBatchSize, retryPolicy, deadLetterQueue, DEFAULT_QUEUE_CAPACITY,
                DEFAULT_MAX_GROUP_EVENTS);
    }

    /** Whether {@code name} matches {@link #NAME_PATTERN}. */
    public static boolean isValidName(String name) {
        return NAME.matcher(name).matches();
    }

    /** Whole transactions, in commit order, one attempt and no dead letter queue. */
    public static SinkConfig of(Sink sink) {
        return new SinkConfig(sink, 1, 0, RetryPolicy.NONE, Optional.empty());
    }

    /** This configuration, with room for this many transactions in each partition's queue. */
    public SinkConfig withQueueCapacity(int queueCapacity) {
        return new SinkConfig(sink, partitions, maxBatchSize, retryPolicy, deadLetterQueue, queueCapacity,
                maxGroupEvents);
    }

    /** This configuration, with groups of at most this many events besides their first transaction. */
    public SinkConfig withMaxGroupEvents(int maxGroupEvents) {
        return new SinkConfig(sink, partitions, maxBatchSize, retryPolicy, deadLetterQueue, queueCapacity,
                maxGroupEvents);
    }

    /** The sink's name. */
    public String name() {
        return sink.name();
    }
}
