package dev.walstream.sinks;

import dev.walstream.core.event.TransactionBatch;
import java.io.IOException;

/**
 * Where a sink's events go when they cannot be delivered: after a failure that is not retryable,
 * or once the retries run out. Writing them there counts as delivering them, so the stream goes on
 * and their position is confirmed; someone inspects and replays them later.
 *
 * <p>Must be thread-safe: the partitions of a sink share its queue.
 */
public interface DeadLetterQueue extends AutoCloseable {

    /**
     * Stores every event of {@code batch} durably, with why it could not be delivered.
     *
     * @param sink the sink that failed
     * @param batch the events it could not deliver
     * @param cause the last failure
     * @param attempts how many times delivery was tried
     * @throws IOException if they could not be stored; the stream then stops, and nothing of the
     *     batch is confirmed
     */
    void write(String sink, TransactionBatch batch, Throwable cause, int attempts) throws IOException;

    @Override
    void close() throws IOException;
}
