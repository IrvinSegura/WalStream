package dev.walstream.core.spi;

import dev.walstream.core.event.TransactionBatch;

/**
 * Where change events go: a file, a webhook, a stream.
 *
 * <p>Delivery is at-least-once: after a crash, or when a failed delivery is retried, events that
 * were already delivered may be delivered again, with the same event ids. A sink, or its consumer,
 * drops the duplicates by id.
 *
 * <p>By default a sink receives each committed transaction whole, from a single thread, in commit
 * order. The dispatcher can be told to split them: into batches of at most so many events, still
 * in order, or into partitions by primary key, delivered in parallel. A partitioned sink is called
 * from several threads at once and must be thread-safe; events of the same row still arrive in
 * commit order.
 */
public interface Sink extends AutoCloseable {

    /** Identifies the sink in positions, logs and errors; unique among the sinks of a stream. */
    String name();

    /**
     * Delivers the events of {@code batch}, which is never empty: a whole committed transaction, or
     * part of one when the dispatcher splits them. Returning means they are delivered as durably as
     * the sink can make it: their position may then be confirmed to PostgreSQL, and a crash
     * afterwards does not replay them.
     *
     * @throws SinkException if the batch could not be delivered; nothing of it counts as delivered,
     *     and it is retried, dead-lettered or stops the stream
     */
    void deliver(TransactionBatch batch) throws SinkException;

    /** Releases what the sink holds. Nothing by default. */
    @Override
    default void close() throws SinkException {}
}
