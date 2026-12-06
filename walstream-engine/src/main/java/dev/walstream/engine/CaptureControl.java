package dev.walstream.engine;

import dev.walstream.core.schema.TableId;

/**
 * What an admin API may ask of a running capture: its status, pausing a sink and snapshotting a
 * table again. Any thread.
 */
public interface CaptureControl {

    /** What the capture is doing right now. */
    CaptureStatus status();

    /**
     * Stops {@code sink} delivering after the batch it is on, until {@link #resumeSink}. The slot
     * stops advancing meanwhile, so PostgreSQL retains WAL: a pause must not last long.
     *
     * @return false if there is no sink with that name
     */
    boolean pauseSink(String sink);

    /**
     * Lets a paused sink deliver again.
     *
     * @return false if there is no sink with that name
     */
    boolean resumeSink(String sink);

    /**
     * Starts reading {@code table} again, in chunks, while the stream goes on, and delivers its
     * rows as {@code READ} events among the streamed changes (ADR-0011). Returns once it started or
     * was refused; it runs on its own thread, and its progress shows in
     * {@link CaptureStatus#tableSnapshot()}. One at a time.
     */
    TableSnapshotRequestResult snapshotTable(TableId table);
}
