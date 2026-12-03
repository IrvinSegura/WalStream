package dev.walstream.core.spi;

import dev.walstream.core.event.TransactionBatch;
import java.util.List;

/**
 * A sink that can deliver several queued transactions for the cost of one: one write and one
 * {@code fsync} for a file. When such a sink falls behind, the dispatcher hands it what waits in
 * its queue at once instead of one transaction at a time; a sink that keeps up still gets one
 * transaction per call, with no added wait.
 *
 * <p>Only used for sinks without a maximum batch size, since a group spans transactions.
 */
public interface GroupCommitSink extends Sink {

    /**
     * Delivers the events of every batch in {@code batches}, in order, as one: either all of them
     * are delivered, as durably as {@link #deliver} would, or none counts as delivered.
     *
     * @param batches two or more batches, none of them empty, in commit order
     * @throws SinkException if the group could not be delivered. The dispatcher then delivers each
     *     batch on its own with {@link #deliver}, retrying and dead-lettering it like any other, so
     *     one bad batch does not hold up the rest of the group; a fatal failure stops the stream
     */
    void deliverGroup(List<TransactionBatch> batches) throws SinkException;
}
