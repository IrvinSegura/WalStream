package dev.walstream.benchmarks.load;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;

/** A sink that delivers nowhere: the load test's measure of WalStream without a destination. */
final class DiscardingSink implements Sink {

    @Override
    public String name() {
        return "discard";
    }

    @Override
    public void deliver(TransactionBatch batch) {
        // Nothing to do: what is measured is everything before the destination.
    }
}
