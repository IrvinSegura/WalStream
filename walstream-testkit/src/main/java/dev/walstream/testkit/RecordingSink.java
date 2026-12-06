package dev.walstream.testkit;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

/**
 * A sink that keeps every transaction it receives, in memory, for tests. It can be held, so that
 * deliveries wait until it is released: a stand-in for a slow or stalled sink.
 *
 * <p>Thread-safe.
 */
public final class RecordingSink implements Sink {

    private final String name;
    private final List<TransactionBatch> transactions = new CopyOnWriteArrayList<>();
    private volatile CountDownLatch gate = new CountDownLatch(0);

    public RecordingSink(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    @Override
    public String name() {
        return name;
    }

    /** Makes the next deliveries wait until {@link #release()}. */
    public void hold() {
        gate = new CountDownLatch(1);
    }

    /** Lets waiting and later deliveries through. */
    public void release() {
        gate.countDown();
    }

    @Override
    public void deliver(TransactionBatch transaction) throws SinkException {
        try {
            gate.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SinkException("Interrupted while held", e);
        }
        transactions.add(transaction);
    }

    /** The transactions delivered so far, in the order they arrived. */
    public List<TransactionBatch> transactions() {
        return List.copyOf(transactions);
    }
}
