package dev.walstream.sinks;

import dev.walstream.core.event.TransactionBatch;
import java.util.Objects;

/**
 * A sink failed to deliver a transaction, so the stream stops: nothing from that transaction on
 * is confirmed for it, and the next run delivers it again.
 */
public final class DeliveryException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String sink;

    /** @param transaction the transaction being delivered; null if the sink stopped between two */
    DeliveryException(String sink, TransactionBatch transaction, Throwable cause) {
        super(message(sink, transaction, cause), cause);
        this.sink = Objects.requireNonNull(sink, "sink");
    }

    /** The name of the sink that failed. */
    public String sink() {
        return sink;
    }

    private static String message(String sink, TransactionBatch transaction, Throwable cause) {
        String what = transaction == null
                ? "Sink " + sink + " stopped"
                : "Sink " + sink + " failed to deliver transaction " + transaction.xid() + " committed at "
                        + transaction.commitLsn();
        return what + ": " + (cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName());
    }
}
