package dev.walstream.engine;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import java.time.Duration;

/**
 * Hears what a {@link CaptureEngine} does, for metrics. Every method does nothing by default.
 *
 * <p>Calls come from the reading thread and from every sink thread at once, so an implementation
 * must be thread-safe and quick: a slow one slows the stream down.
 */
public interface CaptureObserver {

    /** Hears nothing. */
    CaptureObserver NONE = new CaptureObserver() {};

    /**
     * A transaction, of the stream or of the initial snapshot, about to go to the sinks, after the
     * filters, masks and renames. Heartbeats arrive here too, as transactions without events.
     */
    default void transactionHandedOver(TransactionBatch transaction) {}

    /** {@code sink} accepted a batch of {@code events} in one call that took {@code duration}. */
    default void batchDelivered(String sink, int events, Duration duration) {}

    /** {@code sink} failed a batch with a retryable error, which is about to be delivered again. */
    default void retrying(String sink) {}

    /** {@code sink} could not deliver {@code events}, which went to its dead letter queue. */
    default void deadLettered(String sink, int events) {}

    /** A heartbeat was written to the WAL. */
    default void heartbeatSent() {}

    /** A heartbeat could not be written; the next one is tried at the usual time. */
    default void heartbeatFailed(Exception failure) {}

    /**
     * An on-demand snapshot of {@code table} failed; the stream goes on. The failure's message may
     * quote a value of the table.
     */
    default void tableSnapshotFailed(TableId table, Exception failure) {}

    /**
     * Tells {@code first}, then {@code second}, of everything. A method added to this interface
     * must be forwarded here too.
     */
    static CaptureObserver both(CaptureObserver first, CaptureObserver second) {
        return new CaptureObserver() {
            @Override
            public void transactionHandedOver(TransactionBatch transaction) {
                first.transactionHandedOver(transaction);
                second.transactionHandedOver(transaction);
            }

            @Override
            public void batchDelivered(String sink, int events, Duration duration) {
                first.batchDelivered(sink, events, duration);
                second.batchDelivered(sink, events, duration);
            }

            @Override
            public void retrying(String sink) {
                first.retrying(sink);
                second.retrying(sink);
            }

            @Override
            public void deadLettered(String sink, int events) {
                first.deadLettered(sink, events);
                second.deadLettered(sink, events);
            }

            @Override
            public void heartbeatSent() {
                first.heartbeatSent();
                second.heartbeatSent();
            }

            @Override
            public void heartbeatFailed(Exception failure) {
                first.heartbeatFailed(failure);
                second.heartbeatFailed(failure);
            }

            @Override
            public void tableSnapshotFailed(TableId table, Exception failure) {
                first.tableSnapshotFailed(table, failure);
                second.tableSnapshotFailed(table, failure);
            }
        };
    }
}
