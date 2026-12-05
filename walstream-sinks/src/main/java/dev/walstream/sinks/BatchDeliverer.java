package dev.walstream.sinks;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.SinkException;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;

/**
 * How one sink delivers a transaction, or a partition of one: in batches of at most its
 * configured size, each retried as its {@link RetryPolicy} says and dead-lettered when that is not
 * enough. Threads, queues and positions are the {@link SinkDispatcher}'s business, not this.
 *
 * <p>Thread-safe as far as the sink and its dead letter queue are.
 */
final class BatchDeliverer {

    private final SinkConfig config;
    private final BooleanSupplier closed;
    private final SinkDispatcher.Listener listener;

    /**
     * @param closed whether the dispatcher is closing, which ends a delivery without dead-lettering
     * @param listener told about each batch delivered, retried or dead-lettered
     */
    BatchDeliverer(SinkConfig config, BooleanSupplier closed, SinkDispatcher.Listener listener) {
        this.config = Objects.requireNonNull(config, "config");
        this.closed = Objects.requireNonNull(closed, "closed");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Delivers every event of {@code part}, in order; does nothing if it is empty.
     *
     * @throws InterruptedException if the dispatcher closed meanwhile; what was not delivered is
     *     dropped, neither retried nor dead-lettered
     * @throws Exception the sink's failure, when it is {@linkplain SinkException#fatal() fatal}
     *     or there is no dead letter queue; or an {@link IOException} if the dead letter queue
     *     could not store a batch
     */
    void deliver(TransactionBatch part) throws Exception {
        List<ChangeEvent> events = part.events();
        int size = config.maxBatchSize() == 0 ? events.size() : config.maxBatchSize();
        for (int from = 0; from < events.size(); from += size) {
            int to = Math.min(from + size, events.size());
            deliverWithRetries(from == 0 && to == events.size() ? part : withEvents(part, events.subList(from, to)));
        }
    }

    private void deliverWithRetries(TransactionBatch batch) throws Exception {
        for (int attempt = 1; ; attempt++) {
            Exception failed = null;
            long started = System.nanoTime();
            try {
                config.sink().deliver(batch);
            } catch (SinkException | RuntimeException e) {
                failed = e;
            }
            if (failed == null) {
                // Outside the try: a listener failure must not pass for the sink's.
                listener.batchDelivered(config.name(), batch.events().size(),
                        Duration.ofNanos(System.nanoTime() - started));
                return;
            }
            rethrowIfClosedOrFatal(failed);
            boolean retryable = failed instanceof SinkException sinkFailure && sinkFailure.retryable();
            if (!retryable || attempt >= config.retryPolicy().maxAttempts()) {
                deadLetter(batch, failed, attempt);
                return;
            }
            listener.retrying(config.name());
            Thread.sleep(config.retryPolicy().delayAfter(attempt));
        }
    }

    private Optional<GroupCommitSink> groupSink() {
        return config.sink() instanceof GroupCommitSink sink && config.maxBatchSize() == 0
                ? Optional.of(sink) : Optional.empty();
    }

    // A failure after close() interrupted the delivery stops it, without retrying or
    // dead-lettering; a fatal one stops the sink.
    private void rethrowIfClosedOrFatal(Exception failure) throws Exception {
        if (closed.getAsBoolean()) {
            throw new InterruptedException("Closed while delivering");
        }
        if (failure instanceof SinkException sinkFailure && sinkFailure.fatal()) {
            throw failure;
        }
    }

    private void deadLetter(TransactionBatch batch, Exception cause, int attempts) throws Exception {
        if (config.deadLetterQueue().isEmpty()) {
            throw cause;
        }
        try {
            config.deadLetterQueue().get().write(config.name(), batch, cause, attempts);
        } catch (IOException e) {
            IOException failed = new IOException("Cannot write to the dead letter queue: " + e.getMessage(), e);
            failed.addSuppressed(cause);
            throw failed;
        }
        listener.deadLettered(config.name(), batch.events().size());
    }

    /**
     * Whether this sink delivers queued transactions in groups: it is a {@link GroupCommitSink}
     * without a maximum batch size, which a group would not respect.
     */
    boolean deliversGroups() {
        return groupSink().isPresent();
    }

    /**
     * Delivers {@code batches} in one call to the sink, which must {@linkplain #deliversGroups()
     * deliver groups}. Empty batches are skipped. A group that fails counts as a retry for the
     * listener, since its batches are about to be delivered again.
     *
     * @return true if every batch is delivered; false if there was nothing to group (fewer than
     *     two batches with events) or the group failed. Then none of it counts as delivered, and
     *     each batch must go through {@link #deliver} on its own, with its own retries and dead
     *     letters
     * @throws InterruptedException if the dispatcher closed meanwhile
     * @throws SinkException if the sink failed {@linkplain SinkException#fatal() fatally}
     */
    boolean deliverAsGroup(List<TransactionBatch> batches) throws Exception {
        GroupCommitSink sink = groupSink().orElseThrow(() -> new IllegalStateException(
                "Sink " + config.name() + " does not deliver groups"));
        List<TransactionBatch> nonEmpty = batches.stream().filter(batch -> !batch.isEmpty()).toList();
        if (nonEmpty.size() < 2) {
            return false;
        }
        long started = System.nanoTime();
        try {
            sink.deliverGroup(nonEmpty);
        } catch (SinkException | RuntimeException e) {
            rethrowIfClosedOrFatal(e);
            listener.retrying(config.name());
            return false;
        }
        int events = nonEmpty.stream().mapToInt(batch -> batch.events().size()).sum();
        listener.batchDelivered(config.name(), events, Duration.ofNanos(System.nanoTime() - started));
        return true;
    }

    /** {@code transaction} with only {@code events}, which are some of its own. */
    static TransactionBatch withEvents(TransactionBatch transaction, List<ChangeEvent> events) {
        return new TransactionBatch(transaction.xid(), transaction.commitLsn(), transaction.endLsn(),
                transaction.commitTime(), events);
    }
}
