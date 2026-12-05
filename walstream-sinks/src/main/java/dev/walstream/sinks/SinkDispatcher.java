package dev.walstream.sinks;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.SinkException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Hands each committed transaction to every sink, through bounded queues. Each sink has one queue
 * and one virtual thread per partition ({@link SinkConfig#partitions()}), so a slow sink delays
 * only itself until its queues fill.
 *
 * <p>Backpressure without blocking for long: {@link #offer} waits at most the time it is given
 * and then returns false, so the caller (the thread reading the replication stream) can keep the
 * connection alive and offer the same transaction again.
 *
 * <p>Every transaction, even one without changes, goes through every sink, so that each sink
 * reports its positions in commit order; an empty one is reported without calling the sink. A
 * sink's position is a {@link DeliveryProgress}: with partitions, it only covers a transaction
 * once every part of it, and of every transaction before it, is delivered.
 *
 * <p>A batch that fails with a retryable {@link SinkException} is delivered again, as the sink's
 * {@link RetryPolicy} says. One that still fails, or fails otherwise, goes to the sink's
 * {@link DeadLetterQueue}, which counts as delivered (see {@link BatchDeliverer}). Without a dead
 * letter queue, or if writing to it fails, the whole dispatcher stops for good: every partition
 * thread ends after what it is delivering, the failure goes to the listener, and the next
 * {@link #offer} or {@link #awaitDelivered} throws it as a {@link DeliveryException}.
 *
 * <p>A {@link dev.walstream.core.spi.GroupCommitSink} that falls behind gets what waits in a
 * partition's queue in one call (what was queued when it started, up to {@link SinkConfig#maxGroupEvents()} events, and never
 * past a barrier), so a file pays one {@code fsync} for the group. If the group fails, its
 * transactions are delivered one at a time, each with its own retries and dead letters.
 *
 * <p>A sink can be {@linkplain #pause paused}: its threads finish what they are delivering and
 * then wait, its queues fill, and its position stops advancing, so nothing after it is confirmed
 * either. The other sinks go on until their queues hold what the paused one has not delivered.
 *
 * <p>{@link #offer} and {@link #awaitDelivered} are meant for a single thread; {@link #close()},
 * {@link #pause}, {@link #resume} and {@link #queueDepths()} may be called from any.
 */
public final class SinkDispatcher implements AutoCloseable {

    /** Hears from the sink threads; called on them, so it must be quick and thread-safe. */
    public interface Listener {

        /**
         * {@code sink} delivered every transaction up to the one ending at {@code endLsn}. With
         * partitions, calls can arrive out of order: an older position may follow a newer one.
         */
        void delivered(String sink, Lsn endLsn);

        /** A sink failed and stopped; called once, for the first failure of any sink. */
        void failed(DeliveryException failure);

        /** {@code sink} accepted a batch of {@code events} in one call that took {@code duration}. */
        default void batchDelivered(String sink, int events, Duration duration) {}

        /** {@code sink} failed a batch with a retryable error, which is about to be delivered again. */
        default void retrying(String sink) {}

        /** {@code sink} could not deliver {@code events}, which went to its dead letter queue. */
        default void deadLettered(String sink, int events) {}
    }

    // Only used while draining on stop, so a short sleep costs nothing while streaming.
    private static final long DRAIN_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final Duration CLOSE_WAIT = Duration.ofSeconds(5);
    // How often a paused sink's threads check whether it was resumed or closed.
    private static final Duration PAUSE_POLL = Duration.ofMillis(50);

    private final List<SinkLane> lanes;
    private final Listener listener;
    private final AtomicReference<DeliveryException> failure = new AtomicReference<>();
    private volatile boolean closed;

    // The transaction being offered, and its work that is not queued yet. Only touched by the
    // offering thread.
    private TransactionBatch pending;
    private final List<Assignment> pendingWork = new ArrayList<>();

    private SinkDispatcher(List<SinkConfig> sinks, Listener listener) {
        this.listener = Objects.requireNonNull(listener, "listener");
        Set<String> names = new HashSet<>();
        List<SinkLane> created = new ArrayList<>();
        for (SinkConfig config : sinks) {
            String name = Objects.requireNonNull(config.name(), "sink name");
            if (name.isBlank() || !names.add(name)) {
                throw new IllegalArgumentException("Sink names must be unique and not blank: '" + name + "'");
            }
            created.add(new SinkLane(config));
        }
        this.lanes = List.copyOf(created);
    }

    /**
     * Starts the threads of every sink, each with the queues its {@link SinkConfig} asks for.
     *
     * @param sinks where every transaction goes, and how; at least one, with unique names
     * @param listener told about every delivery and the first failure
     */
    public static SinkDispatcher start(List<SinkConfig> sinks, Listener listener) {
        Objects.requireNonNull(sinks, "sinks");
        if (sinks.isEmpty()) {
            throw new IllegalArgumentException("At least one sink is needed");
        }
        SinkDispatcher dispatcher = new SinkDispatcher(sinks, listener);
        dispatcher.lanes.forEach(SinkLane::start);
        return dispatcher;
    }

    /** For tests: like {@link #start(List, Listener)}, with every sink's queues this large. */
    static SinkDispatcher start(List<SinkConfig> sinks, int queueCapacity, Listener listener) {
        return start(sinks.stream().map(sink -> sink.withQueueCapacity(queueCapacity)).toList(), listener);
    }

    /**
     * Queues {@code transaction} for every sink, waiting at most {@code timeout} for room.
     *
     * @return true once every sink has it; false if some queue stayed full, in which case the
     *     caller must offer the same transaction again before any other
     * @throws DeliveryException if a sink has failed
     * @throws IllegalStateException if a different transaction is still waiting for room
     */
    public boolean offer(TransactionBatch transaction, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(transaction, "transaction");
        long deadline = System.nanoTime() + timeout.toNanos();
        throwIfFailed();
        if (closed) {
            throw new IllegalStateException("The dispatcher is closed");
        }
        if (pending == null) {
            pending = transaction;
            lanes.forEach(lane -> lane.plan(transaction, pendingWork));
        } else if (pending != transaction) {
            throw new IllegalStateException("Transaction " + pending.xid()
                    + " is not queued for every sink yet; offer it again before the next one");
        }
        Iterator<Assignment> remaining = pendingWork.iterator();
        while (remaining.hasNext()) {
            Assignment assignment = remaining.next();
            if (!assignment.worker().queue.offer(assignment.work(), Math.max(0, deadline - System.nanoTime()),
                    TimeUnit.NANOSECONDS)) {
                throwIfFailed();
                return false;
            }
            assignment.worker().queued++;
            remaining.remove();
        }
        pending = null;
        return true;
    }

    /**
     * Waits at most {@code timeout} until every sink has delivered everything queued for it.
     *
     * @return true if they all have; false on timeout
     * @throws DeliveryException if a sink has failed
     */
    public boolean awaitDelivered(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            throwIfFailed();
            if (lanes.stream().allMatch(SinkLane::idle)) {
                return true;
            }
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return false;
            }
            // A paused sink can take hours to be resumed: no need to check every millisecond.
            long poll = lanes.stream().anyMatch(lane -> lane.paused) ? PAUSE_POLL.toNanos() : DRAIN_POLL_NANOS;
            TimeUnit.NANOSECONDS.sleep(Math.min(left, poll));
        }
    }

    /**
     * Pauses {@code sink}: once each of its threads finishes the batch it is delivering, it
     * delivers nothing more until {@link #resume}. Its position, and so the confirmed position,
     * stops advancing. Does nothing if it is already paused.
     *
     * @return false if there is no sink with that name
     */
    public boolean pause(String sink) {
        return setPaused(sink, true);
    }

    /**
     * Lets a {@linkplain #pause paused} sink deliver again. Does nothing if it is not paused.
     *
     * @return false if there is no sink with that name
     */
    public boolean resume(String sink) {
        return setPaused(sink, false);
    }

    private boolean setPaused(String sink, boolean paused) {
        for (SinkLane lane : lanes) {
            if (lane.name.equals(sink)) {
                lane.paused = paused;
                return true;
            }
        }
        return false;
    }

    /** Whether {@code sink} is {@linkplain #pause paused}; false if there is no such sink. */
    public boolean isPaused(String sink) {
        return lanes.stream().anyMatch(lane -> lane.name.equals(sink) && lane.paused);
    }

    /**
     * How many work items wait in each queue right now, by sink in the order given to
     * {@link #start} and then by partition. A transaction split across partitions counts once in
     * each queue it went to.
     */
    public Map<String, List<Integer>> queueDepths() {
        Map<String, List<Integer>> depths = new LinkedHashMap<>();
        for (SinkLane lane : lanes) {
            depths.put(lane.name, lane.workers.stream().map(worker -> worker.queue.size()).toList());
        }
        return depths;
    }

    /**
     * Stops every sink thread, interrupting a delivery or a pause between retries, and waits a few
     * seconds for them to end. Queued transactions are dropped: they were not delivered, so they
     * are not confirmed. The sinks and dead letter queues themselves are not closed.
     */
    @Override
    public void close() {
        closed = true;
        lanes.forEach(lane -> lane.workers.forEach(worker -> worker.thread.interrupt()));
        long deadline = System.nanoTime() + CLOSE_WAIT.toNanos();
        try {
            for (SinkLane lane : lanes) {
                for (PartitionWorker worker : lane.workers) {
                    long left = deadline - System.nanoTime();
                    if (left > 0) {
                        worker.thread.join(Duration.ofNanos(left));
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void throwIfFailed() {
        DeliveryException failed = failure.get();
        if (failed != null) {
            throw failed;
        }
    }

    private void fail(DeliveryException failed) {
        if (!closed && failure.compareAndSet(null, failed)) {
            listener.failed(failed);
        }
    }

    /** What a partition's thread does with one queued item. */
    private sealed interface Work {}

    /** Delivers the part of a transaction that belongs to one partition. */
    private record Part(TransactionBatch batch, DeliveryProgress.Entry entry) implements Work {}

    /**
     * A transaction that every partition of the sink must reach before the first one delivers it
     * whole, and that none may pass unless it was delivered.
     */
    private record Barrier(TransactionBatch transaction, DeliveryProgress.Entry entry, CountDownLatch arrived,
            CountDownLatch released, AtomicBoolean delivered) implements Work {}

    /** A work item and the partition whose queue it goes to. */
    private record Assignment(PartitionWorker worker, Work work) {}

    /** One sink: its partitions, its progress and how it delivers. */
    private final class SinkLane {

        private final String name;
        private final List<PartitionWorker> workers;
        private final EventPartitioner partitioner;
        private final BatchDeliverer deliverer;
        private final DeliveryProgress progress = new DeliveryProgress();
        private final int maxGroupEvents;
        private volatile boolean paused;

        SinkLane(SinkConfig config) {
            this.name = config.name();
            this.partitioner = new EventPartitioner(config.partitions());
            this.maxGroupEvents = config.maxGroupEvents();
            this.deliverer = new BatchDeliverer(config, () -> closed, listener);
            List<PartitionWorker> created = new ArrayList<>();
            for (int i = 0; i < config.partitions(); i++) {
                created.add(new PartitionWorker(this, i, new ArrayBlockingQueue<>(config.queueCapacity())));
            }
            this.workers = List.copyOf(created);
        }

        void start() {
            for (PartitionWorker worker : workers) {
                String threadName = "walstream-sink-" + name + (workers.size() > 1 ? "-" + worker.index : "");
                worker.thread = Thread.ofVirtual().name(threadName).start(worker);
            }
        }

        boolean idle() {
            return workers.stream().allMatch(PartitionWorker::idle);
        }

        /** Returns once the sink is not paused; close() interrupts the wait. */
        void awaitResumed() throws InterruptedException {
            while (paused) {
                Thread.sleep(PAUSE_POLL);
            }
        }

        /** Splits {@code transaction} into this sink's work items and adds them to {@code work}. */
        void plan(TransactionBatch transaction, List<Assignment> work) {
            if (workers.size() == 1 || transaction.isEmpty()) {
                whole(transaction, workers.getFirst(), work);
                return;
            }
            int[] partitions = new int[transaction.events().size()];
            for (int i = 0; i < partitions.length; i++) {
                OptionalInt partition = partitioner.partitionOf(transaction.events().get(i));
                if (partition.isEmpty()) {
                    Barrier barrier = new Barrier(transaction, progress.track(transaction.endLsn(), 1),
                            new CountDownLatch(workers.size()), new CountDownLatch(1), new AtomicBoolean());
                    workers.forEach(worker -> work.add(new Assignment(worker, barrier)));
                    return;
                }
                partitions[i] = partition.getAsInt();
            }
            if (allEqual(partitions)) {
                whole(transaction, workers.get(partitions[0]), work);
                return;
            }
            // Lists only for the partitions this transaction touches.
            @SuppressWarnings({"unchecked", "rawtypes"})
            List<ChangeEvent>[] byPartition = new List[workers.size()];
            int parts = 0;
            for (int i = 0; i < partitions.length; i++) {
                if (byPartition[partitions[i]] == null) {
                    byPartition[partitions[i]] = new ArrayList<>();
                    parts++;
                }
                byPartition[partitions[i]].add(transaction.events().get(i));
            }
            DeliveryProgress.Entry entry = progress.track(transaction.endLsn(), parts);
            for (int p = 0; p < byPartition.length; p++) {
                if (byPartition[p] != null) {
                    work.add(new Assignment(workers.get(p),
                            new Part(BatchDeliverer.withEvents(transaction, byPartition[p]), entry)));
                }
            }
        }

        private void whole(TransactionBatch transaction, PartitionWorker worker, List<Assignment> work) {
            work.add(new Assignment(worker, new Part(transaction, progress.track(transaction.endLsn(), 1))));
        }

        /** Delivers a part and reports the position it lets the sink reach. */
        void deliverPart(TransactionBatch part, DeliveryProgress.Entry entry) throws Exception {
            deliverer.deliver(part);
            reportDelivered(entry);
        }

        /**
         * Delivers consecutive parts of one partition in one call and reports the position the
         * whole group lets the sink reach, once: one confirmation per group, not per transaction.
         *
         * @return false if they were not delivered, and must each go through {@link #deliverPart}
         */
        boolean deliverAsGroup(List<Part> group) throws Exception {
            if (!deliverer.deliverAsGroup(group.stream().map(Part::batch).toList())) {
                return false;
            }
            progress.partsDelivered(group.stream().map(Part::entry).toList())
                    .ifPresent(lsn -> listener.delivered(name, lsn));
            return true;
        }

        // The listener hears before the worker counts the item as processed, so that once a sink
        // looks idle its last position has already been reported.
        private void reportDelivered(DeliveryProgress.Entry entry) {
            progress.partDelivered(entry).ifPresent(lsn -> listener.delivered(name, lsn));
        }

        private static boolean allEqual(int[] values) {
            for (int value : values) {
                if (value != values[0]) {
                    return false;
                }
            }
            return true;
        }
    }

    /** Delivers one partition's queue, in order, on its own thread. */
    private final class PartitionWorker implements Runnable {

        private final SinkLane lane;
        private final int index;
        private final BlockingQueue<Work> queue;
        // Written by the partition's thread, read by the offering thread.
        private final AtomicLong processed = new AtomicLong();
        // Only touched by the offering thread.
        private long queued;
        private Thread thread;

        PartitionWorker(SinkLane lane, int index, BlockingQueue<Work> queue) {
            this.lane = lane;
            this.index = index;
            this.queue = queue;
        }

        boolean idle() {
            return processed.get() == queued;
        }

        @Override
        public void run() {
            TransactionBatch current = null;
            try {
                // After any sink failed, nothing more is delivered: the stream stops anyway.
                while (!closed && failure.get() == null) {
                    Work work = queue.take();
                    lane.awaitResumed();
                    int items = 1;
                    switch (work) {
                        case Part part -> {
                            current = part.batch();
                            List<Part> group = lane.deliverer.deliversGroups() ? drainGroup(part) : List.of(part);
                            if (group.size() == 1 || !lane.deliverAsGroup(group)) {
                                for (Part single : group) {
                                    current = single.batch();
                                    lane.deliverPart(single.batch(), single.entry());
                                }
                            }
                            items = group.size();
                        }
                        case Barrier barrier -> {
                            current = barrier.transaction();
                            if (!passBarrier(barrier)) {
                                return; // the first partition failed it and reports why
                            }
                        }
                    }
                    processed.addAndGet(items);
                    current = null; // a failure from here on is not this transaction's
                }
            } catch (InterruptedException e) {
                // Interrupted by close(): fail() ignores it and the thread stops. Any other
                // interrupt (a sink that left its thread interrupted) is a failure, since this
                // queue would never drain.
                fail(new DeliveryException(lane.name, current, e));
            } catch (Error e) {
                fail(new DeliveryException(lane.name, current, e));
                throw e;
            } catch (Throwable e) {
                // SinkException and RuntimeException, but also a checked exception thrown without
                // being declared: a thread that ended silently would leave the stream waiting forever.
                fail(new DeliveryException(lane.name, current, e));
            }
        }

        // `first` and the parts queued right after it: no more than were queued already, so a
        // producer that keeps up cannot stretch the group, and never past a barrier or
        // the sink's maxGroupEvents. Only this thread takes from the queue, so what it peeks at is what it
        // then polls.
        private List<Part> drainGroup(Part first) {
            int queuedAlready = queue.size();
            if (queuedAlready == 0 || !(queue.peek() instanceof Part)) {
                return List.of(first);
            }
            List<Part> group = new ArrayList<>();
            group.add(first);
            int events = weight(first);
            while (group.size() <= queuedAlready && queue.peek() instanceof Part next
                    && events + weight(next) <= lane.maxGroupEvents) {
                group.add(next);
                events += weight(next);
                queue.poll();
            }
            return group;
        }

        // An empty transaction still costs a position report: it counts as one event.
        private static int weight(Part part) {
            return Math.max(1, part.batch().events().size());
        }

        // The first partition waits for all of them to arrive, so everything queued before the
        // barrier is delivered, then delivers it whole; the others wait until it has. Returns
        // whether it was delivered: if not, no partition may go past it.
        private boolean passBarrier(Barrier barrier) throws Exception {
            barrier.arrived().countDown();
            if (index != 0) {
                barrier.released().await();
                return barrier.delivered().get();
            }
            barrier.arrived().await();
            try {
                lane.deliverPart(barrier.transaction(), barrier.entry());
                barrier.delivered().set(true);
                return true;
            } finally {
                barrier.released().countDown();
            }
        }
    }
}
