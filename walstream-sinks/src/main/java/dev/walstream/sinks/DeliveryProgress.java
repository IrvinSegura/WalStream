package dev.walstream.sinks;

import dev.walstream.core.Lsn;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

/**
 * How far one sink has delivered when its partitions finish out of order.
 *
 * <p>Each transaction is tracked, in commit order, with the number of parts it was split into.
 * The sink's position is the end of the last transaction such that it and every one before it
 * have all their parts delivered: a partition that runs ahead cannot move it past a transaction
 * another partition still holds.
 *
 * <p>Thread-safe: the offering thread tracks, the partitions complete.
 */
final class DeliveryProgress {

    /** One tracked transaction. Its count is guarded by the progress' lock. */
    static final class Entry {

        private final Lsn endLsn;
        private int remainingParts;

        private Entry(Lsn endLsn, int parts) {
            this.endLsn = endLsn;
            this.remainingParts = parts;
        }
    }

    private final Deque<Entry> inFlight = new ArrayDeque<>();

    /**
     * Starts tracking the next transaction in commit order.
     *
     * @param parts how many deliveries it needs; at least 1
     */
    synchronized Entry track(Lsn endLsn, int parts) {
        if (parts < 1) {
            throw new IllegalArgumentException("A transaction has at least 1 part, got " + parts);
        }
        Entry entry = new Entry(endLsn, parts);
        inFlight.addLast(entry);
        return entry;
    }

    /**
     * Records that one part of {@code entry} was delivered.
     *
     * @return the sink's new position, if it moved
     */
    synchronized Optional<Lsn> partDelivered(Entry entry) {
        countDelivered(entry);
        return advance();
    }

    /**
     * Records that one part of each of {@code entries} was delivered, as one step: a group of
     * transactions moves the position once, to the furthest it reaches.
     *
     * @return the sink's new position, if it moved
     */
    synchronized Optional<Lsn> partsDelivered(List<Entry> entries) {
        entries.forEach(this::countDelivered);
        return advance();
    }

    private void countDelivered(Entry entry) {
        if (entry.remainingParts <= 0) {
            throw new IllegalStateException("Every part of the transaction ending at " + entry.endLsn
                    + " was already delivered");
        }
        entry.remainingParts--;
    }

    private Optional<Lsn> advance() {
        Lsn reached = null;
        while (!inFlight.isEmpty() && inFlight.peekFirst().remainingParts == 0) {
            reached = inFlight.removeFirst().endLsn;
        }
        return Optional.ofNullable(reached);
    }
}
