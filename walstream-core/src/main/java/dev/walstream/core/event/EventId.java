package dev.walstream.core.event;

import dev.walstream.core.Lsn;
import java.util.Comparator;
import java.util.Objects;

/**
 * Identifies a change: the commit position of its transaction and its index in that transaction.
 *
 * <p>Deterministic: a change streamed again after a restart gets the same id, which is how a
 * consumer of an at-least-once stream drops the duplicates. Ordered as the changes were committed.
 *
 * @param commitLsn where the transaction's commit record starts
 * @param index the change's position in the transaction, from 0
 */
public record EventId(Lsn commitLsn, int index) implements Comparable<EventId> {

    private static final Comparator<EventId> ORDER =
            Comparator.comparing(EventId::commitLsn).thenComparingInt(EventId::index);

    public EventId {
        Objects.requireNonNull(commitLsn, "commitLsn");
        if (index < 0) {
            throw new IllegalArgumentException("Index must not be negative, got " + index);
        }
    }

    @Override
    public int compareTo(EventId other) {
        return ORDER.compare(this, other);
    }

    /** The form events carry, such as {@code 0/1A2B3C40:3}. */
    @Override
    public String toString() {
        return commitLsn + ":" + index;
    }
}
