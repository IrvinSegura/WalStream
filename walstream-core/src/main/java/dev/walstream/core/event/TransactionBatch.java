package dev.walstream.core.event;

import dev.walstream.core.Lsn;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The changes of one committed transaction, in the order they were made.
 *
 * <p>The unit of delivery: a sink takes a whole transaction, and once every sink has it,
 * {@link #endLsn()} is the position that can be confirmed to PostgreSQL.
 *
 * @param xid the transaction id
 * @param commitLsn where the commit record starts; the prefix of every event id
 * @param endLsn where the transaction ends
 * @param commitTime when it committed
 * @param events its changes to the published tables; empty when it changed none of them
 */
public record TransactionBatch(long xid, Lsn commitLsn, Lsn endLsn, Instant commitTime, List<ChangeEvent> events) {

    public TransactionBatch {
        Objects.requireNonNull(commitLsn, "commitLsn");
        Objects.requireNonNull(endLsn, "endLsn");
        Objects.requireNonNull(commitTime, "commitTime");
        events = List.copyOf(events);
    }

    public boolean isEmpty() {
        return events.isEmpty();
    }
}
