package dev.walstream.engine;

import dev.walstream.core.Lsn;
import dev.walstream.postgres.ReplicationSetupException;
import java.io.Serial;

/**
 * A transaction, or one message of it, holds more {@code pgoutput} bytes than
 * {@link CaptureOptions#maxTransactionBytes()} allows. Protocol 1 sends a transaction only once it
 * commits, and WalStream keeps it in memory until then, so the run stops before the heap runs out.
 * The same transaction comes back on every restart: raise the limit and the heap, or stream with
 * a protocol that sends large transactions in parts.
 */
public final class TransactionTooLargeException extends ReplicationSetupException {

    @Serial
    private static final long serialVersionUID = 1L;

    TransactionTooLargeException(Lsn at, long bytes, long limit) {
        super("The transaction being read at " + at + " holds more than " + limit + " bytes of changes ("
                + bytes + " so far), the most one transaction may hold (source.maxTransactionBytes, by default"
                + " an eighth of the heap). It comes back on every restart: raise the limit together with the"
                + " heap (-Xmx), or skip it by advancing the slot past it with pg_replication_slot_advance()");
    }
}
