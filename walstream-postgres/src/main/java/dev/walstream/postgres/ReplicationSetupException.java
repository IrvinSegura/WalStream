package dev.walstream.postgres;

import java.io.Serial;

/** The database is reachable but not set up the way WalStream needs (slot, publication, tables). */
public class ReplicationSetupException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    public ReplicationSetupException(String message) {
        super(message);
    }

    public ReplicationSetupException(String message, Throwable cause) {
        super(message, cause);
    }
}
