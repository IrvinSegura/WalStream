package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.IntFunction;

/**
 * An open logical replication stream, whichever client speaks the protocol: what
 * {@link ReplicationSource} needs of it. Used by one thread, apart from {@link #abort()}.
 */
interface ReplicationStream extends AutoCloseable {

    /**
     * Connects and starts streaming from the config's slot.
     *
     * @param options the output plugin's options for a server of the given major version
     * @throws SQLException with the server's SQLSTATE when it refuses, such as {@code 42704} for a
     *     missing slot and {@code 55006} for one in use
     */
    static ReplicationStream open(SourceConfig config, Lsn startLsn, IntFunction<Map<String, String>> options)
            throws SQLException, InterruptedException {
        return switch (config.replicationClient()) {
            case PGJDBC -> PgjdbcReplicationStream.open(config, startLsn, options);
            case NATIVE -> NativeReplicationStream.open(config, startLsn, options);
        };
    }

    /** The next message that has arrived, or null when none has; never waits. */
    RawMessage readPending() throws SQLException;

    /**
     * Waits at most {@code nanos} for a message, returning early once one may be pending: what
     * {@link ReplicationSource} does between empty reads.
     */
    void awaitMessage(long nanos) throws InterruptedException;

    /** Records the position everything up to which was delivered, for the next status update. */
    void confirm(Lsn lsn);

    /** Sends a status update with the confirmed position; it also tells the server the client is alive. */
    void sendStatus() throws SQLException;

    /** The server process streaming to this connection, as {@code pg_replication_slots.active_pid} shows it. */
    int backendPid() throws SQLException;

    /** Closes the socket at once, without waiting for the server. */
    void abort();

    /** Ends the stream and the connection, waiting for the server a bounded time. */
    @Override
    void close() throws SQLException;
}
