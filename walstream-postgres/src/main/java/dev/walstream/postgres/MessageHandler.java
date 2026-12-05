package dev.walstream.postgres;

import java.sql.SQLException;

/** Receives the messages of a {@link ReplicationSource}, on the streaming thread. */
@FunctionalInterface
public interface MessageHandler {

    /**
     * Handles one message, in WAL order.
     *
     * <p>Nothing reads the connection meanwhile. A handler that has to wait (for room in a full
     * queue) must call {@link StreamControl#keepAlive()} while it waits, or PostgreSQL closes the
     * connection after {@code wal_sender_timeout} (60 s by default).
     */
    void handle(RawMessage message, StreamControl control) throws SQLException, InterruptedException;

    /**
     * Called once when streaming stops because of {@link ReplicationSource#stop()}, not after an
     * error, before the last confirmed position is sent and the connection closes: the moment to
     * wait for work in flight, calling {@link StreamControl#keepAlive()} meanwhile, so that what it
     * delivers is confirmed. Nothing by default.
     */
    default void beforeClose(StreamControl control) throws SQLException, InterruptedException {}
}
