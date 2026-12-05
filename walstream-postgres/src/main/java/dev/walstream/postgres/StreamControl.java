package dev.walstream.postgres;

import java.sql.SQLException;

/** What a {@link MessageHandler} may do with the stream it is handling; only on the streaming thread. */
public interface StreamControl {

    /**
     * Tells PostgreSQL the client is alive: sends the confirmed position if it advanced, or else a
     * plain status update if none went out in the last second. Cheap enough to call in a wait loop.
     */
    void keepAlive() throws SQLException;

    /**
     * True once {@link ReplicationSource#stop()} was called. A handler waiting for room may then
     * give up its message, which is neither delivered nor confirmed.
     */
    boolean isStopping();
}
