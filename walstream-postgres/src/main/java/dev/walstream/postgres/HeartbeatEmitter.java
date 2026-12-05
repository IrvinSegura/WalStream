package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Writes heartbeats to the WAL, so the slot advances while the published tables see no changes.
 *
 * <p>The slot only advances when WalStream confirms a transaction it received. Since PostgreSQL 15,
 * {@code pgoutput} sends nothing for a transaction that touches no published table, so while only
 * other tables change, WalStream receives nothing, confirms nothing, and the slot retains all their
 * WAL until the disk fills or {@code max_slot_wal_keep_size} invalidates it. A heartbeat is a
 * transactional logical message ({@code pg_logical_emit_message}): it reaches the stream as a
 * transaction without changes, which every sink "delivers" at once, and confirming it releases the
 * WAL before it.
 *
 * <p>The message goes to every logical decoding consumer of the database that asks for messages,
 * with the prefix {@value #PREFIX}; WalStream turns it into no event. Works with the REPLICATION
 * role WalStream already streams with: {@code pg_logical_emit_message} needs that attribute (or
 * superuser), not a grant on any table.
 *
 * <p>Not thread-safe: meant for one heartbeat thread. Keeps one regular connection open between
 * heartbeats, and opens a new one after a failure.
 */
public final class HeartbeatEmitter implements AutoCloseable {

    /** The prefix of every heartbeat message. */
    public static final String PREFIX = "walstream.heartbeat";

    private static final String EMIT = "SELECT pg_logical_emit_message(true, ?, ?)::text";

    private final String slot;
    private final ReusableConnection connection;

    /** @param config the source; heartbeats name its slot, so several WalStreams can tell theirs apart */
    public HeartbeatEmitter(SourceConfig config) {
        this.slot = config.slot();
        this.connection = new ReusableConnection(config);
    }

    /**
     * Writes one heartbeat and commits it.
     *
     * @return where it was written in the WAL
     * @throws SQLException if it could not be written; the next call tries on a new connection
     */
    public Lsn emit() throws SQLException {
        return connection.run(db -> {
            try (PreparedStatement statement = db.prepareStatement(EMIT)) {
                statement.setString(1, PREFIX);
                statement.setString(2, slot);
                try (ResultSet rows = statement.executeQuery()) {
                    rows.next();
                    return Lsn.parse(rows.getString(1));
                }
            }
        });
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
