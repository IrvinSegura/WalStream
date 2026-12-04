package dev.walstream.postgres;

import java.sql.SQLException;
import java.util.Optional;

/**
 * Reads the slot's state again and again, for metrics: how far behind it is and how much WAL it
 * retains.
 *
 * <p>Not thread-safe: meant for one polling thread. Keeps one regular connection open between
 * reads, and opens a new one after a failure.
 */
public final class SlotMonitor implements AutoCloseable {

    private final String slot;
    private final ReusableConnection connection;

    public SlotMonitor(SourceConfig config) {
        this.slot = config.slot();
        this.connection = new ReusableConnection(config);
    }

    /**
     * The slot as it is now; empty if it does not exist (yet).
     *
     * @throws SQLException if it could not be read; the next call tries on a new connection
     */
    public Optional<SlotInfo> read() throws SQLException {
        return connection.run(db -> new SlotManager(db).findSlot(slot));
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
