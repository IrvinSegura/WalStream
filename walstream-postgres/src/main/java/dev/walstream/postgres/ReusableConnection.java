package dev.walstream.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/**
 * A regular connection kept open between periodic calls, opened on first use and opened again
 * after a call fails, so a database restart costs one failed call and no lasting error.
 *
 * <p>Calls time out ({@link PgjdbcConnectionFactory#openPeriodic}), so a network that drops
 * packets fails a call instead of freezing it. Thread-safe, so {@link #close()} can come from
 * another thread while a call runs; once closed, it never opens a connection again.
 */
final class ReusableConnection implements AutoCloseable {

    /** Work done on the connection. */
    @FunctionalInterface
    interface Call<T> {
        T on(Connection connection) throws SQLException;
    }

    private final SourceConfig config;
    // Volatile so close() can reach a connection a call is blocked on, without waiting for the call.
    private volatile Connection connection;
    private volatile boolean closed;

    ReusableConnection(SourceConfig config) {
        this.config = Objects.requireNonNull(config, "config");
    }

    /**
     * Runs {@code call} on the open connection, opening it first if needed. One call at a time.
     *
     * @throws SQLException if the connection cannot be opened or the call fails; the connection is
     *     then closed, and the next call opens a new one. Always, once {@link #close()} was called.
     */
    synchronized <T> T run(Call<T> call) throws SQLException {
        try {
            if (connection == null) {
                requireOpen();
                connection = PgjdbcConnectionFactory.openPeriodic(config);
                // close() may have run while it was opening, and missed it.
                requireOpen();
            }
            return call.on(connection);
        } catch (SQLException | RuntimeException e) {
            dropConnection(e);
            throw e;
        }
    }

    /** Closes the connection, aborting a call in progress, and refuses every later call. */
    @Override
    public void close() throws SQLException {
        closed = true;
        Connection open = connection;
        if (open != null) {
            open.close();
        }
    }

    private void requireOpen() throws SQLException {
        if (closed) {
            throw new SQLException("Closed");
        }
    }

    private void dropConnection(Exception failure) {
        Connection open = connection;
        connection = null;
        if (open != null) {
            try {
                open.close();
            } catch (SQLException e) {
                failure.addSuppressed(e);
            }
        }
    }
}
