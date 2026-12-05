package dev.walstream.postgres;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * The leader lock of the WalStream instances that share a slot: a session-level advisory lock on
 * the source database, keyed by the slot's name (ADR-0015). It lives as long as the connection
 * that took it, so the server releases it when the leader or its connection dies.
 *
 * <p>One connection is kept open, between tries too, with server-side TCP keepalives derived from
 * the check interval, so the server notices a leader whose machine vanished within a few
 * intervals rather than the operating system's two hours. Calls time out after the check
 * interval. Thread-safe; {@link #close()} may come from any thread.
 */
public final class LeaderLock implements AutoCloseable {

    private static final String KEY_PREFIX = "walstream.leader:";
    // Keepalive probes the server sends before it drops a silent client.
    private static final int KEEPALIVE_PROBES = 3;
    private static final String TRY_LOCK_QUERY = "SELECT pg_try_advisory_lock(?), pg_backend_pid()";
    // A session lock is lost only with its session, so a round trip on the same backend proves it held.
    private static final String BACKEND_QUERY = "SELECT pg_backend_pid()";
    // A bigint advisory lock shows in pg_locks as its high half in classid, its low half in objid,
    // and objsubid 1. Every role can read who holds it.
    private static final String HOLDER_QUERY = "SELECT a.usename FROM pg_locks l JOIN pg_stat_activity a"
            + " ON a.pid = l.pid WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1"
            + " AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            + " AND l.classid::bigint = ? AND l.objid::bigint = ?";

    private final SourceConfig config;
    private final Duration checkInterval;
    private final long key;
    // Open between calls; null after a failure, until the next call opens another.
    private volatile Connection connection;
    // The backend holding the lock while this instance leads; 0 otherwise.
    private volatile int holderPid;
    private volatile boolean closed;

    /**
     * @param config the source whose slot the instances share; the lock is taken on its database
     * @param checkInterval how often the caller tries or checks; also each call's timeout
     */
    public LeaderLock(SourceConfig config, Duration checkInterval) {
        this.config = Objects.requireNonNull(config, "config");
        this.checkInterval = Objects.requireNonNull(checkInterval, "checkInterval");
        if (checkInterval.toSeconds() < 1) {
            throw new IllegalArgumentException("The check interval must be at least 1s, got " + checkInterval);
        }
        this.key = key(config.slot());
    }

    /**
     * Takes the lock if no other session holds it. Returns at once either way.
     *
     * @return true if this instance now leads, or already did
     * @throws SQLException if the database cannot be reached; the next call connects again
     */
    public synchronized boolean tryAcquire() throws SQLException {
        if (holderPid != 0) {
            return true;
        }
        Connection open = connection();
        try (PreparedStatement statement = open.prepareStatement(TRY_LOCK_QUERY)) {
            statement.setLong(1, key);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                if (result.getBoolean(1)) {
                    holderPid = result.getInt(2);
                }
            }
        } catch (SQLException | RuntimeException e) {
            drop(e);
            throw e;
        }
        if (holderPid != 0 && closed) {
            // Closed while it was being taken: give it back.
            release();
        }
        return holderPid != 0;
    }

    /**
     * The role of the session that holds the lock, if one does: a standby uses it to tell another
     * WalStream instance from a session of any other role that took the lock first.
     *
     * @throws SQLException if the database cannot be reached; the next call connects again
     */
    public synchronized Optional<String> holderRole() throws SQLException {
        Connection open = connection();
        try (PreparedStatement statement = open.prepareStatement(HOLDER_QUERY)) {
            statement.setLong(1, key >>> Integer.SIZE);
            statement.setLong(2, key & 0xFFFF_FFFFL);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.ofNullable(result.getString(1)) : Optional.empty();
            }
        } catch (SQLException | RuntimeException e) {
            drop(e);
            throw e;
        }
    }

    /**
     * Whether this instance still holds the lock: its session is still the one that took it.
     *
     * @return false if it never took it
     * @throws SQLException if the server cannot be asked; the lock then counts as lost, and its
     *     connection is closed, which releases it if the server still had it
     */
    public synchronized boolean isHeld() throws SQLException {
        if (holderPid == 0) {
            return false;
        }
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(BACKEND_QUERY)) {
            if (result.next() && result.getInt(1) == holderPid) {
                return true;
            }
        } catch (SQLException | RuntimeException e) {
            drop(e);
            throw e;
        }
        drop(null);
        return false;
    }

    /** Gives the lock up, if held, by closing its connection. Safe from any thread. */
    public void release() {
        Connection open = connection;
        connection = null;
        holderPid = 0;
        if (open != null) {
            closeQuietly(open, null);
        }
    }

    /** Releases the lock, aborting a call in progress, and refuses every later call. */
    @Override
    public void close() {
        closed = true;
        release();
    }

    /**
     * The advisory lock key for a slot: the first 8 bytes of a SHA-256 of its name, so every
     * instance derives the same key without asking the server.
     */
    static long key(String slot) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((KEY_PREFIX + slot).getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java platform has SHA-256", e);
        }
    }

    // The open connection, or a new one with the server's keepalives set.
    private Connection connection() throws SQLException {
        if (closed) {
            throw new SQLException("Closed");
        }
        if (connection != null) {
            return connection;
        }
        Connection opened = PgjdbcConnectionFactory.openPeriodic(config, checkInterval);
        long seconds = checkInterval.toSeconds();
        try (Statement statement = opened.createStatement()) {
            statement.execute("SET tcp_keepalives_idle = " + seconds);
            statement.execute("SET tcp_keepalives_interval = " + seconds);
            statement.execute("SET tcp_keepalives_count = " + KEEPALIVE_PROBES);
            // Data the client never acknowledges, such as an answer to a dead client, counts too.
            statement.execute("SET tcp_user_timeout = " + seconds * KEEPALIVE_PROBES * 1000);
        } catch (SQLException | RuntimeException e) {
            closeQuietly(opened, e);
            throw e;
        }
        connection = opened;
        return opened;
    }

    // After a failure: forget the connection and any lock it held.
    private void drop(Exception failure) {
        Connection open = connection;
        connection = null;
        holderPid = 0;
        if (open != null) {
            closeQuietly(open, failure);
        }
    }

    private static void closeQuietly(Connection connection, Exception failure) {
        try {
            connection.close();
        } catch (SQLException e) {
            if (failure != null) {
                failure.addSuppressed(e);
            }
        }
    }
}
