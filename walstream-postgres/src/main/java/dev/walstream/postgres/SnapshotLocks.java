package dev.walstream.postgres;

import dev.walstream.core.schema.TableId;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

/**
 * The lock that keeps a table's structure still while a snapshot reads it, and how long a
 * snapshot waits for it: long enough for a busy table, short enough that a waiting
 * {@code ALTER TABLE} queued behind it does not hold up every other query of the table for long.
 * Both the initial snapshot and the chunks of a table snapshot take it this way.
 */
final class SnapshotLocks {

    static final Duration LOCK_TIMEOUT = Duration.ofSeconds(10);

    // lock_not_available: the wait passed lock_timeout.
    private static final String LOCK_NOT_AVAILABLE = "55P03";

    private SnapshotLocks() {}

    /** The statement that sets {@link #LOCK_TIMEOUT} for the rest of the transaction. */
    static String setLockTimeout() {
        return "SET LOCAL lock_timeout = " + LOCK_TIMEOUT.toMillis();
    }

    /**
     * {@code LOCK TABLE} for {@code tables}, in {@code ACCESS SHARE} mode: their columns cannot
     * change until the transaction ends, and writes are not blocked.
     */
    static String lockStatement(List<TableId> tables) {
        if (tables.isEmpty()) {
            throw new IllegalArgumentException("No table to lock");
        }
        StringBuilder sql = new StringBuilder("LOCK TABLE ");
        for (int i = 0; i < tables.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            Identifiers.appendTable(sql, tables.get(i));
        }
        return sql.append(" IN ACCESS SHARE MODE").toString();
    }

    /**
     * Runs {@code sql}, which takes the lock after setting {@link #LOCK_TIMEOUT}.
     *
     * @param held what the lock is on, for the message: "table public.orders"
     * @param consequence what the timeout means, for the message: "so its snapshot stopped"
     * @throws ReplicationSetupException if a schema change held the lock past the timeout
     */
    static void execute(Connection connection, String sql, String held, String consequence) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            if (LOCK_NOT_AVAILABLE.equals(e.getSQLState())) {
                throw new ReplicationSetupException("A schema change held " + held + " for more than "
                        + LOCK_TIMEOUT.toSeconds() + " s, " + consequence, e);
            }
            throw e;
        }
    }
}
