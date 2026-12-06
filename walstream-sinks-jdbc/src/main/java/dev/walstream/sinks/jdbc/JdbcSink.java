package dev.walstream.sinks.jdbc;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.postgres.PostgresUrl;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.regex.Pattern;
import org.postgresql.PGProperty;

/**
 * Inserts each change event as a row of a PostgreSQL table, exactly once.
 *
 * <p>The events of a delivery and the id of its last event are written in one transaction of the
 * destination database. Each delivery first locks the sink's row of the offsets table and skips
 * the events at or before its offset, so a replay, a retry or a second instance writing as the
 * same sink never inserts an event twice. That needs the events in commit order, so the sink
 * takes one partition only. The design is in ADR-0014.
 *
 * <p>The tables are created if missing (their schema must exist):
 *
 * <pre>
 * events (sink text, commit_lsn pg_lsn, event_index integer, op text, table_name text,
 *         committed_at timestamptz, event json, PRIMARY KEY (sink, commit_lsn, event_index))
 * offsets (sink text PRIMARY KEY, commit_lsn pg_lsn, event_index integer, updated_at timestamptz)
 * </pre>
 *
 * <p>{@code event} is {@code json}, not {@code jsonb}: a source {@code json} value may hold what
 * {@code jsonb} rejects (an escaped NUL character, numbers beyond {@code numeric}), and one such
 * event would stop the sink on every run.
 *
 * <p>A lost connection is closed; the next delivery opens a new one. Thread-safe: deliveries take
 * turns.
 */
public final class JdbcSink implements GroupCommitSink {

    /** Where events go when no table is given. */
    public static final TableId DEFAULT_EVENTS_TABLE = new TableId("public", "walstream_events");
    /** Where offsets go when no table is given. */
    public static final TableId DEFAULT_OFFSETS_TABLE = new TableId("public", "walstream_offsets");

    /** How a failed statement is handled. */
    enum FailureKind {
        /** The connection is gone: drop it and retry on a new one. */
        CONNECTION_LOST,
        /** May go away by itself on the same connection: retry. */
        TRANSIENT,
        /** The batch itself is at fault (a value, a constraint): dead-letter it, if allowed. */
        BATCH,
        /** Nothing will be delivered until someone fixes the destination: stop the stream. */
        DESTINATION
    }

    // Rows per JDBC batch: bounds the driver's memory for a large transaction, which still
    // commits once.
    static final int MAX_ROWS_PER_JDBC_BATCH = 1_000;

    // Schema and table names are always quoted; this only keeps out control characters and
    // overlong names.
    private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("[^\\p{Cntrl}]{1,63}");
    // The socket outlives the server's own timeouts, so a slow statement fails cleanly (55P03,
    // 57014) on a connection that stays usable, instead of the socket being cut.
    private static final int SOCKET_TIMEOUT_MARGIN_SECONDS = 10;

    private final String name;
    private final String jdbcUrl;
    private final Properties properties;
    private final long timeoutMillis;
    private final String insertEventSql;
    private final String lockOffsetSql;
    private final String createOffsetSql;
    private final String saveOffsetSql;
    // Guarded by this; null after a lost connection, until the next delivery reopens it.
    private Connection connection;

    private JdbcSink(String name, String jdbcUrl, Properties properties, Duration timeout, TableId events,
            TableId offsets) {
        this.name = name;
        this.jdbcUrl = jdbcUrl;
        this.properties = properties;
        this.timeoutMillis = Math.max(1, timeout.toMillis());
        String eventsTable = quoted(events);
        String offsetsTable = quoted(offsets);
        insertEventSql = "INSERT INTO " + eventsTable + " (sink, commit_lsn, event_index, op, table_name, committed_at,"
                + " event) VALUES (?, ?::pg_lsn, ?, ?, ?, ?, ?::json)";
        lockOffsetSql = "SELECT commit_lsn::text, event_index FROM " + offsetsTable + " WHERE sink = ? FOR UPDATE";
        createOffsetSql = "INSERT INTO " + offsetsTable + " (sink, commit_lsn, event_index) VALUES (?, '0/0', -1)"
                + " ON CONFLICT (sink) DO NOTHING";
        saveOffsetSql = "UPDATE " + offsetsTable + " SET commit_lsn = ?::pg_lsn, event_index = ?, updated_at = now()"
                + " WHERE sink = ?";
    }

    /**
     * Connects to the destination and creates the tables if they are missing.
     *
     * @param name the sink's name, also its row in the offsets table
     * @param jdbcUrl {@code jdbc:postgresql://host:port/database}, without a password
     * @param user the user, or null to take it from the URL
     * @param password the password, or null for none; read from the environment by the caller
     * @param events where the events go
     * @param offsets where the sink's offset goes
     * @param timeout how long connecting, waiting for the offsets row's lock, and each statement
     *     may take
     * @throws IllegalArgumentException if the URL is not a PostgreSQL one, holds a password or
     *     sets {@code logServerErrorDetail}, or a table name is not usable
     * @throws SQLException if the destination cannot be reached or the tables not created
     */
    public static JdbcSink open(String name, String jdbcUrl, String user, char[] password, TableId events,
            TableId offsets, Duration timeout) throws SQLException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(events, "events");
        Objects.requireNonNull(offsets, "offsets");
        Objects.requireNonNull(timeout, "timeout");
        requireUsableUrl(jdbcUrl);
        requireUsableName(events);
        requireUsableName(offsets);
        if (events.equals(offsets)) {
            throw new IllegalArgumentException("The events and offsets tables must differ, both are " + events);
        }
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("The timeout must be positive, got " + timeout);
        }
        Properties properties = new Properties();
        if (user != null) {
            PGProperty.USER.set(properties, user);
        }
        if (password != null) {
            PGProperty.PASSWORD.set(properties, new String(password));
        }
        int seconds = (int) Math.max(1, Math.min(Integer.MAX_VALUE - SOCKET_TIMEOUT_MARGIN_SECONDS,
                timeout.toSeconds()));
        PGProperty.CONNECT_TIMEOUT.set(properties, seconds);
        PGProperty.SOCKET_TIMEOUT.set(properties, seconds + SOCKET_TIMEOUT_MARGIN_SECONDS);
        PGProperty.APPLICATION_NAME.set(properties, "walstream-sink-" + name);
        // One multi-row INSERT per batch instead of one statement per event.
        PGProperty.REWRITE_BATCHED_INSERTS.set(properties, true);
        // Otherwise a failed INSERT's message quotes its parameters, which are row data, into
        // logs and the dead letter queue.
        PGProperty.LOG_SERVER_ERROR_DETAIL.set(properties, false);
        JdbcSink sink = new JdbcSink(name, jdbcUrl, properties, timeout, events, offsets);
        synchronized (sink) {
            sink.connection = sink.connect();
            try {
                sink.createTables(events, offsets);
            } catch (SQLException | RuntimeException e) {
                sink.closeConnection(e);
                throw e;
            }
        }
        return sink;
    }

    /**
     * Checks that {@code jdbcUrl} follows the rules of every PostgreSQL URL ({@link PostgresUrl})
     * and does not set {@code logServerErrorDetail}, which would win over the sink's own setting
     * and put row data in error messages.
     *
     * @throws IllegalArgumentException if it does not
     */
    public static void requireUsableUrl(String jdbcUrl) {
        PostgresUrl.requireUsable(jdbcUrl);
        if (jdbcUrl.toLowerCase(Locale.ROOT).contains("logservererrordetail=")) {
            throw new IllegalArgumentException("Do not set logServerErrorDetail in the JDBC URL; the sink turns it off");
        }
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        write(List.of(batch));
    }

    @Override
    public void deliverGroup(List<TransactionBatch> batches) throws SinkException {
        write(batches);
    }

    /** This sink's offset: the id of the last event the destination holds; empty if none. */
    public synchronized Optional<EventId> offset() throws SQLException {
        Connection current = connection();
        try {
            Optional<EventId> offset = lockedOffset(current);
            current.commit();
            return offset;
        } catch (SQLException e) {
            rollbackAfter(current, e);
            if (failureKind(e) == FailureKind.CONNECTION_LOST) {
                closeConnection(e);
            }
            throw e;
        } catch (RuntimeException e) {
            rollbackAfter(current, e);
            throw e;
        }
    }

    @Override
    public synchronized void close() throws SinkException {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException e) {
            throw new SinkException("Cannot close the connection of sink " + name + ": " + e.getMessage(), e);
        } finally {
            connection = null;
        }
    }

    private synchronized void write(List<TransactionBatch> batches) throws SinkException {
        Connection current;
        try {
            current = connection();
        } catch (SQLException e) {
            throw failure("Cannot connect to the destination of sink " + name, e);
        }
        try {
            Optional<EventId> offset = lockedOffset(current);
            EventId last = insertAfter(current, batches, offset);
            if (last == null) {
                // All of it was already there: a replay.
                current.rollback();
                return;
            }
            try (PreparedStatement statement = current.prepareStatement(saveOffsetSql)) {
                statement.setString(1, last.commitLsn().toString());
                statement.setInt(2, last.index());
                statement.setString(3, name);
                statement.executeUpdate();
            }
            current.commit();
        } catch (SQLException e) {
            rollbackAfter(current, e);
            throw failure("Sink " + name + " could not write " + count(batches) + " events", e);
        } catch (SinkException | RuntimeException e) {
            // Never leave the transaction open: it holds the offsets row's lock.
            rollbackAfter(current, e);
            throw e;
        }
    }

    // Inserts the events after `offset`, in order; the last one inserted, or null if none was.
    private EventId insertAfter(Connection current, List<TransactionBatch> batches, Optional<EventId> offset)
            throws SQLException, SinkException {
        EventId previous = null;
        EventId last = null;
        int pending = 0;
        try (PreparedStatement statement = current.prepareStatement(insertEventSql)) {
            for (TransactionBatch batch : batches) {
                Timestamp committed = Timestamp.from(batch.commitTime());
                for (ChangeEvent event : batch.events()) {
                    // Checked before skipping: an event behind one already seen would otherwise be
                    // dropped silently when it also lies behind the offset.
                    if (previous != null && event.id().compareTo(previous) <= 0) {
                        throw SinkException.fatal("Sink " + name + " got event " + event.id() + " after " + previous
                                + ": it needs events in commit order, so it takes one partition only", null);
                    }
                    previous = event.id();
                    if (offset.isPresent() && event.id().compareTo(offset.get()) <= 0) {
                        continue;
                    }
                    statement.setString(1, name);
                    statement.setString(2, event.id().commitLsn().toString());
                    statement.setInt(3, event.id().index());
                    statement.setString(4, event.operation().code());
                    statement.setString(5, event.source().table().toString());
                    statement.setTimestamp(6, committed);
                    statement.setString(7, json(event));
                    statement.addBatch();
                    last = event.id();
                    if (++pending == MAX_ROWS_PER_JDBC_BATCH) {
                        statement.executeBatch();
                        pending = 0;
                    }
                }
            }
            if (pending > 0) {
                statement.executeBatch();
            }
        }
        return last;
    }

    private String json(ChangeEvent event) throws SinkException {
        StringWriter json = new StringWriter();
        try {
            ChangeEventJson.write(event, json);
        } catch (IllegalArgumentException e) {
            // A json column value that is not valid JSON: the same on every attempt.
            throw new SinkException("Sink " + name + " could not write event " + event.id() + ": " + e.getMessage(), e);
        }
        return json.toString();
    }

    // Locks this sink's offsets row, creating it first if missing; its offset, empty before the
    // first event.
    private Optional<EventId> lockedOffset(Connection current) throws SQLException {
        for (int attempt = 0; attempt < 2; attempt++) {
            try (PreparedStatement statement = current.prepareStatement(lockOffsetSql)) {
                statement.setString(1, name);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        int index = result.getInt(2);
                        return index < 0 ? Optional.empty()
                                : Optional.of(new EventId(Lsn.parse(result.getString(1)), index));
                    }
                }
            }
            try (PreparedStatement statement = current.prepareStatement(createOffsetSql)) {
                statement.setString(1, name);
                statement.executeUpdate();
            }
        }
        throw new SQLException("The offsets row of sink " + name + " vanished as it was created");
    }

    private void createTables(TableId events, TableId offsets) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS " + quoted(events) + " (sink text NOT NULL,"
                    + " commit_lsn pg_lsn NOT NULL, event_index integer NOT NULL, op text NOT NULL,"
                    + " table_name text NOT NULL, committed_at timestamptz NOT NULL, event json NOT NULL,"
                    + " PRIMARY KEY (sink, commit_lsn, event_index))");
            statement.execute("CREATE TABLE IF NOT EXISTS " + quoted(offsets) + " (sink text PRIMARY KEY,"
                    + " commit_lsn pg_lsn NOT NULL, event_index integer NOT NULL,"
                    + " updated_at timestamptz NOT NULL DEFAULT now())");
            connection.commit();
        } catch (SQLException | RuntimeException e) {
            rollbackAfter(connection, e);
            throw e;
        }
    }

    private Connection connection() throws SQLException {
        if (connection == null) {
            connection = connect();
        }
        return connection;
    }

    private Connection connect() throws SQLException {
        Connection opened = DriverManager.getConnection(jdbcUrl, properties);
        try {
            try (Statement statement = opened.createStatement()) {
                // The server gives up on a held lock or a slow statement by itself (55P03, 57014),
                // rather than the socket timeout cutting the connection and leaving the backend
                // queued on the lock.
                statement.execute("SET lock_timeout = " + timeoutMillis);
                statement.execute("SET statement_timeout = " + timeoutMillis);
            }
            opened.setAutoCommit(false);
            // Read committed is enough: the lock on the offsets row serializes the writers.
            opened.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            return opened;
        } catch (SQLException | RuntimeException e) {
            try {
                opened.close();
            } catch (SQLException closing) {
                e.addSuppressed(closing);
            }
            throw e;
        }
    }

    private SinkException failure(String what, SQLException e) {
        String state = e.getSQLState() == null ? "" : e.getSQLState();
        String message = what + ": " + e.getMessage() + (state.isEmpty() ? "" : " (SQLState " + state + ")");
        FailureKind failureKind = failureKind(e);
        if (failureKind == FailureKind.CONNECTION_LOST) {
            closeConnection(e);
        }
        return switch (failureKind) {
            case CONNECTION_LOST, TRANSIENT -> SinkException.retryable(message, e);
            case BATCH -> new SinkException(message, e);
            case DESTINATION -> SinkException.fatal(message, e);
        };
    }

    /**
     * Sorts a failure by its SQLState. Only data and constraint errors (classes 22 and 23) are the
     * batch's own: dead-lettering anything else, such as a revoked privilege or a dropped table,
     * would move the offset past batches the destination never got.
     */
    static FailureKind failureKind(SQLException e) {
        String state = e.getSQLState() == null ? "" : e.getSQLState();
        // 25006: the destination became a standby after a failover; a new connection may reach
        // the new primary.
        if (state.startsWith("08") || state.startsWith("57P") || state.equals("25006")) {
            return FailureKind.CONNECTION_LOST;
        }
        // Serialization failure and deadlock, insufficient resources, lock or statement timeout.
        if (e instanceof SQLTransientException || state.startsWith("40") || state.startsWith("53")
                || state.equals("55P03") || state.equals("57014")) {
            return FailureKind.TRANSIENT;
        }
        if (state.startsWith("22") || state.startsWith("23")) {
            return FailureKind.BATCH;
        }
        return FailureKind.DESTINATION;
    }

    private void closeConnection(Exception failure) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException e) {
            failure.addSuppressed(e);
        } finally {
            connection = null;
        }
    }

    private static void rollbackAfter(Connection current, Exception failure) {
        try {
            if (!current.isClosed()) {
                current.rollback();
            }
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
    }

    private static int count(List<TransactionBatch> batches) {
        return batches.stream().mapToInt(batch -> batch.events().size()).sum();
    }

    private static void requireUsableName(TableId table) {
        if (!IDENTIFIER_PATTERN.matcher(table.schema()).matches() || !IDENTIFIER_PATTERN.matcher(table.name()).matches()) {
            throw new IllegalArgumentException("Not a usable table name: " + table);
        }
    }

    static String quoted(TableId table) {
        return quoted(table.schema()) + "." + quoted(table.name());
    }

    private static String quoted(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }
}
