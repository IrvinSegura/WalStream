package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Pattern;

/**
 * Creates the slot together with a snapshot of the published tables, exactly as they were at the
 * point where the slot starts, and reads them: streaming the slot afterwards then gives every
 * later change, with no gap and no overlap.
 *
 * <ol>
 *   <li>A marker slot is created first ({@link SlotManager#markSnapshotPending}), so a crash at
 *       any later point is noticed by the next run.
 *   <li>{@code CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')} on a replication connection
 *       creates the slot, which starts at its consistent point, and exports the snapshot of
 *       that point.
 *   <li>A second, regular connection imports it ({@code SET TRANSACTION SNAPSHOT}) in a
 *       read-only {@code REPEATABLE READ} transaction. The replication connection runs nothing
 *       else, which would end the exported snapshot, and is closed as soon as the import is done:
 *       the transaction keeps the snapshot by itself from then on.
 *   <li>Each table the publication publishes is locked against schema changes ({@code ACCESS
 *       SHARE}) and read through a cursor, as text, the same text {@code pgoutput} would send. A
 *       publication's column lists and row filters are honored, as are stored generated columns
 *       when it publishes them (PostgreSQL 18). With more than one reader, the copy exports its
 *       snapshot ({@code pg_export_snapshot()}) and the other readers, each a connection of its
 *       own, import it and lock the tables too; each reader then reads whole tables, the next one
 *       not yet taken, so the largest table still takes as long as it alone does.
 *   <li>Once the handler says every row is safely delivered, the marker is dropped.
 * </ol>
 *
 * <p>The snapshot is only taken when the slot does not exist yet, or when the marker says the last
 * attempt did not finish; that attempt's slot is then dropped and everything starts over. A failed
 * or stopped attempt drops its slot at once, so it does not retain WAL, and keeps the marker. Two
 * processes never take the snapshot of the same slot at once: the second one fails.
 *
 * <p>While the snapshot runs the slot retains WAL for every change made meanwhile, and the copy's
 * transaction stays open. Writes to the tables go on, but DDL and {@code TRUNCATE} wait for the
 * snapshot to end, and while one waits PostgreSQL queues every later query on that table behind
 * it: schema migrations should set a {@code lock_timeout} during a snapshot.
 *
 * <p>Rows are read with row security off: a table with row-level security policies the role does
 * not bypass fails the snapshot, rather than losing the rows {@code pgoutput} would still send.
 */
public final class InitialSnapshot {

    /** Receives the snapshot, on the thread that called {@link #takeIfNeeded}. */
    public interface Handler {

        /**
         * The slot exists and the snapshot is imported; rows follow.
         *
         * @param consistentPoint where the slot starts: every change before it is in the snapshot,
         *     every change after it is streamed
         * @param takenAt the time of the snapshot, by the server's clock
         */
        void started(Lsn consistentPoint, Instant takenAt);

        /**
         * One row of {@code schema}'s table, as text, one value per column ({@code null} for SQL
         * {@code NULL}).
         *
         * @return false to stop: the snapshot is abandoned
         */
        boolean row(TableSchema schema, List<String> values) throws InterruptedException;

        /**
         * Every row was handed over. Returns once they are all delivered: the snapshot only counts
         * as done after that.
         *
         * @return false if they could not all be delivered (a stop): the snapshot is abandoned
         */
        boolean finished() throws InterruptedException;
    }

    /** What {@link #takeIfNeeded} did. */
    public enum Outcome {
        /** The slot was created and every row delivered. */
        TAKEN,
        /** The slot already existed with no unfinished snapshot: there was nothing to do. */
        NOT_NEEDED,
        /** The handler asked to stop; the next run starts the snapshot over. */
        STOPPED
    }

    // Rows fetched per round trip: the cursor never holds more than this in memory.
    private static final int FETCH_SIZE = 1_000;
    private static final Duration SLOT_RELEASE_TIMEOUT = Duration.ofSeconds(5);
    private static final int TRANSACTION_TIMEOUT_MIN_VERSION = 17;
    private static final int IDLE_SESSION_TIMEOUT_MIN_VERSION = 14;
    // The first key of WalStream's advisory locks ("WALS"); the second is the slot name's hash.
    private static final int ADVISORY_LOCK_SPACE = 0x57414C53;
    // Such as 00000003-00000002-1: hex digits and dashes, nothing that could end a literal.
    private static final Pattern SNAPSHOT_NAME = Pattern.compile("[0-9A-Fa-f]+(-[0-9A-Fa-f]+)+");
    // Rows the readers may have handed over and the handler not yet taken.
    private static final int HANDOFF_CAPACITY = FETCH_SIZE;
    // How long a stopped reader may take to notice; aborting its connection ends any wait on the server.
    private static final Duration READER_STOP_TIMEOUT = Duration.ofSeconds(10);

    private final SourceConfig config;
    private final int readers;

    /** Reads the tables one after another, on a single connection. */
    public InitialSnapshot(SourceConfig config) {
        this(config, 1);
    }

    /**
     * @param readers how many connections read the tables at once, each a whole table at a time,
     *     all in the same snapshot
     */
    public InitialSnapshot(SourceConfig config, int readers) {
        this.config = Objects.requireNonNull(config, "config");
        if (readers < 1) {
            throw new IllegalArgumentException("At least 1 reader, got " + readers);
        }
        this.readers = readers;
    }

    /**
     * Takes the snapshot if the slot does not exist yet or the last one did not finish.
     *
     * @throws ReplicationSetupException if the publication does not exist, the slot
     *     of an unfinished snapshot is in use, or another process is taking the snapshot
     */
    public Outcome takeIfNeeded(Handler handler) throws SQLException, InterruptedException {
        Objects.requireNonNull(handler, "handler");
        // Held open, with the lock, until the snapshot ends. Pinned to pg_catalog so a planted
        // operator cannot capture its varchar-bound catalog and slot queries.
        try (Connection guard = PgjdbcConnectionFactory.openRegular(config)) {
            // Checked again inside the snapshot; checking now leaves no slot behind when refused.
            PublishedTables.list(guard, config.publication());
            lockOut(guard);
            SlotManager slots = new SlotManager(guard);
            boolean pending = slots.snapshotPending(config.slot());
            boolean exists = slots.findSlot(config.slot()).isPresent();
            if (!pending && exists) {
                return Outcome.NOT_NEEDED;
            }
            if (pending && exists) {
                slots.dropSlot(config.slot()); // an earlier attempt's: its snapshot is gone
            }
            slots.markSnapshotPending(config.slot());
            if (!take(handler, slots)) {
                return Outcome.STOPPED;
            }
            slots.clearSnapshotPending(config.slot());
            return Outcome.TAKEN;
        }
    }

    /**
     * Fails if an initial snapshot of the slot was started and never finished: streaming the slot
     * would skip the rows it did not deliver.
     *
     * @throws ReplicationSetupException if one is pending
     */
    public void requireNotPending() throws SQLException {
        try (Connection connection = PgjdbcConnectionFactory.openRegular(config)) {
            if (new SlotManager(connection).snapshotPending(config.slot())) {
                throw new ReplicationSetupException("The initial snapshot of slot " + config.slot()
                        + " did not finish, so streaming it would miss rows. Run again with the initial"
                        + " snapshot on, which starts it over, or drop both slot " + config.slot() + " and slot "
                        + SlotManager.snapshotMarker(config.slot()) + ".");
            }
        }
    }

    // Keeps a second process off this slot's snapshot until the guard connection closes: it would
    // drop the slot this one is reading, as if abandoned (the slot is idle while tables are read).
    private void lockOut(Connection guard) throws SQLException {
        if (guard.getMetaData().getDatabaseMajorVersion() >= IDLE_SESSION_TIMEOUT_MIN_VERSION) {
            try (Statement statement = guard.createStatement()) {
                statement.execute("SET idle_session_timeout = 0"); // idle while the tables are read
            }
        }
        try (PreparedStatement statement = guard.prepareStatement("SELECT pg_try_advisory_lock(?, ?)")) {
            statement.setInt(1, ADVISORY_LOCK_SPACE);
            statement.setInt(2, config.slot().hashCode());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) {
                    throw new ReplicationSetupException("Another process is taking the initial snapshot of slot "
                            + config.slot() + "; wait for it to finish");
                }
            }
        }
    }

    // True once every row is delivered; false if the handler stopped it.
    private boolean take(Handler handler, SlotManager slots) throws SQLException, InterruptedException {
        boolean completed = false;
        boolean created = false;
        try (Connection replication = PgjdbcConnectionFactory.openReplication(config)) {
            ExportedSnapshot exported = createSlot(replication);
            created = true;
            completed = importAndRead(replication, exported, handler);
        } finally {
            // Only once the replication connection is closed: until then it may hold the slot.
            if (created && !completed) {
                dropAbandonedSlot(slots);
            }
        }
        return completed;
    }

    // Imports the snapshot, closes the replication connection and reads every published table.
    private boolean importAndRead(Connection replication, ExportedSnapshot exported, Handler handler)
            throws SQLException, InterruptedException {
        try (Connection copy = openInSnapshot(exported.name())) {
            replication.close();
            List<PublishedTables.Table> listed = PublishedTables.list(copy, config.publication());
            List<TableId> published = listed.stream().map(PublishedTables.Table::id).toList();
            lock(copy, published);
            List<PublishedTables.Readable> tables = new ArrayList<>();
            for (PublishedTables.Table table : listed) {
                tables.add(PublishedTables.describe(copy, table));
            }
            handler.started(exported.consistentPoint(), now(copy));
            int count = Math.min(readers, tables.size());
            if (!(count > 1 ? readInParallel(copy, published, tables, handler, count) : readAll(copy, tables, handler))) {
                return false;
            }
            copy.commit();
            return handler.finished();
        }
    }

    // Settings for the copy's transaction only (SET LOCAL).
    private static void configure(Connection copy) throws SQLException {
        try (Statement statement = copy.createStatement()) {
            // Fail on row-level security rather than read fewer rows than pgoutput sends, and run
            // nothing the tables' owners wrote (policies, or functions found through search_path).
            statement.execute("SET LOCAL row_security = off");
            statement.execute("SET LOCAL search_path = pg_catalog, pg_temp");
            // The transaction stays open, often idle while sinks catch up, for as long as the copy
            // takes: the server's limits on either would abandon it.
            statement.execute("SET LOCAL statement_timeout = 0");
            statement.execute("SET LOCAL idle_in_transaction_session_timeout = 0");
            if (copy.getMetaData().getDatabaseMajorVersion() >= TRANSACTION_TIMEOUT_MIN_VERSION) {
                statement.execute("SET LOCAL transaction_timeout = 0");
            }
            statement.execute(SnapshotLocks.setLockTimeout());
        }
    }

    private ExportedSnapshot createSlot(Connection replication) throws SQLException {
        boolean newSyntax = PublishedTables.filtersSupported(replication);
        // The slot name was checked when the config was built: lowercase letters, digits and '_'.
        String sql = "CREATE_REPLICATION_SLOT " + config.slot() + " LOGICAL " + SlotManager.PLUGIN
                + (newSyntax ? " (SNAPSHOT 'export')" : " EXPORT_SNAPSHOT");
        try (Statement statement = replication.createStatement(); ResultSet result = statement.executeQuery(sql)) {
            if (!result.next()) {
                throw new SQLException("CREATE_REPLICATION_SLOT returned no row");
            }
            Lsn consistentPoint = Lsn.parse(result.getString("consistent_point"));
            String name = result.getString("snapshot_name");
            if (name == null || !SNAPSHOT_NAME.matcher(name).matches()) {
                throw new SQLException("Unexpected exported snapshot name: " + name);
            }
            return new ExportedSnapshot(consistentPoint, name);
        } catch (SQLException e) {
            if (SlotManager.DUPLICATE_OBJECT.equals(e.getSQLState())) {
                throw new ReplicationSetupException("Slot " + config.slot()
                        + " was created by someone else while the initial snapshot was starting", e);
            }
            throw e;
        }
    }

    private static boolean readAll(Connection copy, List<PublishedTables.Readable> tables, Handler handler)
            throws SQLException, InterruptedException {
        for (PublishedTables.Readable table : tables) {
            if (!readTable(copy, table, handler::row)) {
                return false;
            }
        }
        return true;
    }

    // Each reader takes the next table no reader has taken; the rows reach the handler on this
    // thread, through a bounded queue, interleaved across tables. The copy reads too.
    private boolean readInParallel(Connection copy, List<TableId> published, List<PublishedTables.Readable> tables,
            Handler handler, int count) throws SQLException, InterruptedException {
        String snapshot = exportSnapshot(copy);
        List<Connection> connections = new ArrayList<>(List.of(copy));
        List<Thread> threads = new ArrayList<>();
        BlockingQueue<Handed> handed = new ArrayBlockingQueue<>(HANDOFF_CAPACITY);
        Queue<PublishedTables.Readable> unread = new ConcurrentLinkedQueue<>(tables);
        boolean completed = false;
        try {
            for (int i = 1; i < count; i++) {
                connections.add(importSnapshot(snapshot, published));
            }
            for (Connection connection : connections) {
                threads.add(Thread.ofPlatform().name("walstream-snapshot-reader-" + threads.size()).daemon()
                        .start(() -> read(connection, unread, handed)));
            }
            int running = threads.size();
            while (running > 0) {
                switch (handed.take()) {
                    case Handed.Row row -> {
                        if (!handler.row(row.schema(), row.values())) {
                            return false;
                        }
                    }
                    case Handed.Done _ -> running--;
                    case Handed.Failed failed -> throw rethrow(failed.cause());
                }
            }
            completed = true;
            return true;
        } finally {
            stopReaders(threads, connections, completed);
        }
    }

    // One reader's loop, on a thread of its own.
    private static void read(Connection connection, Queue<PublishedTables.Readable> unread,
            BlockingQueue<Handed> handed) {
        try {
            for (PublishedTables.Readable table = unread.poll(); table != null; table = unread.poll()) {
                readTable(connection, table, (schema, values) -> {
                    handed.put(new Handed.Row(schema, values));
                    return true;
                });
            }
            handed.put(new Handed.Done());
        } catch (InterruptedException e) {
            // Stopped: nobody takes from the queue any more.
        } catch (SQLException | RuntimeException e) {
            try {
                handed.put(new Handed.Failed(e));
            } catch (InterruptedException stopped) {
                // Stopped meanwhile: the failure no longer matters.
            }
        }
    }

    // Every reader's connection but the copy is closed here; the copy is the caller's to close.
    private static void stopReaders(List<Thread> threads, List<Connection> connections, boolean completed) {
        if (!completed) {
            threads.forEach(Thread::interrupt);
            // A reader waiting on the server ignores an interrupt; aborting its connection ends the wait.
            for (Connection connection : connections) {
                try {
                    connection.abort(Runnable::run);
                } catch (SQLException e) {
                    // Closing anyway.
                }
            }
        }
        boolean interrupted = false;
        long deadline = System.nanoTime() + READER_STOP_TIMEOUT.toNanos();
        for (Thread thread : threads) {
            try {
                thread.join(Duration.ofNanos(Math.max(1, deadline - System.nanoTime())));
            } catch (InterruptedException e) {
                interrupted = true; // the connections are closed all the same
            }
        }
        for (Connection connection : connections.subList(1, connections.size())) {
            try {
                connection.close();
            } catch (SQLException e) {
                // Its transaction only read; nothing is lost.
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static SQLException rethrow(Exception cause) {
        if (cause instanceof RuntimeException e) {
            throw e;
        }
        SQLException e = (SQLException) cause;
        return new SQLException("A snapshot reader failed: " + e.getMessage(), e.getSQLState(), e);
    }

    // Valid while the copy's transaction stays open.
    private static String exportSnapshot(Connection copy) throws SQLException {
        try (Statement statement = copy.createStatement();
                ResultSet result = statement.executeQuery("SELECT pg_export_snapshot()")) {
            result.next();
            String name = result.getString(1);
            if (name == null || !SNAPSHOT_NAME.matcher(name).matches()) {
                throw new SQLException("Unexpected exported snapshot name: " + name);
            }
            return name;
        }
    }

    // Another reader in the copy's snapshot. It locks the tables too: its first read of a table
    // would otherwise queue behind a schema change that waits for the copy, which waits for it.
    private Connection importSnapshot(String snapshot, List<TableId> tables) throws SQLException {
        Connection reader = openInSnapshot(snapshot);
        try {
            lock(reader, tables);
            return reader;
        } catch (SQLException | RuntimeException e) {
            closeAfter(reader, e);
            throw e;
        }
    }

    // A read-only REPEATABLE READ transaction in the exported snapshot, configured (configure()).
    private Connection openInSnapshot(String snapshot) throws SQLException {
        Connection connection = PgjdbcConnectionFactory.openTextOnly(config);
        try {
            connection.setAutoCommit(false);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setReadOnly(true);
            try (Statement statement = connection.createStatement()) {
                // Must be the transaction's first statement; a name cannot be a bind parameter.
                statement.execute("SET TRANSACTION SNAPSHOT '" + snapshot + "'");
            }
            configure(connection);
            return connection;
        } catch (SQLException | RuntimeException e) {
            closeAfter(connection, e);
            throw e;
        }
    }

    private static void closeAfter(Connection connection, Exception failure) {
        try {
            connection.close();
        } catch (SQLException closing) {
            failure.addSuppressed(closing);
        }
    }

    // What a reader hands over to the handler's thread.
    private sealed interface Handed {

        record Row(TableSchema schema, List<String> values) implements Handed {}

        record Done() implements Handed {}

        record Failed(Exception cause) implements Handed {}
    }

    // Where a reader puts each row it reads; false to stop.
    @FunctionalInterface
    private interface RowSink {

        boolean row(TableSchema schema, List<String> values) throws InterruptedException;
    }

    // Keeps the columns from changing while they are read. Writes are not blocked.
    private static void lock(Connection copy, List<TableId> tables) throws SQLException {
        if (tables.isEmpty()) {
            return;
        }
        SnapshotLocks.execute(copy, SnapshotLocks.lockStatement(tables), "the published tables",
                "so the initial snapshot did not start; run again");
    }

    private static Instant now(Connection copy) throws SQLException {
        try (Statement statement = copy.createStatement(); ResultSet result = statement.executeQuery("SELECT now()")) {
            result.next();
            Timestamp time = result.getTimestamp(1);
            return time.toInstant();
        }
    }

    // False if the handler stopped.
    private static boolean readTable(Connection copy, PublishedTables.Readable table, RowSink handler)
            throws SQLException, InterruptedException {
        TableSchema schema = table.schema();
        List<ColumnSchema> columns = schema.columns();
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            // No cast: the connection reads text, each type's output function, as pgoutput sends.
            // A cast to text could run a function the type's owner wrote.
            Identifiers.appendQuoted(sql, columns.get(i).name());
        }
        // A partitioned table's rows are in its partitions. Any other table's children are
        // published, and read, as tables of their own.
        Identifiers.appendTable(sql.append(table.partitioned() ? " FROM " : " FROM ONLY "), schema.table());
        // The stream sends only the rows the publication's filter accepts; so does the snapshot.
        table.rowFilter().ifPresent(filter -> sql.append(" WHERE (").append(filter).append(')'));
        try (Statement statement = copy.createStatement()) {
            statement.setFetchSize(FETCH_SIZE);
            try (ResultSet result = statement.executeQuery(sql.toString())) {
                while (result.next()) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("Initial snapshot interrupted");
                    }
                    String[] values = new String[columns.size()];
                    for (int i = 0; i < values.length; i++) {
                        values[i] = result.getString(i + 1);
                    }
                    if (!handler.row(schema, Arrays.asList(values))) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    // Best effort, and never masks the failure that abandoned the snapshot: an abandoned slot
    // retains WAL until dropped, and the next run drops it anyway, as the marker stays.
    private void dropAbandonedSlot(SlotManager slots) {
        try {
            slots.dropSlotOnceReleased(config.slot(), SLOT_RELEASE_TIMEOUT);
        } catch (SQLException | RuntimeException e) {
            // The next run drops it before starting over.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record ExportedSnapshot(Lsn consistentPoint, String name) {}
}
