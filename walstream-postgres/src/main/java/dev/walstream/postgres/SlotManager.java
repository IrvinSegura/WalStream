package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Inspects, creates and drops logical replication slots on a regular connection.
 *
 * <p>Creating or dropping a slot needs the {@code REPLICATION} attribute. Every method runs in
 * autocommit mode, as the slot functions require.
 */
public final class SlotManager {

    /** The output plugin WalStream decodes: built into PostgreSQL. */
    public static final String PLUGIN = "pgoutput";

    static final String DUPLICATE_OBJECT = "42710";
    private static final String UNDEFINED_OBJECT = "42704";
    private static final String OBJECT_IN_USE = "55006";
    private static final String PHYSICAL = "physical";
    private static final int MAX_SLOT_NAME = 63;
    private static final String MARKER_SUFFIX = "_snapshot";
    // A long slot name keeps this much of itself in its marker's name, plus a hash of the rest.
    private static final int MARKER_PREFIX = MAX_SLOT_NAME - MARKER_SUFFIX.length() - 9;
    private static final Duration RELEASE_POLL = Duration.ofMillis(100);

    private static final String FIND_SLOT = """
            SELECT slot_name, plugin, slot_type, database, active,
                   restart_lsn::text, confirmed_flush_lsn::text, wal_status,
                   coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint,
                   coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), 0)::bigint
            FROM pg_replication_slots
            WHERE slot_name = ?
            """;

    private final Connection connection;

    public SlotManager(Connection connection) {
        this.connection = Objects.requireNonNull(connection, "connection");
    }

    /** The slot named {@code slot}, if it exists in this cluster (in any database). */
    public Optional<SlotInfo> findSlot(String slot) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(FIND_SLOT)) {
            statement.setString(1, slot);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                return Optional.of(new SlotInfo(
                        rows.getString(1),
                        rows.getString(2),
                        rows.getString(3),
                        rows.getString(4),
                        rows.getBoolean(5),
                        lsnOrZero(rows.getString(6)),
                        lsnOrZero(rows.getString(7)),
                        rows.getString(8),
                        rows.getLong(9),
                        rows.getLong(10)));
            }
        }
    }

    /**
     * Returns the slot, creating it with {@code pgoutput} if it does not exist.
     *
     * <p>A new slot starts at the current end of the WAL: earlier changes are not streamed.
     * Creating one waits until the write transactions open at that moment finish.
     *
     * @throws ReplicationSetupException if a slot with that name exists but is not a logical
     *     {@code pgoutput} slot of this database
     */
    public SlotInfo ensureSlot(String slot) throws SQLException {
        Optional<SlotInfo> existing = findSlot(slot);
        if (existing.isEmpty()) {
            createSlot(slot);
            existing = findSlot(slot);
        }
        SlotInfo info = existing.orElseThrow(
                () -> new ReplicationSetupException("Slot " + slot + " disappeared right after it was created"));
        requireOwnSlot(info);
        return info;
    }

    /**
     * Creates the slot with {@code pgoutput}, starting at the current end of the WAL, unless it
     * exists.
     *
     * @return whether it created it
     * @throws ReplicationSetupException as {@link #ensureSlot}
     */
    public boolean createIfMissing(String slot) throws SQLException {
        boolean missing = findSlot(slot).isEmpty();
        ensureSlot(slot);
        return missing;
    }

    private void createSlot(String slot) throws SQLException {
        try (PreparedStatement statement =
                connection.prepareStatement("SELECT pg_create_logical_replication_slot(?, ?)")) {
            statement.setString(1, slot);
            statement.setString(2, PLUGIN);
            statement.execute();
        } catch (SQLException e) {
            // Another process created it first: the caller validates the existing slot.
            if (!DUPLICATE_OBJECT.equals(e.getSQLState())) {
                throw e;
            }
        }
    }

    /**
     * Drops the slot, so PostgreSQL stops retaining WAL for it. The position is lost.
     *
     * @return false if there was no such slot
     * @throws ReplicationSetupException if the slot is not a logical {@code pgoutput} slot of this
     *     database (it may belong to a replica or another tool), or if a connection is streaming
     *     from it
     */
    public boolean dropSlot(String slot) throws SQLException {
        Optional<SlotInfo> existing = findSlot(slot);
        if (existing.isEmpty()) {
            return false;
        }
        requireOwnSlot(existing.get());
        try {
            return drop(slot);
        } catch (SQLException e) {
            if (OBJECT_IN_USE.equals(e.getSQLState())) {
                throw new ReplicationSetupException(
                        "Slot " + slot + " is in use; stop the process streaming from it first", e);
            }
            throw e;
        }
    }

    /**
     * Like {@link #dropSlot}, but waits up to {@code timeout} for a connection that just closed to
     * release the slot: the server notices the close a moment later.
     *
     * @return false if there was no such slot
     */
    boolean dropSlotOnceReleased(String slot, Duration timeout) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            try {
                return dropSlot(slot);
            } catch (ReplicationSetupException e) {
                boolean inUse = e.getCause() instanceof SQLException cause
                        && OBJECT_IN_USE.equals(cause.getSQLState());
                if (!inUse || System.nanoTime() - deadline >= 0) {
                    throw e;
                }
                Thread.sleep(RELEASE_POLL);
            }
        }
    }

    /**
     * The name of the slot that marks {@code slot}'s initial snapshot as unfinished:
     * {@code <slot>_snapshot}. A slot name too long for that to fit PostgreSQL's 63 characters keeps
     * its start and a hash of the whole name instead, so two long names never share a marker.
     */
    public static String snapshotMarker(String slot) {
        if (slot.length() + MARKER_SUFFIX.length() <= MAX_SLOT_NAME) {
            return slot + MARKER_SUFFIX;
        }
        return slot.substring(0, MARKER_PREFIX) + "_" + "%08x".formatted(slot.hashCode()) + MARKER_SUFFIX;
    }

    /**
     * Whether the initial snapshot of {@code slot} was started and never finished: its marker slot
     * exists.
     *
     * @throws ReplicationSetupException if a slot with the marker's name exists but is not a marker:
     *     it streams, or retains WAL, like a replica's would
     */
    public boolean snapshotPending(String slot) throws SQLException {
        Optional<SlotInfo> found = findSlot(snapshotMarker(slot));
        if (found.isEmpty()) {
            return false;
        }
        SlotInfo marker = found.get();
        if (!PHYSICAL.equals(marker.type()) || marker.active() || !Lsn.ZERO.equals(marker.restartLsn())) {
            throw new ReplicationSetupException("Slot " + marker.name() + " is not the marker of slot " + slot
                    + "'s initial snapshot: it is a " + marker.type() + " slot that "
                    + (marker.active() ? "is in use" : "retains WAL")
                    + ", so it belongs to something else; use another slot name");
        }
        return true;
    }

    /**
     * Marks the initial snapshot of {@code slot} as started, before the slot itself is created, so a
     * crash at any later point leaves the mark. The marker is a physical slot that reserves no WAL:
     * it costs one of {@code max_replication_slots} and nothing else. Does nothing if it exists.
     */
    public void markSnapshotPending(String slot) throws SQLException {
        try (PreparedStatement statement =
                connection.prepareStatement("SELECT pg_create_physical_replication_slot(?, false)")) {
            statement.setString(1, snapshotMarker(slot));
            statement.execute();
        } catch (SQLException e) {
            if (!DUPLICATE_OBJECT.equals(e.getSQLState())) {
                throw e;
            }
        }
    }

    /** Marks the initial snapshot of {@code slot} as finished: drops the marker, if it exists. */
    public void clearSnapshotPending(String slot) throws SQLException {
        if (snapshotPending(slot)) {
            drop(snapshotMarker(slot));
        }
    }

    // False if there was no such slot.
    private boolean drop(String slot) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
            statement.setString(1, slot);
            statement.execute();
            return true;
        } catch (SQLException e) {
            if (UNDEFINED_OBJECT.equals(e.getSQLState())) {
                return false; // dropped by someone else in the meantime
            }
            throw e;
        }
    }

    /**
     * The server's {@code max_slot_wal_keep_size}: how much WAL a slot may retain before it is
     * invalidated. {@code -1} means no limit, so an abandoned slot can fill the disk.
     */
    public String maxSlotWalKeepSize() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT current_setting(?)")) {
            statement.setString(1, "max_slot_wal_keep_size");
            return singleValue(statement);
        }
    }

    private void requireOwnSlot(SlotInfo info) throws SQLException {
        if (!"logical".equals(info.type()) || !PLUGIN.equals(info.plugin())) {
            throw new ReplicationSetupException("Slot " + info.name() + " is a " + info.type()
                    + " slot with plugin " + info.plugin() + ", not a logical " + PLUGIN
                    + " slot; it belongs to something else. Use another slot name.");
        }
        String database;
        try (PreparedStatement statement = connection.prepareStatement("SELECT current_database()")) {
            database = singleValue(statement);
        }
        if (!database.equals(info.database())) {
            throw new ReplicationSetupException("Slot " + info.name() + " belongs to database "
                    + info.database() + ", not " + database);
        }
    }

    private static String singleValue(PreparedStatement statement) throws SQLException {
        try (ResultSet rows = statement.executeQuery()) {
            rows.next();
            return rows.getString(1);
        }
    }

    private static Lsn lsnOrZero(String text) {
        return text == null ? Lsn.ZERO : Lsn.parse(text);
    }
}
