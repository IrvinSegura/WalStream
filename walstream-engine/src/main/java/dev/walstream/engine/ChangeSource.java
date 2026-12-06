package dev.walstream.engine;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.postgres.HeartbeatEmitter;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.MessageHandler;
import dev.walstream.postgres.PublicationInfo;
import dev.walstream.postgres.PublicationManager;
import dev.walstream.postgres.PgjdbcConnectionFactory;
import dev.walstream.postgres.ReplicationSource;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.postgres.TableChunkReader;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Set;

/**
 * What the engine needs from the source database: its replication stream
 * ({@link ReplicationSource}), initial snapshot ({@link InitialSnapshot}) and table snapshots
 * ({@link TableChunkReader}), or a scripted stand-in in tests.
 */
interface ChangeSource extends AutoCloseable {

    /** Streams until stopped; see {@link ReplicationSource#stream}. */
    void stream(Lsn startLsn, MessageHandler handler) throws SQLException, InterruptedException;

    /** Records a position to confirm; see {@link ReplicationSource#confirm}. Any thread. */
    void confirm(Lsn lsn);

    /** Makes {@link #stream} return; any thread. */
    void stop();

    /** Takes the initial snapshot unless done; see {@link InitialSnapshot#takeIfNeeded}. */
    InitialSnapshot.Outcome snapshotIfNeeded(InitialSnapshot.Handler handler)
            throws SQLException, InterruptedException;

    /** Fails if an initial snapshot was left unfinished; see {@link InitialSnapshot#requireNotPending}. */
    void requireNoPendingSnapshot() throws SQLException;

    /** Whether the slot exists. */
    default boolean slotExists() throws SQLException {
        throw new UnsupportedOperationException("This source cannot look up its slot");
    }

    /** Creates the slot at the current end of the WAL, unless it exists; see {@link SlotManager#ensureSlot}. */
    default void createSlot() throws SQLException {
        throw new UnsupportedOperationException("This source cannot create its slot");
    }

    /** The tables the publication publishes; none if it does not exist. */
    Set<TableId> publishedTables() throws SQLException;

    /**
     * Connects to read {@code table} in chunks; see {@link TableChunkReader#open}.
     *
     * @throws dev.walstream.postgres.ReplicationSetupException if the table cannot be read that way
     */
    TableChunkSource openTableChunks(TableId table) throws SQLException;

    /** Writes one heartbeat to the WAL; see {@link HeartbeatEmitter}. Only from one thread at a time. */
    void emitHeartbeat() throws SQLException;

    /** Releases what heartbeats hold open; never fails, since nothing is lost if it does. */
    @Override
    void close();

    /**
     * @param config the source database
     * @param silenceTimeout how long the stream may bring nothing before the connection is presumed
     *     dead; see {@link ReplicationSource#ReplicationSource(SourceConfig, Duration)}
     * @param snapshotReaders how many connections read the initial snapshot's tables at once
     */
    static ChangeSource of(SourceConfig config, Duration silenceTimeout, int snapshotReaders,
            boolean streamInProgress) {
        ReplicationSource source = new ReplicationSource(config, silenceTimeout, streamInProgress);
        InitialSnapshot snapshot = new InitialSnapshot(config, snapshotReaders);
        HeartbeatEmitter heartbeats = new HeartbeatEmitter(config);
        return new ChangeSource() {
            @Override
            public void stream(Lsn startLsn, MessageHandler handler) throws SQLException, InterruptedException {
                source.stream(startLsn, handler);
            }

            @Override
            public void confirm(Lsn lsn) {
                source.confirm(lsn);
            }

            @Override
            public void stop() {
                source.stop();
            }

            @Override
            public InitialSnapshot.Outcome snapshotIfNeeded(InitialSnapshot.Handler handler)
                    throws SQLException, InterruptedException {
                return snapshot.takeIfNeeded(handler);
            }

            @Override
            public void requireNoPendingSnapshot() throws SQLException {
                snapshot.requireNotPending();
            }

            @Override
            public boolean slotExists() throws SQLException {
                try (Connection connection = PgjdbcConnectionFactory.openRegular(config)) {
                    return new SlotManager(connection).findSlot(config.slot()).isPresent();
                }
            }

            @Override
            public void createSlot() throws SQLException {
                try (Connection connection = PgjdbcConnectionFactory.openRegular(config)) {
                    new SlotManager(connection).ensureSlot(config.slot());
                }
            }

            @Override
            public Set<TableId> publishedTables() throws SQLException {
                try (Connection connection = PgjdbcConnectionFactory.openRegular(config)) {
                    return new PublicationManager(connection).findPublication(config.publication())
                            .map(PublicationInfo::tables).orElse(Set.of());
                }
            }

            @Override
            public TableChunkSource openTableChunks(TableId table) throws SQLException {
                return TableChunkSource.of(TableChunkReader.open(config, table));
            }

            @Override
            public void emitHeartbeat() throws SQLException {
                heartbeats.emit();
            }

            @Override
            public void close() {
                try {
                    heartbeats.close();
                } catch (SQLException e) {
                    // Only the heartbeat connection: the server drops it anyway.
                }
            }
        };
    }
}
