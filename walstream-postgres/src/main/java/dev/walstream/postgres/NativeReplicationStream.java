package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import dev.walstream.pgwire.ReplicationConnection;
import dev.walstream.pgwire.SystemIdentity;
import dev.walstream.pgwire.XLogData;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.IntFunction;

/** A replication stream through WalStream's own client, {@link ReplicationConnection}. */
final class NativeReplicationStream implements ReplicationStream {

    private final ReplicationConnection connection;

    private NativeReplicationStream(ReplicationConnection connection) {
        this.connection = connection;
    }

    static NativeReplicationStream open(SourceConfig config, Lsn startLsn, IntFunction<Map<String, String>> options)
            throws SQLException, InterruptedException {
        ReplicationConnection connection = ReplicationConnection.open(NativeConnectionSettings.of(config));
        try {
            // A replication connection for a database: a physical one would have none.
            SystemIdentity identity = connection.identifySystem();
            if (identity.database().isEmpty()) {
                throw new SQLException("The server opened a physical replication connection, not a logical one");
            }
            connection.startLogicalReplication(config.slot(), startLsn.value(),
                    options.apply(connection.serverMajorVersion()));
            return new NativeReplicationStream(connection);
        } catch (SQLException | InterruptedException | RuntimeException e) {
            connection.abort();
            throw e;
        }
    }

    @Override
    public RawMessage readPending() throws SQLException {
        XLogData data = connection.readPending();
        if (data == null) {
            return null;
        }
        return RawMessage.owning(new Lsn(data.walStart()), data.data());
    }

    // Wakes as soon as a message arrives.
    @Override
    public void awaitMessage(long nanos) throws InterruptedException {
        connection.awaitMessage(nanos);
    }

    @Override
    public void confirm(Lsn lsn) {
        connection.confirm(lsn.value());
    }

    @Override
    public void sendStatus() throws SQLException {
        connection.sendStatus();
    }

    @Override
    public int backendPid() {
        return connection.backendPid();
    }

    @Override
    public void abort() {
        connection.abort();
    }

    @Override
    public void close() {
        connection.close();
    }
}
