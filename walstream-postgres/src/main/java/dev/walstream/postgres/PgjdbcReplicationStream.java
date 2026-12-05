package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder;

/** A replication stream through pgjdbc's replication API. */
final class PgjdbcReplicationStream implements ReplicationStream {

    // How often pgjdbc reports the position while reading, which also keeps the connection alive.
    private static final int STATUS_INTERVAL_SECONDS = 10;

    private final Connection connection;
    private final PGReplicationStream stream;

    private PgjdbcReplicationStream(Connection connection, PGReplicationStream stream) {
        this.connection = connection;
        this.stream = stream;
    }

    static PgjdbcReplicationStream open(SourceConfig config, Lsn startLsn, IntFunction<Map<String, String>> options)
            throws SQLException {
        Connection connection = PgjdbcConnectionFactory.openReplication(config);
        try {
            ChainedLogicalStreamBuilder builder = connection.unwrap(PGConnection.class).getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(config.slot())
                    .withStartPosition(LogSequenceNumber.valueOf(startLsn.value()))
                    .withStatusInterval(STATUS_INTERVAL_SECONDS, TimeUnit.SECONDS);
            for (Map.Entry<String, String> option
                    : options.apply(connection.getMetaData().getDatabaseMajorVersion()).entrySet()) {
                builder = builder.withSlotOption(option.getKey(), option.getValue());
            }
            return new PgjdbcReplicationStream(connection, builder.start());
        } catch (SQLException | RuntimeException e) {
            try {
                connection.close();
            } catch (SQLException closing) {
                e.addSuppressed(closing);
            }
            throw e;
        }
    }

    @Override
    public RawMessage readPending() throws SQLException {
        ByteBuffer payload = stream.readPending();
        if (payload == null) {
            return null;
        }
        // pgjdbc allocates a new array per frame, but it may hold more than this payload.
        byte[] data = new byte[payload.remaining()];
        payload.get(data);
        return RawMessage.owning(new Lsn(stream.getLastReceiveLSN().asLong()), data);
    }

    // pgjdbc reads only when asked, so there is nothing to wake on: sleeps the whole time.
    @Override
    public void awaitMessage(long nanos) throws InterruptedException {
        TimeUnit.NANOSECONDS.sleep(nanos);
    }

    @Override
    public void confirm(Lsn lsn) {
        LogSequenceNumber position = LogSequenceNumber.valueOf(lsn.value());
        stream.setFlushedLSN(position);
        stream.setAppliedLSN(position);
    }

    @Override
    public void sendStatus() throws SQLException {
        stream.forceUpdateStatus();
    }

    @Override
    public int backendPid() throws SQLException {
        return connection.unwrap(PGConnection.class).getBackendPID();
    }

    // Closing the stream would wait for the server to acknowledge the end of the copy, forever on a
    // dead connection; aborting closes the socket at once.
    @Override
    public void abort() {
        try {
            connection.abort(Runnable::run);
        } catch (SQLException e) {
            // Aborting is the last resort: nothing more to do.
        }
    }

    @Override
    public void close() throws SQLException {
        try (connection) {
            stream.close();
        }
    }
}
