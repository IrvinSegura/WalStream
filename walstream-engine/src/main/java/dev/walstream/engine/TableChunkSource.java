package dev.walstream.engine;

import dev.walstream.postgres.TableChunkReader;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/**
 * What an on-demand table snapshot needs from the source database: a {@link TableChunkReader},
 * or a scripted stand-in in tests.
 */
interface TableChunkSource extends AutoCloseable {

    /** The table's primary-key columns, in key order. */
    List<String> keyColumns();

    /**
     * Writes a watermark and commits it; see {@link TableChunkReader#writeWatermark}.
     *
     * @return the snapshot it was written in, as {@code pg_current_snapshot()} writes it
     */
    String writeWatermark(String content) throws SQLException;

    /** Reads the next chunk; see {@link TableChunkReader#read}. */
    TableChunkReader.Chunk read(Optional<List<String>> afterKey, int limit) throws SQLException;

    /** Ends the connection now, failing a call in progress; never fails. Any thread. */
    void abort();

    /** Closes the connection; never fails. */
    @Override
    void close();

    static TableChunkSource of(TableChunkReader reader) {
        return new TableChunkSource() {
            @Override
            public List<String> keyColumns() {
                return reader.keyColumns();
            }

            @Override
            public String writeWatermark(String content) throws SQLException {
                return reader.writeWatermark(content);
            }

            @Override
            public TableChunkReader.Chunk read(Optional<List<String>> afterKey, int limit) throws SQLException {
                return reader.read(afterKey, limit);
            }

            @Override
            public void abort() {
                try {
                    reader.abort();
                } catch (SQLException e) {
                    // Only this snapshot's connection: the server drops it anyway.
                }
            }

            @Override
            public void close() {
                try {
                    reader.close();
                } catch (SQLException e) {
                    // Only this snapshot's connection: the server drops it anyway.
                }
            }
        };
    }
}
