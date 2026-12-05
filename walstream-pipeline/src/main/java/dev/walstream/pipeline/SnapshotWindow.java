package dev.walstream.pipeline;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Merges one chunk of an on-demand table snapshot with the stream around it (ADR-0011), so the
 * chunk never delivers a row older than a change the stream already delivered.
 *
 * <p>A window is opened before its low watermark is written and closed by its high watermark:
 *
 * <ol>
 *   <li>{@link #record} takes every streamed transaction from the moment the window exists, and
 *       keeps the primary keys of the table it changed;
 *   <li>{@link #lowWatermarkWritten} with the snapshot the low watermark was written in;
 *   <li>{@link #chunkRead} with the rows read after it, and the snapshot they were read in;
 *   <li>{@link #close} at the high watermark: the chunk rows that survive become {@code READ}
 *       events of that transaction, the others are dropped.
 * </ol>
 *
 * <p>A row is dropped when a transaction streamed while the window was open changed it and the
 * chunk's snapshot could not see that transaction: the chunk holds the row as it was before that
 * change, which the stream already delivered. A change the chunk's snapshot saw is already in the
 * chunk's row, so it does not drop it; that keeps the whole row even when the stream sent only
 * part of it (an {@code UPDATE} that left a large value unchanged). A {@code TRUNCATE} of the
 * table, or a change whose key is not known, that the chunk could not see drops every row. What a
 * window holds is bounded by what the stream changes in the table while it is open, minus what
 * the latest of those snapshots already saw.
 *
 * <p>Not thread-safe: one instance follows one window.
 */
public final class SnapshotWindow {

    private final String database;
    private final TableId table;
    private final List<String> keyColumns;

    // Changed while the window was open, by transaction id: only those the chunk could not see
    // count, which is known once the chunk is read.
    private final Map<Long, Changes> changed = new HashMap<>();
    // The latest snapshot known to be seen by the chunk: the low watermark's, then the chunk's.
    private SnapshotVisibility seenByChunk;
    private SnapshotChunk chunk;

    /**
     * @param database the source database, which events name in their source
     * @param table the table being read
     * @param keyColumns its primary-key columns, in key order
     */
    public SnapshotWindow(String database, TableId table, List<String> keyColumns) {
        this.database = Objects.requireNonNull(database, "database");
        this.table = Objects.requireNonNull(table, "table");
        this.keyColumns = List.copyOf(keyColumns);
        if (this.keyColumns.isEmpty()) {
            throw new IllegalArgumentException("A snapshot window needs the table's key columns");
        }
    }

    /** Takes a streamed transaction, before the high watermark, in stream order. */
    public void record(TransactionBatch transaction) {
        if (seenByChunk(transaction.xid())) {
            return;
        }
        Changes changes = null;
        for (ChangeEvent event : transaction.events()) {
            if (event.source().table().equals(table)) {
                if (changes == null) {
                    changes = changed.computeIfAbsent(transaction.xid(), xid -> new Changes());
                }
                changes.add(event);
            }
        }
    }

    /**
     * The low watermark was written in a transaction that ran in {@code visibility}: the chunk,
     * read after it, sees every transaction that saw, so their changes stop counting.
     */
    public void lowWatermarkWritten(SnapshotVisibility visibility) {
        if (chunk == null) {
            seenBy(Objects.requireNonNull(visibility, "visibility"));
        }
    }

    /**
     * The chunk, read after the low watermark was written. Forgets the earlier transactions its
     * snapshot saw.
     *
     * @throws IllegalStateException if a chunk was already given
     */
    public void chunkRead(SnapshotChunk read) {
        if (chunk != null) {
            throw new IllegalStateException("The chunk of this window was already read");
        }
        chunk = Objects.requireNonNull(read, "read");
        seenBy(chunk.visibility());
    }

    /**
     * Closes the window at the high watermark.
     *
     * @param highWatermark the transaction that wrote the high watermark
     * @return that transaction, with the chunk rows that survive appended as {@code READ} events,
     *     and how many rows were dropped
     * @throws IllegalStateException if the chunk was not read, or a row of it lacks a key column
     */
    public Merged close(TransactionBatch highWatermark) {
        if (chunk == null) {
            throw new IllegalStateException("The high watermark arrived before the chunk was read");
        }
        Collection<Changes> dropping = changed.values();
        TableSchema schema = chunk.schema();
        List<ChangeEvent> events = new ArrayList<>(highWatermark.events());
        int droppedRows = 0;
        for (Row row : chunk.rows()) {
            List<ColumnValue> key = key(row);
            if (key == null) {
                throw new IllegalStateException("A row of " + table + " read by the snapshot has no primary key value");
            }
            if (covered(dropping, key)) {
                droppedRows++;
                continue;
            }
            SourceInfo source = new SourceInfo(database, schema.table(), highWatermark.commitLsn(),
                    SnapshotAssembler.SNAPSHOT_XID, highWatermark.commitTime(), true);
            events.add(new ChangeEvent(new EventId(highWatermark.commitLsn(), events.size()), Operation.READ, source,
                    RowConverter.key(schema, row, Optional.empty()), Optional.empty(), Optional.of(row),
                    schema.version(), true, List.of(), RowConverter.keyIsWholeRow(schema)));
        }
        TransactionBatch merged = new TransactionBatch(highWatermark.xid(), highWatermark.commitLsn(),
                highWatermark.endLsn(), highWatermark.commitTime(), events);
        return new Merged(merged, chunk.rows().size() - droppedRows, droppedRows);
    }

    /**
     * What {@link #close} produced.
     *
     * @param transaction the high watermark's transaction with the chunk's surviving rows
     * @param keptRows how many chunk rows it delivers
     * @param droppedRows how many the stream had changed
     */
    public record Merged(TransactionBatch transaction, int keptRows, int droppedRows) {

        public Merged {
            Objects.requireNonNull(transaction, "transaction");
        }
    }

    private void seenBy(SnapshotVisibility visibility) {
        seenByChunk = visibility;
        changed.keySet().removeIf(visibility::sees);
    }

    private boolean seenByChunk(long xid) {
        return seenByChunk != null && seenByChunk.sees(xid);
    }

    private static boolean covered(Collection<Changes> dropping, List<ColumnValue> key) {
        for (Changes changes : dropping) {
            if (changes.covers(key)) {
                return true;
            }
        }
        return false;
    }

    // The primary key's values in key order; null if a key column has no value in the row.
    private List<ColumnValue> key(Row row) {
        List<ColumnValue> key = new ArrayList<>(keyColumns.size());
        for (String column : keyColumns) {
            ColumnValue value = row.values().get(column);
            if (value == null) {
                return null;
            }
            key.add(value);
        }
        return key;
    }

    /** The keys some transactions changed, or every key. */
    private final class Changes {

        private final Set<List<ColumnValue>> keys = new HashSet<>();
        private boolean everyRow;

        void add(ChangeEvent event) {
            if (event.operation() == Operation.SCHEMA) {
                return; // no row changed
            }
            if (event.operation() == Operation.TRUNCATE) {
                everyRow = true;
                return;
            }
            // The old row carries the old key of an update that changed it.
            event.before().ifPresent(row -> addKey(key(row)));
            event.after().ifPresent(row -> addKey(key(row)));
        }

        boolean covers(List<ColumnValue> key) {
            return everyRow || keys.contains(key);
        }

        // A key that is not known (a large key value not sent) could be any row's.
        private void addKey(List<ColumnValue> key) {
            if (key == null) {
                everyRow = true;
            } else {
                keys.add(key);
            }
        }
    }
}
