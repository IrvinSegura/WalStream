package dev.walstream.pipeline;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableSchema;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Turns the rows of the initial snapshot into {@code READ} events ({@code op: "r"}), grouped in
 * batches that the sinks receive like transactions.
 *
 * <p>Every snapshot event shares one id prefix, the position just before the slot's consistent
 * point, and is numbered from 0 across the whole snapshot. No streamed transaction can have that
 * commit position (the slot only streams commits from the consistent point on), so the ids never
 * clash with streamed ones, sort before them, and differ from those of any other snapshot, which
 * has another consistent point. Snapshot events carry transaction id 0 and the time of the
 * snapshot as their commit time.
 *
 * <p>Each batch ends at the consistent point: delivering it confirms nothing the slot did not
 * already start from.
 *
 * <p>Not thread-safe.
 */
public final class SnapshotAssembler {

    /** The transaction id of snapshot events, which belong to no transaction. */
    public static final long SNAPSHOT_XID = 0;

    private final String database;
    private final RowConverter rows;
    private final Lsn idPrefix;
    private final Lsn consistentPoint;
    private final Instant takenAt;
    private final int maxEventsPerBatch;

    private List<ChangeEvent> events = new ArrayList<>();
    private int nextIndex;

    /**
     * @param database the source database, which events name in their source
     * @param types types the column values
     * @param consistentPoint where the slot starts
     * @param takenAt when the snapshot was taken
     * @param maxEventsPerBatch the most events a batch holds
     */
    public SnapshotAssembler(String database, TypeConverter types, Lsn consistentPoint, Instant takenAt,
            int maxEventsPerBatch) {
        this.database = Objects.requireNonNull(database, "database");
        this.rows = new RowConverter(Objects.requireNonNull(types, "types"));
        this.consistentPoint = Objects.requireNonNull(consistentPoint, "consistentPoint");
        if (consistentPoint.value() == 0) {
            throw new IllegalArgumentException("A consistent point is never 0/0");
        }
        this.idPrefix = new Lsn(consistentPoint.value() - 1);
        this.takenAt = Objects.requireNonNull(takenAt, "takenAt");
        if (maxEventsPerBatch < 1) {
            throw new IllegalArgumentException("A batch holds at least 1 event, got " + maxEventsPerBatch);
        }
        this.maxEventsPerBatch = maxEventsPerBatch;
    }

    /**
     * Adds one row of {@code schema}'s table.
     *
     * @param values as text, one per column, {@code null} for SQL {@code NULL}
     * @return a full batch, when this row completes one
     * @throws IllegalStateException if the snapshot has more rows than event ids can number
     * @throws IllegalArgumentException if a value does not match its type's output format
     */
    public Optional<TransactionBatch> add(TableSchema schema, List<String> values) {
        if (nextIndex == Integer.MAX_VALUE) {
            throw new IllegalStateException("The initial snapshot has more than " + Integer.MAX_VALUE
                    + " rows, more than event ids can number");
        }
        Row after = rows.convertText(schema, values);
        SourceInfo source = new SourceInfo(database, schema.table(), idPrefix, SNAPSHOT_XID, takenAt, true);
        events.add(new ChangeEvent(new EventId(idPrefix, nextIndex++), Operation.READ, source,
                RowConverter.key(schema, after, Optional.empty()), Optional.empty(), Optional.of(after),
                schema.version(), true, List.of(), RowConverter.keyIsWholeRow(schema)));
        return events.size() >= maxEventsPerBatch ? flush() : Optional.empty();
    }

    /** The rows added since the last batch, if any. */
    public Optional<TransactionBatch> flush() {
        if (events.isEmpty()) {
            return Optional.empty();
        }
        TransactionBatch batch = new TransactionBatch(SNAPSHOT_XID, idPrefix, consistentPoint, takenAt, events);
        events = new ArrayList<>();
        return Optional.of(batch);
    }

    /** How many rows were added so far. */
    public int rowCount() {
        return nextIndex;
    }
}
