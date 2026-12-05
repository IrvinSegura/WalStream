package dev.walstream.pipeline;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.pgoutput.OldTuple;
import dev.walstream.pgoutput.PgOutputMessage;
import dev.walstream.pgoutput.PgOutputMessage.Begin;
import dev.walstream.pgoutput.PgOutputMessage.Commit;
import dev.walstream.pgoutput.PgOutputMessage.Delete;
import dev.walstream.pgoutput.PgOutputMessage.Insert;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.pgoutput.PgOutputMessage.Origin;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.StreamAbort;
import dev.walstream.pgoutput.PgOutputMessage.StreamCommit;
import dev.walstream.pgoutput.PgOutputMessage.StreamStart;
import dev.walstream.pgoutput.PgOutputMessage.StreamStop;
import dev.walstream.pgoutput.PgOutputMessage.Streamed;
import dev.walstream.pgoutput.PgOutputMessage.Truncate;
import dev.walstream.pgoutput.PgOutputMessage.Type;
import dev.walstream.pgoutput.PgOutputMessage.Update;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedMap;

/**
 * Turns the decoded messages of a stream, in order, into one {@link TransactionBatch} per
 * committed transaction.
 *
 * <p>Each change becomes a {@link ChangeEvent} as soon as it arrives, typed with the table's
 * schema at that point (a {@code Relation} in the middle of a transaction applies to the changes
 * after it). The events are held until the transaction's {@code Commit}, so a transaction is
 * delivered whole or not at all. A {@code TRUNCATE} of several tables gives one event per table.
 *
 * <p>A {@code Relation} that lists other columns than the table's previous one in this run becomes
 * a {@code SCHEMA} event, before the changes that follow the new columns. The first
 * {@code Relation} of a table in a run gives none: versions start again with each process, so a
 * change made while WalStream was stopped is only seen in the rows' columns.
 *
 * <p>An update leaves a large (TOASTed) value that did not change out of the new row. When the old
 * row came with it, as it does with {@code REPLICA IDENTITY FULL}, the value is copied from there,
 * so {@code after} is whole; otherwise the column is listed in {@link Row#unchangedToast()}.
 *
 * <p>Event ids are {@code <commit LSN>:<index>}, numbered from 0 within the transaction, so the
 * same change streamed again after a restart gets the same id.
 *
 * <p>{@code Type} and {@code Origin} messages and logical messages ({@code pg_logical_emit_message})
 * are not changes to a table and produce no event.
 *
 * <p>With protocol 1 a transaction is only streamed after it commits. With protocol 2 the server
 * may stream a large one while it is in progress, in blocks between which other transactions
 * commit: its changes are converted as they arrive and kept by transaction until its
 * {@code Stream Commit}, which gives the batch, or its {@code Stream Abort}, which drops them (only
 * those of the aborted subtransaction, if that is what aborted). Either way the events of a
 * transaction are held in memory until it commits: one that changes millions of rows needs memory
 * for all of them. Logical messages inside a streamed transaction are dropped like any other.
 *
 * <p>Not thread-safe: one instance follows one stream. After it throws, the stream is broken and
 * must be restarted.
 */
public final class TransactionAssembler {

    private final String database;
    private final SchemaRegistry schemas;
    private final RowConverter rows;
    // Events streamed from the WAL; snapshot rows come from SnapshotAssembler.
    private static final boolean FROM_SNAPSHOT = false;

    private List<ChangeEvent> events = new ArrayList<>();
    // The Begin of the transaction being assembled; null between transactions.
    private Begin open;
    // Protocol 2: the changes of each transaction streamed while in progress, by top-level xid.
    private final Map<Long, List<Pending>> streamed = new HashMap<>();
    // The top-level xid of the open stream block; null outside one.
    private Long streaming;

    /**
     * @param database the source database, which events name in their source
     * @param schemas where the tables' schemas are recorded and looked up
     * @param types types the column values
     */
    public TransactionAssembler(String database, SchemaRegistry schemas, TypeConverter types) {
        this.database = Objects.requireNonNull(database, "database");
        this.schemas = Objects.requireNonNull(schemas, "schemas");
        this.rows = new RowConverter(Objects.requireNonNull(types, "types"));
    }

    /**
     * Takes the next message of the stream.
     *
     * @return the transaction's events when {@code message} is its {@code Commit}; otherwise empty
     * @throws IllegalStateException if the messages break the protocol: a change outside a
     *     transaction, a {@code Begin} inside one, a {@code Commit} that does not match its
     *     {@code Begin}, or a change to a table whose {@code Relation} was not seen
     * @throws IllegalArgumentException if a value does not match its type's output format
     */
    public Optional<TransactionBatch> process(PgOutputMessage message) {
        switch (message) {
            case Begin begin -> begin(begin);
            case Commit commit -> {
                return Optional.of(commit(commit));
            }
            case Relation relation -> relation(relation);
            case Insert insert -> insert(insert);
            case Update update -> update(update);
            case Delete delete -> delete(delete);
            case Truncate truncate -> truncate(truncate);
            case Type ignored -> { }
            case Origin ignored -> { }
            case LogicalMessage ignored -> { }
            case StreamStart start -> streamStart(start);
            case StreamStop ignored -> streamStop();
            case Streamed change -> streamedChange(change);
            case StreamCommit commit -> {
                return Optional.of(streamCommit(commit));
            }
            case StreamAbort abort -> streamAbort(abort);
        }
        return Optional.empty();
    }

    /** The transactions streamed while in progress that neither committed nor aborted yet. */
    public int streamedInProgress() {
        return streamed.size();
    }

    /** True between a {@code Begin} and its {@code Commit}. */
    public boolean inTransaction() {
        return open != null;
    }

    private void begin(Begin begin) {
        requireNotStreaming("Begin");
        if (open != null) {
            throw new IllegalStateException("Begin of transaction " + begin.xid() + " while transaction "
                    + open.xid() + " is still open");
        }
        open = begin;
    }

    private TransactionBatch commit(Commit commit) {
        Begin begin = requireOpen("Commit");
        if (!commit.commitLsn().equals(begin.finalLsn())) {
            throw new IllegalStateException("Commit at " + commit.commitLsn() + " does not match the Begin of transaction "
                    + begin.xid() + ", which announced " + begin.finalLsn());
        }
        TransactionBatch batch = new TransactionBatch(begin.xid(), commit.commitLsn(), commit.endLsn(),
                commit.commitTime(), events);
        // A new list rather than clear(), which would keep the capacity of the largest transaction.
        events = new ArrayList<>();
        open = null;
        return batch;
    }

    private void relation(Relation relation) {
        requireNotStreaming("Relation");
        schemaChange(relation).ifPresent(change -> {
            // pgoutput sends a Relation inside the transaction whose change needs it.
            if (open != null) {
                addEvent(change);
            }
        });
    }

    // A SCHEMA change when the Relation lists other columns than the table's previous one.
    private Optional<Change> schemaChange(Relation relation) {
        Optional<TableSchema> previous = schemas.latest(relation.tableId());
        TableSchema schema = schemas.register(relation);
        if (previous.isEmpty() || previous.get().version() == schema.version()) {
            return Optional.empty();
        }
        return Optional.of(new Change(schema, Operation.SCHEMA, new LinkedHashMap<>(), Optional.empty(),
                Optional.empty(), schema.columns()));
    }

    private void insert(Insert insert) {
        requireOpen("Insert");
        addEvent(insertChange(insert));
    }

    private void update(Update update) {
        requireOpen("Update");
        addEvent(updateChange(update));
    }

    private void delete(Delete delete) {
        requireOpen("Delete");
        addEvent(deleteChange(delete));
    }

    private void truncate(Truncate truncate) {
        requireOpen("Truncate");
        truncateChanges(truncate).forEach(this::addEvent);
    }

    private Change insertChange(Insert insert) {
        TableSchema schema = schemas.schema(insert.relationOid());
        Row after = rows.convert(schema, insert.newTuple(), false);
        return Change.of(schema, Operation.INSERT, RowConverter.key(schema, after, Optional.empty()), Optional.empty(),
                Optional.of(after));
    }

    private Change updateChange(Update update) {
        TableSchema schema = schemas.schema(update.relationOid());
        Optional<Row> before = update.oldTuple().map(old -> oldRow(schema, old));
        Row after = rows.convert(schema, update.newTuple(), false);
        if (before.isPresent()) {
            after = RowConverter.withUnchangedFrom(schema, after, before.get());
        }
        return Change.of(schema, Operation.UPDATE, RowConverter.key(schema, after, before), before, Optional.of(after));
    }

    private Change deleteChange(Delete delete) {
        TableSchema schema = schemas.schema(delete.relationOid());
        Row before = oldRow(schema, delete.oldTuple());
        return Change.of(schema, Operation.DELETE, RowConverter.key(schema, before, Optional.empty()),
                Optional.of(before), Optional.empty());
    }

    private List<Change> truncateChanges(Truncate truncate) {
        List<Change> changes = new ArrayList<>(truncate.relationOids().size());
        for (long oid : truncate.relationOids()) {
            changes.add(Change.of(schemas.schema(oid), Operation.TRUNCATE, new LinkedHashMap<>(), Optional.empty(),
                    Optional.empty()));
        }
        return changes;
    }

    private Row oldRow(TableSchema schema, OldTuple old) {
        return rows.convert(schema, old.values(), old.kind() == OldTuple.Kind.KEY);
    }

    private void addEvent(Change change) {
        events.add(change.event(database, open.finalLsn(), open.xid(), open.commitTime(), events.size()));
    }

    private void streamStart(StreamStart start) {
        requireNoTransaction("Stream Start");
        if (streaming != null) {
            throw new IllegalStateException("Stream Start of transaction " + start.xid()
                    + " inside the stream block of transaction " + streaming);
        }
        streaming = start.xid();
        streamed.computeIfAbsent(start.xid(), xid -> new ArrayList<>());
    }

    private void streamStop() {
        if (streaming == null) {
            throw new IllegalStateException("Stream Stop outside a stream block");
        }
        streaming = null;
    }

    private void streamedChange(Streamed message) {
        if (streaming == null) {
            throw new IllegalStateException("A streamed change outside a stream block");
        }
        List<Pending> pending = streamed.get(streaming);
        long subXid = message.xid();
        switch (message.change()) {
            case Relation relation -> schemaChange(relation).ifPresent(change -> pending.add(new Pending(subXid, change)));
            case Insert insert -> pending.add(new Pending(subXid, insertChange(insert)));
            case Update update -> pending.add(new Pending(subXid, updateChange(update)));
            case Delete delete -> pending.add(new Pending(subXid, deleteChange(delete)));
            case Truncate truncate -> truncateChanges(truncate)
                    .forEach(change -> pending.add(new Pending(subXid, change)));
            default -> { } // Type and logical messages are no change to a table.
        }
    }

    private TransactionBatch streamCommit(StreamCommit commit) {
        requireNoTransaction("Stream Commit");
        requireNotStreaming("Stream Commit");
        List<Pending> pending = streamed.remove(commit.xid());
        if (pending == null) {
            throw new IllegalStateException("Stream Commit of transaction " + commit.xid()
                    + ", which streamed nothing");
        }
        List<ChangeEvent> committed = new ArrayList<>(pending.size());
        for (Pending change : pending) {
            committed.add(change.change().event(database, commit.commitLsn(), commit.xid(), commit.commitTime(),
                    committed.size()));
        }
        return new TransactionBatch(commit.xid(), commit.commitLsn(), commit.endLsn(), commit.commitTime(), committed);
    }

    private void streamAbort(StreamAbort abort) {
        requireNoTransaction("Stream Abort");
        requireNotStreaming("Stream Abort");
        if (abort.wholeTransaction()) {
            streamed.remove(abort.xid());
            return;
        }
        List<Pending> pending = streamed.get(abort.xid());
        if (pending != null) {
            pending.removeIf(change -> change.subXid() == abort.subXid());
        }
    }

    private void requireNoTransaction(String message) {
        if (open != null) {
            throw new IllegalStateException(message + " inside transaction " + open.xid());
        }
    }

    private void requireNotStreaming(String message) {
        if (streaming != null) {
            throw new IllegalStateException(message + " inside the stream block of transaction " + streaming);
        }
    }

    /** A change, typed with its table's schema, before its transaction's commit gives it an id. */
    private record Change(TableSchema schema, Operation operation, SequencedMap<String, ColumnValue> key,
            Optional<Row> before, Optional<Row> after, List<ColumnSchema> columns) {

        static Change of(TableSchema schema, Operation operation, SequencedMap<String, ColumnValue> key,
                Optional<Row> before, Optional<Row> after) {
            return new Change(schema, operation, key, before, after, List.of());
        }

        ChangeEvent event(String database, Lsn commitLsn, long xid, Instant commitTime, int index) {
            SourceInfo source = new SourceInfo(database, schema.table(), commitLsn, xid, commitTime, FROM_SNAPSHOT);
            // A TRUNCATE or SCHEMA has no key at all, rather than one that lacks a column.
            boolean keyless = operation == Operation.TRUNCATE || operation == Operation.SCHEMA;
            boolean keyComplete = keyless || RowConverter.keyComplete(schema, key);
            return new ChangeEvent(new EventId(commitLsn, index), operation, source, key, before, after,
                    schema.version(), keyComplete, columns, !keyless && RowConverter.keyIsWholeRow(schema));
        }
    }

    /** A change of a transaction streamed in progress, and the subtransaction that made it. */
    private record Pending(long subXid, Change change) {
    }

    private Begin requireOpen(String message) {
        if (open == null) {
            throw new IllegalStateException(message + " outside a transaction");
        }
        return open;
    }
}
