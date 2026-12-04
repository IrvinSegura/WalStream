package dev.walstream.pgoutput;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A decoded {@code pgoutput} message: protocol 1, and the messages protocol 2 adds to stream a
 * transaction while it is still in progress ({@link StreamStart}, {@link StreamStop},
 * {@link StreamCommit}, {@link StreamAbort}, and {@link Streamed} around each change of one).
 *
 * <p>OIDs and transaction ids are unsigned 32-bit values on the wire, so they are held as
 * {@code long} and never come out negative.
 */
public sealed interface PgOutputMessage {

    /**
     * {@code S}: a block of changes of an in-progress transaction starts; they come as
     * {@link Streamed} messages until a {@link StreamStop}. A transaction may be streamed in many
     * blocks, between which other transactions commit.
     *
     * @param xid the top-level transaction
     * @param firstSegment whether this is its first block
     */
    record StreamStart(long xid, boolean firstSegment) implements PgOutputMessage {
    }

    /** {@code E}: the block of changes ends. */
    record StreamStop() implements PgOutputMessage {
    }

    /**
     * {@code c}: a streamed transaction committed; every change streamed for it, except those of
     * aborted subtransactions, is committed.
     *
     * @param xid the top-level transaction
     * @param flags currently unused, 0
     * @param commitLsn where the commit record starts
     * @param endLsn where it ends: the position to confirm once the transaction is delivered
     * @param commitTime the commit timestamp
     */
    record StreamCommit(long xid, int flags, Lsn commitLsn, Lsn endLsn, Instant commitTime) implements PgOutputMessage {

        public StreamCommit {
            Objects.requireNonNull(commitLsn, "commitLsn");
            Objects.requireNonNull(endLsn, "endLsn");
            Objects.requireNonNull(commitTime, "commitTime");
        }
    }

    /**
     * {@code A}: a streamed transaction, or one of its subtransactions, aborted: the changes
     * streamed for it are to be forgotten.
     *
     * @param xid the top-level transaction
     * @param subXid the subtransaction that aborted; equal to {@code xid} when the whole
     *     transaction did
     */
    record StreamAbort(long xid, long subXid) implements PgOutputMessage {

        /** Whether the whole transaction aborted, not only a subtransaction. */
        public boolean wholeTransaction() {
            return xid == subXid;
        }
    }

    /**
     * A change of an in-progress transaction, inside a stream block: the message as protocol 1
     * would send it, and the (sub)transaction it belongs to.
     *
     * @param xid the transaction or subtransaction that made the change
     * @param change a {@link Relation}, {@link Type}, {@link Insert}, {@link Update},
     *     {@link Delete}, {@link Truncate} or transactional {@link LogicalMessage}
     */
    record Streamed(long xid, PgOutputMessage change) implements PgOutputMessage {

        public Streamed {
            Objects.requireNonNull(change, "change");
            if (!(change instanceof Relation || change instanceof Type || change instanceof Insert
                    || change instanceof Update || change instanceof Delete || change instanceof Truncate
                    || change instanceof LogicalMessage)) {
                throw new IllegalArgumentException("Not a change that can be streamed: " + change);
            }
        }
    }

    /**
     * {@code B}: a transaction starts. Its changes follow, then a {@link Commit}.
     *
     * @param finalLsn where the transaction's commit record ends
     * @param commitTime when it committed
     * @param xid its transaction id
     */
    record Begin(Lsn finalLsn, Instant commitTime, long xid) implements PgOutputMessage {

        public Begin {
            Objects.requireNonNull(finalLsn, "finalLsn");
            Objects.requireNonNull(commitTime, "commitTime");
        }
    }

    /**
     * {@code C}: the transaction that the last {@link Begin} opened committed.
     *
     * @param flags currently always 0
     * @param commitLsn where the commit record starts
     * @param endLsn where the transaction ends; confirming it means the transaction was delivered
     * @param commitTime when it committed
     */
    record Commit(int flags, Lsn commitLsn, Lsn endLsn, Instant commitTime) implements PgOutputMessage {

        public Commit {
            Objects.requireNonNull(commitLsn, "commitLsn");
            Objects.requireNonNull(endLsn, "endLsn");
            Objects.requireNonNull(commitTime, "commitTime");
        }
    }

    /**
     * {@code O}: the transaction was replayed from another server (it has a replication origin).
     *
     * @param commitLsn the commit position on the origin server
     * @param name the origin's name
     */
    record Origin(Lsn commitLsn, String name) implements PgOutputMessage {

        public Origin {
            Objects.requireNonNull(commitLsn, "commitLsn");
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * {@code R}: a table's columns. Sent before the table's first change in each streaming session
     * and again whenever its definition changes; later changes refer to it by {@code oid}.
     *
     * @param oid the table's OID
     * @param schema its schema ({@code pg_catalog} where the server sends an empty name)
     * @param name its name
     * @param replicaIdentity what the old rows of its updates and deletes hold
     * @param columns its columns, in the order tuples list them
     */
    record Relation(long oid, String schema, String name, ReplicaIdentity replicaIdentity, List<Column> columns)
            implements PgOutputMessage {

        public Relation {
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(replicaIdentity, "replicaIdentity");
            columns = List.copyOf(columns);
        }

        public TableId tableId() {
            return new TableId(schema, name);
        }

        /**
         * One column of a {@link Relation}.
         *
         * @param key part of the replica identity (every column, with {@code FULL})
         * @param name the column name
         * @param typeOid the OID of its data type, such as 23 for {@code int4}
         * @param typeModifier the type modifier ({@code atttypmod}), -1 when there is none
         */
        public record Column(boolean key, String name, long typeOid, int typeModifier) {

            public Column {
                Objects.requireNonNull(name, "name");
            }
        }
    }

    /**
     * {@code Y}: a data type that is not built in, such as an enum, sent before the first
     * {@link Relation} that uses it.
     *
     * @param oid the type's OID
     * @param schema its schema ({@code pg_catalog} where the server sends an empty name)
     * @param name its name
     */
    record Type(long oid, String schema, String name) implements PgOutputMessage {

        public Type {
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * {@code I}: a row was inserted.
     *
     * @param relationOid the table, as announced by a {@link Relation}
     * @param newTuple the inserted row
     */
    record Insert(long relationOid, TupleData newTuple) implements PgOutputMessage {

        public Insert {
            Objects.requireNonNull(newTuple, "newTuple");
        }
    }

    /**
     * {@code U}: a row was updated.
     *
     * @param relationOid the table, as announced by a {@link Relation}
     * @param oldTuple the previous row, which is often absent: with {@code DEFAULT} or
     *     {@code INDEX} identity it is only sent when a key column changed, and never with
     *     {@code NOTHING}
     * @param newTuple the new row; large values that did not change are
     *     {@link TupleValue#UNCHANGED_TOAST}
     */
    record Update(long relationOid, Optional<OldTuple> oldTuple, TupleData newTuple) implements PgOutputMessage {

        public Update {
            Objects.requireNonNull(oldTuple, "oldTuple");
            Objects.requireNonNull(newTuple, "newTuple");
        }
    }

    /**
     * {@code D}: a row was deleted.
     *
     * @param relationOid the table, as announced by a {@link Relation}
     * @param oldTuple the deleted row: its key, or the whole row with {@code FULL} identity
     */
    record Delete(long relationOid, OldTuple oldTuple) implements PgOutputMessage {

        public Delete {
            Objects.requireNonNull(oldTuple, "oldTuple");
        }
    }

    /**
     * {@code T}: one {@code TRUNCATE} emptied these tables.
     *
     * @param relationOids the tables, as announced by {@link Relation} messages
     * @param cascade {@code TRUNCATE ... CASCADE}
     * @param restartIdentity {@code TRUNCATE ... RESTART IDENTITY}
     */
    record Truncate(List<Long> relationOids, boolean cascade, boolean restartIdentity) implements PgOutputMessage {

        public Truncate {
            relationOids = List.copyOf(relationOids);
        }
    }

    /**
     * {@code M}: a message written with {@code pg_logical_emit_message}. Only sent when the
     * stream asks for {@code messages} (PostgreSQL 14+).
     *
     * <p>Immutable: the content is copied in and out.
     *
     * @param transactional sent inside its transaction, after the {@link Begin}; otherwise
     *     sent at once, outside any transaction, even if that transaction later rolls back
     * @param lsn the message's WAL position
     * @param prefix the prefix it was written with, which tells consumers what it is for
     * @param content its bytes
     */
    record LogicalMessage(boolean transactional, Lsn lsn, String prefix, byte[] content) implements PgOutputMessage {

        public LogicalMessage {
            Objects.requireNonNull(lsn, "lsn");
            Objects.requireNonNull(prefix, "prefix");
            content = Objects.requireNonNull(content, "content").clone();
        }

        /** A copy of the content. */
        @Override
        public byte[] content() {
            return content.clone();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof LogicalMessage message
                    && transactional == message.transactional
                    && lsn.equals(message.lsn)
                    && prefix.equals(message.prefix)
                    && Arrays.equals(content, message.content);
        }

        @Override
        public int hashCode() {
            return Objects.hash(transactional, lsn, prefix, Arrays.hashCode(content));
        }

        @Override
        public String toString() {
            return "LogicalMessage[transactional=" + transactional + ", lsn=" + lsn + ", prefix=" + prefix
                    + ", content=" + content.length + " bytes]";
        }
    }
}
