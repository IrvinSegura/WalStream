package dev.walstream.pgoutput;

import dev.walstream.core.Lsn;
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
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Decodes the messages of {@code pgoutput} protocol versions 1 and 2 (PostgreSQL's "Logical
 * Replication Message Formats"), one message per call, in stream order.
 *
 * <p>Protocol 2 streams large in-progress transactions in blocks ({@code S} ... {@code E}); inside
 * one, each change carries the (sub)transaction it belongs to before its usual fields, and comes
 * out as a {@link Streamed} message. Two-phase messages (protocol 3) are not supported.
 *
 * <p>Strict: a message must be consumed exactly, so a truncated message, an unknown marker, a
 * message that does not belong where it came, or bytes left over throw {@link ProtocolException}
 * rather than produce a half-decoded change.
 *
 * <p>Not thread-safe: it tracks whether a stream block is open, so one instance follows one
 * stream. It does not track transactions or tables; that is the job of the stages after it.
 */
public final class PgOutputDecoder {

    // PostgreSQL timestamps count microseconds from 2000-01-01T00:00:00Z.
    private static final long PG_EPOCH_SECONDS = 946_684_800L;
    private static final long MICROS_PER_SECOND = 1_000_000L;
    private static final long NANOS_PER_MICRO = 1_000L;

    // Bit flags of the Truncate and Message messages.
    private static final int TRUNCATE_CASCADE = 1;
    private static final int TRUNCATE_RESTART_IDENTITY = 2;
    private static final int MESSAGE_TRANSACTIONAL = 1;
    private static final int COLUMN_KEY = 1;

    // Inside a stream block: changes carry their transaction id first.
    private boolean inStream;

    /**
     * Decodes the message from the buffer's position to its limit. The buffer itself is not
     * changed, so it may be read-only and can be read again.
     *
     * @throws ProtocolException if the bytes are not exactly one valid message, or the message
     *     does not belong where it came (a {@code Begin} inside a stream block, say)
     */
    public PgOutputMessage decode(ByteBuffer message) {
        ByteReader reader = new ByteReader(message);
        char type = reader.readChar("message type");
        PgOutputMessage decoded = inStream ? decodeInStream(type, reader) : decodeOutsideStream(type, reader);
        if (reader.remaining() > 0) {
            throw new ProtocolException(reader.remaining() + " unexpected bytes after the " + type + " message");
        }
        return decoded;
    }

    private PgOutputMessage decodeOutsideStream(char type, ByteReader reader) {
        return switch (type) {
            case 'B' -> decodeBegin(reader);
            case 'C' -> decodeCommit(reader);
            case 'O' -> decodeOrigin(reader);
            case 'S' -> {
                StreamStart start = new StreamStart(reader.readUInt32("xid"), reader.readInt8("first segment") == 1);
                inStream = true;
                yield start;
            }
            case 'c' -> decodeStreamCommit(reader);
            case 'A' -> new StreamAbort(reader.readUInt32("xid"), reader.readUInt32("subtransaction xid"));
            case 'E' -> throw new ProtocolException("Stream Stop outside a stream block");
            default -> decodeChange(type, reader);
        };
    }

    private PgOutputMessage decodeInStream(char type, ByteReader reader) {
        return switch (type) {
            case 'E' -> {
                inStream = false;
                yield new StreamStop();
            }
            case 'R', 'Y', 'I', 'U', 'D', 'T', 'M' -> {
                long xid = reader.readUInt32("xid");
                yield new Streamed(xid, decodeChange(type, reader));
            }
            default -> throw new ProtocolException("Message type '" + printable(type)
                    + "' inside a stream block, where only changes and Stream Stop belong");
        };
    }

    private static PgOutputMessage decodeChange(char type, ByteReader reader) {
        return switch (type) {
            case 'R' -> decodeRelation(reader);
            case 'Y' -> decodeType(reader);
            case 'I' -> decodeInsert(reader);
            case 'U' -> decodeUpdate(reader);
            case 'D' -> decodeDelete(reader);
            case 'T' -> decodeTruncate(reader);
            case 'M' -> decodeLogicalMessage(reader);
            default -> throw new ProtocolException("Unsupported message type '" + printable(type) + "'");
        };
    }

    private static StreamCommit decodeStreamCommit(ByteReader reader) {
        long xid = reader.readUInt32("xid");
        int flags = reader.readInt8("flags") & 0xFF;
        Lsn commitLsn = new Lsn(reader.readInt64("commit LSN"));
        Lsn endLsn = new Lsn(reader.readInt64("end LSN"));
        return new StreamCommit(xid, flags, commitLsn, endLsn, timestamp(reader.readInt64("commit timestamp")));
    }

    /** Same as {@link #decode(ByteBuffer)}, for a whole array. */
    public PgOutputMessage decode(byte[] message) {
        return decode(ByteBuffer.wrap(message));
    }

    private static Begin decodeBegin(ByteReader reader) {
        Lsn finalLsn = new Lsn(reader.readInt64("final LSN"));
        Instant commitTime = timestamp(reader.readInt64("commit timestamp"));
        return new Begin(finalLsn, commitTime, reader.readUInt32("xid"));
    }

    private static Commit decodeCommit(ByteReader reader) {
        int flags = reader.readInt8("flags") & 0xFF;
        Lsn commitLsn = new Lsn(reader.readInt64("commit LSN"));
        Lsn endLsn = new Lsn(reader.readInt64("end LSN"));
        return new Commit(flags, commitLsn, endLsn, timestamp(reader.readInt64("commit timestamp")));
    }

    private static Origin decodeOrigin(ByteReader reader) {
        Lsn commitLsn = new Lsn(reader.readInt64("origin commit LSN"));
        return new Origin(commitLsn, reader.readCString("origin name"));
    }

    private static Relation decodeRelation(ByteReader reader) {
        long oid = reader.readUInt32("relation OID");
        String schema = namespace(reader.readCString("namespace"));
        String name = reader.readCString("relation name");
        ReplicaIdentity identity = ReplicaIdentity.fromCode(reader.readChar("replica identity"));
        int count = count(reader.readInt16("column count"), reader);
        List<Relation.Column> columns = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            boolean key = (reader.readInt8("column flags") & COLUMN_KEY) != 0;
            String columnName = reader.readCString("column name");
            long typeOid = reader.readUInt32("column type OID");
            int typeModifier = reader.readInt32("column type modifier");
            columns.add(new Relation.Column(key, columnName, typeOid, typeModifier));
        }
        return new Relation(oid, schema, name, identity, columns);
    }

    private static Type decodeType(ByteReader reader) {
        long oid = reader.readUInt32("type OID");
        String schema = namespace(reader.readCString("namespace"));
        return new Type(oid, schema, reader.readCString("type name"));
    }

    private static Insert decodeInsert(ByteReader reader) {
        long oid = reader.readUInt32("relation OID");
        expectNewTupleMarker(reader.readChar("tuple marker"));
        return new Insert(oid, decodeTuple(reader));
    }

    // 'K' or 'O' with the old row, if the server sent one, then always 'N' with the new row.
    private static Update decodeUpdate(ByteReader reader) {
        long oid = reader.readUInt32("relation OID");
        char marker = reader.readChar("tuple marker");
        Optional<OldTuple> oldTuple = Optional.empty();
        if (marker != 'N') {
            oldTuple = Optional.of(new OldTuple(oldKind(marker), decodeTuple(reader)));
            marker = reader.readChar("tuple marker");
        }
        expectNewTupleMarker(marker);
        return new Update(oid, oldTuple, decodeTuple(reader));
    }

    private static Delete decodeDelete(ByteReader reader) {
        long oid = reader.readUInt32("relation OID");
        OldTuple.Kind kind = oldKind(reader.readChar("tuple marker"));
        return new Delete(oid, new OldTuple(kind, decodeTuple(reader)));
    }

    private static Truncate decodeTruncate(ByteReader reader) {
        int count = reader.readInt32("relation count");
        // Each OID takes 4 bytes, which bounds the count before anything is allocated.
        if (count < 0 || count > reader.remaining() / Integer.BYTES) {
            throw new ProtocolException("Truncate lists " + count + " relations but has "
                    + reader.remaining() + " bytes left");
        }
        int options = reader.readInt8("truncate options");
        List<Long> oids = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            oids.add(reader.readUInt32("relation OID"));
        }
        return new Truncate(oids, (options & TRUNCATE_CASCADE) != 0, (options & TRUNCATE_RESTART_IDENTITY) != 0);
    }

    private static LogicalMessage decodeLogicalMessage(ByteReader reader) {
        boolean transactional = (reader.readInt8("message flags") & MESSAGE_TRANSACTIONAL) != 0;
        Lsn lsn = new Lsn(reader.readInt64("message LSN"));
        String prefix = reader.readCString("message prefix");
        byte[] content = reader.readBytes(reader.readInt32("content length"), "message content");
        return new LogicalMessage(transactional, lsn, prefix, content);
    }

    private static TupleData decodeTuple(ByteReader reader) {
        int count = count(reader.readInt16("tuple column count"), reader);
        TupleValue[] values = new TupleValue[count];
        for (int i = 0; i < count; i++) {
            char kind = reader.readChar("column kind");
            values[i] = switch (kind) {
                case 'n' -> TupleValue.NULL;
                case 'u' -> TupleValue.UNCHANGED_TOAST;
                case 't' -> new TupleValue.Text(reader.readText(reader.readInt32("value length"), "text value"));
                case 'b' -> TupleValue.Binary.owning(reader.readBytes(reader.readInt32("value length"), "binary value"));
                default -> throw new ProtocolException("Unknown tuple column kind '" + printable(kind)
                        + "' at offset " + (reader.position() - 1));
            };
        }
        return TupleData.of(values);
    }

    private static OldTuple.Kind oldKind(char marker) {
        return switch (marker) {
            case 'K' -> OldTuple.Kind.KEY;
            case 'O' -> OldTuple.Kind.FULL;
            default -> throw new ProtocolException("Expected old tuple marker 'K' or 'O' but got '"
                    + printable(marker) + "'");
        };
    }

    private static void expectNewTupleMarker(char marker) {
        if (marker != 'N') {
            throw new ProtocolException("Expected new tuple marker 'N' but got '" + printable(marker) + "'");
        }
    }

    // Column counts are int16; each column takes at least one byte, which bounds the count.
    private static int count(short count, ByteReader reader) {
        if (count < 0 || count > reader.remaining()) {
            throw new ProtocolException("Column count " + count + " does not fit in the "
                    + reader.remaining() + " bytes left");
        }
        return count;
    }

    // pgoutput sends an empty namespace for pg_catalog.
    private static String namespace(String sent) {
        return sent.isEmpty() ? "pg_catalog" : sent;
    }

    // floorDiv and floorMod keep timestamps before 2000 correct. Even Long.MAX_VALUE micros stays
    // far inside Instant's range, so this never throws.
    private static Instant timestamp(long pgMicros) {
        long seconds = Math.floorDiv(pgMicros, MICROS_PER_SECOND);
        long nanos = Math.floorMod(pgMicros, MICROS_PER_SECOND) * NANOS_PER_MICRO;
        return Instant.ofEpochSecond(PG_EPOCH_SECONDS + seconds, nanos);
    }

    private static String printable(char c) {
        return c >= 0x20 && c < 0x7F ? String.valueOf(c) : String.format("0x%02X", (int) c);
    }
}
