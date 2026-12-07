package dev.walstream.benchmarks;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Benchmark input: {@code pgoutput} protocol 1 messages for a {@code prices} table, encoded byte
 * for byte the way PostgreSQL sends them. The decoder's golden-file tests show the decoder reads
 * real captures the same way.
 *
 * <p>The table: {@code public.prices (id int8 PRIMARY KEY, product_id int8, amount numeric(12,2),
 * currency text, observed_at timestamptz)}, a typical narrow business row.
 */
public final class PgOutputMessages {

    public static final long RELATION_OID = 16_401;
    private static final int INT8 = 20;
    private static final int TEXT = 25;
    private static final int NUMERIC = 1700;
    private static final int TIMESTAMPTZ = 1184;
    // numeric(12, 2): ((12 << 16) | 2) + 4 bytes of header.
    private static final int NUMERIC_12_2 = 786_438;
    private static final Instant POSTGRES_EPOCH = Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant COMMIT_TIME = Instant.parse("2026-11-26T18:00:00.123456Z");

    private PgOutputMessages() {}

    /** The {@code Relation} message that describes the table. */
    public static byte[] relation() {
        Encoder out = new Encoder('R').int32((int) RELATION_OID).cstring("public").cstring("prices").int8('d')
                .int16(5);
        column(out, true, "id", INT8, -1);
        column(out, false, "product_id", INT8, -1);
        column(out, false, "amount", NUMERIC, NUMERIC_12_2);
        column(out, false, "currency", TEXT, -1);
        column(out, false, "observed_at", TIMESTAMPTZ, -1);
        return out.build();
    }

    /** An {@code Insert} of row {@code id}. */
    public static byte[] insert(long id) {
        Encoder out = new Encoder('I').int32((int) RELATION_OID).int8('N');
        return tuple(out, id, "1299.00").build();
    }

    /** An {@code Update} of row {@code id} under the default replica identity: no old row. */
    public static byte[] update(long id) {
        Encoder out = new Encoder('U').int32((int) RELATION_OID).int8('N');
        return tuple(out, id, "1199.00").build();
    }

    /** A {@code Begin} of a transaction that commits at {@code commitLsn}. */
    public static byte[] begin(long commitLsn, int xid) {
        return new Encoder('B').int64(commitLsn).int64(micros(COMMIT_TIME)).int32(xid).build();
    }

    /** The {@code Commit} matching {@link #begin}. */
    public static byte[] commit(long commitLsn) {
        return new Encoder('C').int8(0).int64(commitLsn).int64(commitLsn + 0x30).int64(micros(COMMIT_TIME)).build();
    }

    /**
     * A whole transaction of {@code rows} inserts as the stream sends it: {@code Begin}, the
     * inserts, {@code Commit}. The {@code Relation} is not included; the stream sends it once.
     */
    public static List<byte[]> insertTransaction(int rows, long commitLsn, int xid) {
        List<byte[]> messages = new ArrayList<>(rows + 2);
        messages.add(begin(commitLsn, xid));
        for (int row = 1; row <= rows; row++) {
            messages.add(insert(row));
        }
        messages.add(commit(commitLsn));
        return messages;
    }

    private static Encoder tuple(Encoder out, long id, String amount) {
        return out.int16(5).text(Long.toString(id)).text("42").text(amount).text("MXN")
                .text("2026-11-26 18:00:00.123456+00");
    }

    private static void column(Encoder out, boolean key, String name, int typeOid, int typmod) {
        out.int8(key ? 1 : 0).cstring(name).int32(typeOid).int32(typmod);
    }

    private static long micros(Instant instant) {
        Duration since = Duration.between(POSTGRES_EPOCH, instant);
        return since.getSeconds() * 1_000_000 + since.getNano() / 1_000;
    }

    /** Writes the protocol's big-endian integers, C strings and text columns. */
    private static final class Encoder {

        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        Encoder(char type) {
            int8(type);
        }

        Encoder int8(int value) {
            out.write(value);
            return this;
        }

        Encoder int16(int value) {
            return put(ByteBuffer.allocate(Short.BYTES).putShort((short) value));
        }

        Encoder int32(int value) {
            return put(ByteBuffer.allocate(Integer.BYTES).putInt(value));
        }

        Encoder int64(long value) {
            return put(ByteBuffer.allocate(Long.BYTES).putLong(value));
        }

        Encoder cstring(String value) {
            out.writeBytes(value.getBytes(StandardCharsets.UTF_8));
            return int8(0);
        }

        Encoder text(String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            int8('t').int32(bytes.length);
            out.writeBytes(bytes);
            return this;
        }

        byte[] build() {
            return out.toByteArray();
        }

        private Encoder put(ByteBuffer buffer) {
            out.writeBytes(buffer.array());
            return this;
        }
    }
}
