package dev.walstream.pgoutput;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Reads the big-endian fields of one message, checking every length against what is left.
 *
 * <p>Works on its own view of the buffer, so the caller's position does not move. Every read
 * that would run past the end throws {@link ProtocolException} instead of
 * {@link java.nio.BufferUnderflowException}, and a length is never trusted before it is checked,
 * so a corrupt length cannot make the decoder allocate a huge array.
 */
final class ByteReader {

    private static final char REPLACEMENT = '�';
    private static final int INITIAL_SCRATCH_BYTES = 64;

    private final ByteBuffer buffer;
    private byte[] scratch = new byte[INITIAL_SCRATCH_BYTES];

    ByteReader(ByteBuffer buffer) {
        this.buffer = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    }

    /** One byte read as an ASCII character, such as a message type or a tuple marker. */
    char readChar(String field) {
        return (char) (readInt8(field) & 0xFF);
    }

    byte readInt8(String field) {
        require(Byte.BYTES, field);
        return buffer.get();
    }

    short readInt16(String field) {
        require(Short.BYTES, field);
        return buffer.getShort();
    }

    int readInt32(String field) {
        require(Integer.BYTES, field);
        return buffer.getInt();
    }

    /** An unsigned 32-bit value, such as an OID or a transaction id. */
    long readUInt32(String field) {
        return Integer.toUnsignedLong(readInt32(field));
    }

    long readInt64(String field) {
        require(Long.BYTES, field);
        return buffer.getLong();
    }

    /** A NUL-terminated UTF-8 string; the terminator is consumed but not returned. */
    String readCString(String field) {
        int start = buffer.position();
        int end = start;
        while (end < buffer.limit() && buffer.get(end) != 0) {
            end++;
        }
        if (end == buffer.limit()) {
            throw new ProtocolException(field + " at offset " + start + " has no NUL terminator");
        }
        String value = decodeUtf8(start, end - start, field);
        buffer.position(end + 1);
        return value;
    }

    /** {@code length} bytes as UTF-8 text. */
    String readText(int length, String field) {
        requireLength(length, field);
        String value = decodeUtf8(buffer.position(), length, field);
        buffer.position(buffer.position() + length);
        return value;
    }

    byte[] readBytes(int length, String field) {
        requireLength(length, field);
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    int remaining() {
        return buffer.remaining();
    }

    int position() {
        return buffer.position();
    }

    // PostgreSQL converts text to the client encoding (UTF-8 for pgjdbc) before sending it, except
    // when the database is SQL_ASCII, which stores and sends bytes unchecked. Replacing an invalid
    // byte with U+FFFD would silently change the row, so it is an error instead.
    private String decodeUtf8(int offset, int length, String field) {
        byte[] source;
        int start;
        if (buffer.hasArray()) {
            source = buffer.array();
            start = buffer.arrayOffset() + offset;
        } else {
            // Read-only buffers (what RawMessage hands out) hide their array: copy into a scratch
            // array reused for the whole message instead of allocating one per value.
            if (scratch.length < length) {
                scratch = new byte[Math.max(length, scratch.length * 2)];
            }
            buffer.get(offset, scratch, 0, length);
            source = scratch;
            start = 0;
        }
        String value = new String(source, start, length, StandardCharsets.UTF_8);
        // Fast path: only text that contains U+FFFD needs the strict check, which tells a real
        // U+FFFD in the data apart from a replaced invalid byte.
        if (value.indexOf(REPLACEMENT) >= 0) {
            requireValidUtf8(source, start, length, field, offset);
        }
        return value;
    }

    private static void requireValidUtf8(byte[] source, int start, int length, String field, int offset) {
        try {
            StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(source, start, length));
        } catch (CharacterCodingException e) {
            throw new ProtocolException(field + " at offset " + offset
                    + " is not valid UTF-8 (is the database encoding SQL_ASCII?)", e);
        }
    }

    private void requireLength(int length, String field) {
        if (length < 0) {
            throw new ProtocolException(field + " at offset " + buffer.position() + " has negative length " + length);
        }
        require(length, field);
    }

    private void require(int bytes, String field) {
        if (buffer.remaining() < bytes) {
            throw new ProtocolException("Message truncated: " + field + " at offset " + buffer.position()
                    + " needs " + bytes + " bytes, " + buffer.remaining() + " left");
        }
    }
}
