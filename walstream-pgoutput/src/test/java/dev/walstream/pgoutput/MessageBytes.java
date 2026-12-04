package dev.walstream.pgoutput;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Builds message bytes field by field, for cases no real capture covers (edges and corruption). */
final class MessageBytes {

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    static MessageBytes type(char type) {
        return new MessageBytes().int8(type);
    }

    MessageBytes int8(int value) {
        out.write(value);
        return this;
    }

    MessageBytes int16(int value) {
        return put(ByteBuffer.allocate(Short.BYTES).putShort((short) value));
    }

    MessageBytes int32(int value) {
        return put(ByteBuffer.allocate(Integer.BYTES).putInt(value));
    }

    MessageBytes int64(long value) {
        return put(ByteBuffer.allocate(Long.BYTES).putLong(value));
    }

    MessageBytes cstring(String value) {
        out.writeBytes(value.getBytes(StandardCharsets.UTF_8));
        return int8(0);
    }

    /** A {@code t} column: marker, length and UTF-8 bytes. */
    MessageBytes text(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return int8('t').int32(bytes.length).bytes(bytes);
    }

    MessageBytes bytes(byte[] bytes) {
        out.writeBytes(bytes);
        return this;
    }

    byte[] build() {
        return out.toByteArray();
    }

    private MessageBytes put(ByteBuffer buffer) {
        out.writeBytes(buffer.array());
        return this;
    }
}
