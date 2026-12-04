package dev.walstream.pgwire;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Objects;

/**
 * One message from the server, as framed on the wire: a type byte, then its body (the length that
 * followed the type is gone).
 *
 * @param type the message type, such as {@code 'R'} for authentication or {@code 'E'} for an error
 * @param body the bytes after the length; owned by this message
 */
record BackendMessage(char type, byte[] body) {

    BackendMessage {
        Objects.requireNonNull(body, "body");
    }

    /** The body as a big-endian buffer at its start, without copying. */
    ByteBuffer buffer() {
        return ByteBuffer.wrap(body);
    }

    /** Reads a NUL-terminated UTF-8 string at the buffer's position, and moves past the NUL. */
    static String cString(ByteBuffer buffer) throws SQLException {
        int start = buffer.position();
        int end = start;
        while (end < buffer.limit() && buffer.get(end) != 0) {
            end++;
        }
        if (end == buffer.limit()) {
            throw Failures.protocol("a string without its terminating NUL");
        }
        String value = new String(buffer.array(), buffer.arrayOffset() + start, end - start, StandardCharsets.UTF_8);
        buffer.position(end + 1);
        return value;
    }
}
