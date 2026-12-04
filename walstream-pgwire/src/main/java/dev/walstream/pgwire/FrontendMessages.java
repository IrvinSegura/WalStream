package dev.walstream.pgwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Encodes the messages the client sends. Every one but the first two starts with a type byte. */
final class FrontendMessages {

    // Protocol 3.0: the major version in the high 16 bits.
    static final int PROTOCOL_VERSION = 3 << 16;
    // A version number no real protocol has: asks the server whether it accepts TLS.
    static final int SSL_REQUEST_CODE = 80_877_103;

    private FrontendMessages() {}

    /** The request for TLS, answered with one byte, {@code S} or {@code N}. */
    static ByteBuf sslRequest() {
        return Unpooled.buffer(8).writeInt(8).writeInt(SSL_REQUEST_CODE);
    }

    /** The startup message: the protocol version, then name and value pairs. */
    static ByteBuf startup(Map<String, String> parameters) {
        ByteBuf buffer = Unpooled.buffer().writeInt(0).writeInt(PROTOCOL_VERSION);
        parameters.forEach((name, value) -> {
            cString(buffer, name);
            cString(buffer, value);
        });
        buffer.writeByte(0);
        return buffer.setInt(0, buffer.readableBytes());
    }

    /** A password, in clear or as MD5, in a {@code PasswordMessage}. */
    static ByteBuf password(String password) {
        ByteBuf buffer = start('p');
        cString(buffer, password);
        return end(buffer);
    }

    /** The first SASL message: the mechanism and the client's first message. */
    static ByteBuf saslInitialResponse(String mechanism, byte[] data) {
        ByteBuf buffer = start('p');
        cString(buffer, mechanism);
        buffer.writeInt(data.length).writeBytes(data);
        return end(buffer);
    }

    /** A later SASL message. */
    static ByteBuf saslResponse(byte[] data) {
        return end(start('p').writeBytes(data));
    }

    /** A simple query; on a replication connection, a replication command. */
    static ByteBuf query(String sql) {
        ByteBuf buffer = start('Q');
        cString(buffer, sql);
        return end(buffer);
    }

    /**
     * A standby status update, in a {@code CopyData}: the positions written, flushed and applied,
     * the client's clock in microseconds since 2000-01-01, and whether the server should answer.
     */
    static ByteBuf standbyStatus(long written, long flushed, long applied, long clientTime) {
        return end(start('d').writeByte('r').writeLong(written).writeLong(flushed).writeLong(applied)
                .writeLong(clientTime).writeByte(0));
    }

    /** Ends the client's side of a copy. */
    static ByteBuf copyDone() {
        return end(start('c'));
    }

    /** Ends the session. */
    static ByteBuf terminate() {
        return end(start('X'));
    }

    private static ByteBuf start(char type) {
        // The length, filled in by end(): it counts itself but not the type byte.
        return Unpooled.buffer().writeByte(type).writeInt(0);
    }

    private static ByteBuf end(ByteBuf buffer) {
        return buffer.setInt(1, buffer.readableBytes() - 1);
    }

    private static void cString(ByteBuf buffer, String value) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("A protocol string must not contain NUL");
        }
        buffer.writeBytes(value.getBytes(StandardCharsets.UTF_8)).writeByte(0);
    }
}
