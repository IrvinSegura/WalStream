package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/**
 * One undecoded {@code pgoutput} message, exactly as it arrived in an {@code XLogData} frame.
 *
 * <p>Immutable: the bytes cannot be changed after the message is created.
 */
public final class RawMessage {

    private final Lsn walStart;
    private final byte[] data;

    private RawMessage(Lsn walStart, byte[] data) {
        this.walStart = Objects.requireNonNull(walStart, "walStart");
        this.data = Objects.requireNonNull(data, "data");
        if (data.length == 0) {
            throw new IllegalArgumentException("A pgoutput message has at least a type byte");
        }
    }

    /**
     * @param walStart the WAL position the server sent with the message ({@code 0/0} for
     *     messages not tied to a WAL record, such as {@code Relation})
     * @param data the message bytes, copied; the first one is the message type
     */
    public static RawMessage of(Lsn walStart, byte[] data) {
        return new RawMessage(walStart, Objects.requireNonNull(data, "data").clone());
    }

    /** Takes ownership of {@code data} without copying; the caller must not touch it afterwards. */
    static RawMessage owning(Lsn walStart, byte[] data) {
        return new RawMessage(walStart, data);
    }

    public Lsn walStart() {
        return walStart;
    }

    /** The message bytes as a read-only buffer positioned at the type byte, without copying. */
    public ByteBuffer buffer() {
        return ByteBuffer.wrap(data).asReadOnlyBuffer();
    }

    /** A copy of the message bytes. */
    public byte[] data() {
        return data.clone();
    }

    public int size() {
        return data.length;
    }

    /** The message type: the first byte, such as {@code 'I'} for an insert. */
    public char type() {
        return (char) (data[0] & 0xFF);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RawMessage message
                && walStart.equals(message.walStart)
                && Arrays.equals(data, message.data);
    }

    @Override
    public int hashCode() {
        return 31 * walStart.hashCode() + Arrays.hashCode(data);
    }

    @Override
    public String toString() {
        return "RawMessage[walStart=" + walStart + ", type=" + type() + ", size=" + data.length + "]";
    }
}
