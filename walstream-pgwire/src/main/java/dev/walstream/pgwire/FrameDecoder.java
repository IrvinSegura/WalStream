package dev.walstream.pgwire;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.TooLongFrameException;

/**
 * Cuts the server's byte stream into messages: a type byte, then a length that counts itself.
 *
 * <p>Until the server is ready for queries, a message may be at most {@link #STARTUP_MAX_BYTES}:
 * a peer that has not authenticated cannot make the client buffer a gigabyte. After that, up to
 * {@link ReplicationConnection#MAX_MESSAGE_BYTES}.
 *
 * <p>A message larger than what has arrived gets room for it in growing steps that at least
 * double, so a large message is copied a few times as it arrives rather than once per 4 MiB.
 */
final class FrameDecoder extends LengthFieldBasedFrameDecoder {

    // Generous for an error, notice or parameter during the startup; libpq allows 30,000 bytes.
    static final int STARTUP_MAX_BYTES = 1 << 20;
    private static final int HEADER_BYTES = 1 + 4;
    private static final int SMALLEST_STEP = 1 << 22;

    private volatile int maxBytes = STARTUP_MAX_BYTES;

    FrameDecoder() {
        super(ReplicationConnection.MAX_MESSAGE_BYTES, 1, 4, -4, 0);
    }

    /** Allows messages up to {@link ReplicationConnection#MAX_MESSAGE_BYTES}, once the startup is done. */
    void allowLargeMessages() {
        maxBytes = ReplicationConnection.MAX_MESSAGE_BYTES;
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        if (in.readableBytes() >= HEADER_BYTES) {
            long frameBytes = 1 + in.getUnsignedInt(in.readerIndex() + 1);
            if (frameBytes > maxBytes) {
                throw new TooLongFrameException("A message of " + frameBytes + " bytes, more than the "
                        + maxBytes + " allowed now");
            }
            long missing = frameBytes - in.readableBytes();
            if (missing > in.writableBytes()) {
                int step = (int) Math.min(missing, Math.max(in.capacity(), SMALLEST_STEP));
                // A buffer that cannot grow (a slice) is left for the cumulator to replace.
                if (step <= in.maxWritableBytes()) {
                    in.ensureWritable(step);
                }
            }
        }
        return super.decode(ctx, in);
    }
}
