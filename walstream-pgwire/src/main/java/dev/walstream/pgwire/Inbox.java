package dev.walstream.pgwire;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import java.sql.SQLException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hands the server's messages from the event loop to the one thread that reads them.
 *
 * <p>The event loop only frames and copies: every decision is the reader's. An {@code XLogData}
 * becomes an {@link XLogData} straight away, so its payload is copied once. Past
 * {@link #PAUSE_BYTES} of unread messages the channel stops reading the socket, so a slow reader
 * holds the server back through TCP rather than filling the heap; it reads again below
 * {@link #RESUME_BYTES}. Each message counts its bytes plus {@link #OVERHEAD_BYTES}, what holding
 * it costs besides, so a flood of empty messages pauses reading too.
 *
 * <p>Once the connection closes or fails, the messages that came before are still read, then
 * every read fails.
 */
final class Inbox extends ChannelInboundHandlerAdapter {

    static final long PAUSE_BYTES = 16L << 20;
    static final long RESUME_BYTES = 4L << 20;
    // About what a queued message costs the heap besides its bytes: its objects and queue node.
    static final int OVERHEAD_BYTES = 64;
    // CopyData (d) holding XLogData (w): its header is the type, then three 8-byte fields.
    private static final int XLOG_DATA_HEADER = 1 + 8 + 8 + 8;
    // How often a waiting reader looks again for a closed connection.
    private static final long WAIT_SLICE_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final LinkedBlockingQueue<Object> queue = new LinkedBlockingQueue<>();
    private final AtomicLong queuedBytes = new AtomicLong();
    private volatile Channel channel;
    // A message a wait took off the queue, for the next poll: only the reader touches it.
    private Object waitedFor;
    private volatile Throwable failure;
    private volatile boolean closed;

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        channel = ctx.channel();
        super.channelActive(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf frame = (ByteBuf) msg;
        try {
            char type = (char) frame.readUnsignedByte();
            frame.skipBytes(4);
            Object message;
            int size = frame.readableBytes();
            if (type == 'd' && size >= XLOG_DATA_HEADER && frame.getByte(frame.readerIndex()) == 'w') {
                frame.skipBytes(1);
                long walStart = frame.readLong();
                long walEnd = frame.readLong();
                long sendTime = frame.readLong();
                byte[] data = new byte[frame.readableBytes()];
                frame.readBytes(data);
                message = new XLogData(walStart, walEnd, sendTime, data);
            } else {
                byte[] body = new byte[size];
                frame.readBytes(body);
                message = new BackendMessage(type, body);
            }
            queue.add(message);
            if (queuedBytes.addAndGet(OVERHEAD_BYTES + size) > PAUSE_BYTES) {
                ctx.channel().config().setAutoRead(false);
                // The reader may have drained the queue between the count and the pause, and seen
                // reading still on: it would never turn it on again.
                if (queuedBytes.get() < RESUME_BYTES) {
                    ctx.channel().config().setAutoRead(true);
                }
            }
        } finally {
            frame.release();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (failure == null) {
            failure = cause;
        }
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        closed = true;
        super.channelInactive(ctx);
    }

    /** The next message, or null when none has arrived. */
    Object poll() throws SQLException {
        if (waitedFor != null) {
            Object message = waitedFor;
            waitedFor = null;
            return message;
        }
        Object message = queue.poll();
        if (message != null) {
            taken(message);
            return message;
        }
        if (closed || failure != null) {
            // Something may have arrived between the poll and the check.
            message = queue.poll();
            if (message != null) {
                taken(message);
                return message;
            }
            throw ended();
        }
        return null;
    }

    /**
     * Waits until a message has arrived or the connection ended, at most {@code nanos}, without
     * taking it: the next {@link #poll()} returns it.
     */
    void awaitMessage(long nanos) throws InterruptedException {
        if (waitedFor != null || !queue.isEmpty() || closed || failure != null) {
            return;
        }
        Object message = queue.poll(nanos, TimeUnit.NANOSECONDS);
        if (message != null) {
            taken(message);
            waitedFor = message;
        }
    }

    /**
     * The next message, waiting until {@code deadline} ({@link System#nanoTime()}) at most.
     *
     * @throws SQLException with SQLSTATE {@code 08006} if none came in time, or the connection ended
     */
    Object take(long deadline, String waitingFor) throws SQLException, InterruptedException {
        while (true) {
            // Checked first, so a server that keeps sending cannot hold the reader past the deadline.
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw Failures.connectionFailure("The server did not answer in time while " + waitingFor, null);
            }
            Object message = poll();
            if (message != null) {
                return message;
            }
            message = queue.poll(Math.min(remaining, WAIT_SLICE_NANOS), TimeUnit.NANOSECONDS);
            if (message != null) {
                taken(message);
                return message;
            }
        }
    }

    private void taken(Object message) {
        long size = OVERHEAD_BYTES + switch (message) {
            case XLogData data -> XLOG_DATA_HEADER + data.data().length;
            case BackendMessage backend -> backend.body().length;
            default -> 0;
        };
        Channel current = channel;
        if (queuedBytes.addAndGet(-size) < RESUME_BYTES && current != null && !current.config().isAutoRead()) {
            current.config().setAutoRead(true);
        }
    }

    private SQLException ended() {
        Throwable cause = failure;
        return Failures.connectionFailure(cause == null ? "The server closed the connection"
                : "The connection to the server failed: " + cause, cause);
    }
}
