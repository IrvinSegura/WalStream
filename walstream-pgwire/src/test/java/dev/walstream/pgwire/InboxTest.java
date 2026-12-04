package dev.walstream.pgwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

class InboxTest {

    private static final int XLOG_DATA_PAYLOAD = 64 * 1024;

    @Test
    void stopsReadingPastItsLimitAndReadsAgainOnceDrained() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        int frames = 0;
        while (channel.config().isAutoRead()) {
            channel.writeInbound(xLogData(XLOG_DATA_PAYLOAD));
            frames++;
        }
        assertThat((long) frames * XLOG_DATA_PAYLOAD).isGreaterThan(Inbox.PAUSE_BYTES - XLOG_DATA_PAYLOAD);

        int read = 0;
        while (!channel.config().isAutoRead()) {
            assertThat(inbox.poll()).isInstanceOf(XLogData.class);
            read++;
        }

        // Reading resumes once below the lower mark, with the rest still queued.
        assertThat((long) (frames - read) * XLOG_DATA_PAYLOAD).isLessThan(Inbox.RESUME_BYTES);
        assertThat(frames - read).isPositive();
        channel.finishAndReleaseAll();
    }

    @Test
    void countsWhatEmptyMessagesCostSoAFloodOfThemPausesToo() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        long messages = 0;
        while (channel.config().isAutoRead() && messages < Inbox.PAUSE_BYTES) {
            channel.writeInbound(frame('N', new byte[0]));
            messages++;
        }

        assertThat(channel.config().isAutoRead()).isFalse();
        assertThat(messages).isLessThanOrEqualTo(Inbox.PAUSE_BYTES / Inbox.OVERHEAD_BYTES + 1);
        channel.finishAndReleaseAll();
    }

    @Test
    void handsOverWhatArrivedBeforeTheConnectionClosedThenFails() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        channel.writeInbound(frame('N', new byte[] {1}));
        channel.writeInbound(xLogData(3));
        channel.close();

        assertThat(inbox.poll()).isInstanceOfSatisfying(BackendMessage.class,
                message -> assertThat(message.type()).isEqualTo('N'));
        assertThat(inbox.poll()).isInstanceOfSatisfying(XLogData.class,
                data -> assertThat(data.data()).hasSize(3));
        assertThatThrownBy(inbox::poll).isInstanceOfSatisfying(SQLException.class,
                e -> assertThat(e.getSQLState()).isEqualTo(Failures.CONNECTION_FAILURE));
    }

    @Test
    void aWaitEndsAtItsDeadlineEvenWhileMessagesKeepComing() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        channel.writeInbound(frame('N', new byte[0]));

        assertThatThrownBy(() -> inbox.take(System.nanoTime() - 1, "testing"))
                .isInstanceOfSatisfying(SQLException.class,
                        e -> assertThat(e.getSQLState()).isEqualTo(Failures.CONNECTION_FAILURE));
        channel.finishAndReleaseAll();
    }

    @Test
    void aWaitEndsAsSoonAsAMessageArrivesAndLeavesItForTheNextPoll() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        // The channel is not thread-safe: the writer is done with it before this thread touches it again.
        CompletableFuture<Void> written = CompletableFuture.runAsync(() -> {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            channel.writeInbound(xLogData(2));
        });
        long started = System.nanoTime();

        inbox.awaitMessage(TimeUnit.SECONDS.toNanos(10));

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        written.get(5, TimeUnit.SECONDS);
        assertThat(inbox.poll()).isInstanceOfSatisfying(XLogData.class, data -> assertThat(data.data()).hasSize(2));
        assertThat(inbox.poll()).isNull();
        channel.finishAndReleaseAll();
    }

    @Test
    void aMessageAWaitTookComesFirstOutOfATakeToo() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        // Arrives during the wait, which takes it off the queue.
        CompletableFuture<Void> written = CompletableFuture.runAsync(() -> {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
            channel.writeInbound(frame('Z', new byte[] {'I'}));
        });
        inbox.awaitMessage(TimeUnit.SECONDS.toNanos(10));
        written.get(5, TimeUnit.SECONDS);
        channel.writeInbound(frame('N', new byte[0]));

        // As closing reads until ready: the message the wait took must not be skipped.
        assertThat(inbox.take(System.nanoTime() + TimeUnit.SECONDS.toNanos(5), "testing"))
                .isInstanceOfSatisfying(BackendMessage.class, message -> assertThat(message.type()).isEqualTo('Z'));
        channel.finishAndReleaseAll();
    }

    @Test
    void aWaitDoesNotWaitWhenTheConnectionEnded() throws Exception {
        Inbox inbox = new Inbox();
        EmbeddedChannel channel = new EmbeddedChannel(inbox);
        channel.close();
        long started = System.nanoTime();

        inbox.awaitMessage(TimeUnit.SECONDS.toNanos(10));

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        assertThatThrownBy(inbox::poll).isInstanceOf(SQLException.class);
    }

    // A CopyData frame holding XLogData with a payload of the given size, as the frame decoder passes it on.
    private static ByteBuf xLogData(int payload) {
        byte[] body = new byte[1 + 8 + 8 + 8 + payload];
        body[0] = 'w';
        return frame('d', body);
    }

    private static ByteBuf frame(char type, byte[] body) {
        ByteBuf frame = Unpooled.buffer(1 + 4 + body.length);
        frame.writeByte(type);
        frame.writeInt(4 + body.length);
        frame.writeBytes(body);
        return frame;
    }
}
