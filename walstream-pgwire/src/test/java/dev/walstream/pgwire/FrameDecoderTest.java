package dev.walstream.pgwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.TooLongFrameException;
import org.junit.jupiter.api.Test;

class FrameDecoderTest {

    private static final int CHUNK_BYTES = 64 * 1024;

    @Test
    void assemblesALargeMessageThatArrivesInPieces() {
        FrameDecoder decoder = new FrameDecoder();
        decoder.allowLargeMessages();
        EmbeddedChannel channel = new EmbeddedChannel(decoder);
        byte[] body = new byte[20 << 20];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) i;
        }
        byte[] wire = frame('d', body);

        for (int offset = 0; offset < wire.length; offset += CHUNK_BYTES) {
            channel.writeInbound(Unpooled.wrappedBuffer(wire, offset, Math.min(CHUNK_BYTES, wire.length - offset)));
        }

        ByteBuf decoded = channel.readInbound();
        try {
            assertThat(decoded.readByte()).isEqualTo((byte) 'd');
            assertThat(decoded.readInt()).isEqualTo(4 + body.length);
            byte[] read = new byte[decoded.readableBytes()];
            decoded.readBytes(read);
            assertThat(read).isEqualTo(body);
        } finally {
            decoded.release();
        }
        assertThat(channel.finish()).isFalse();
    }

    @Test
    void refusesALargeMessageUntilTheStartupIsDone() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());
        ByteBuf header = Unpooled.buffer(5).writeByte('S').writeInt(FrameDecoder.STARTUP_MAX_BYTES + 4);

        assertThatThrownBy(() -> channel.writeInbound(header)).isInstanceOf(TooLongFrameException.class);
    }

    private static byte[] frame(char type, byte[] body) {
        ByteBuf frame = Unpooled.buffer(1 + 4 + body.length);
        frame.writeByte(type).writeInt(4 + body.length).writeBytes(body);
        return frame.array();
    }
}
