package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import org.junit.jupiter.api.Test;

class RawMessageTest {

    private static final Lsn AT = Lsn.parse("0/1BE8630");

    @Test
    void readsTheTypeFromTheFirstByte() {
        RawMessage message = RawMessage.of(AT, new byte[] {'I', 0, 0});

        assertThat(message.type()).isEqualTo('I');
        assertThat(message.size()).isEqualTo(3);
        assertThat(message.walStart()).isEqualTo(AT);
    }

    @Test
    void copiesTheBytesItIsGiven() {
        byte[] bytes = {'B', 1};
        RawMessage message = RawMessage.of(AT, bytes);

        bytes[1] = 99;

        assertThat(message.data()).containsExactly('B', 1);
    }

    @Test
    void cannotBeChangedThroughItsAccessors() {
        RawMessage message = RawMessage.of(AT, new byte[] {'C', 7});

        message.data()[1] = 99;
        ByteBuffer buffer = message.buffer();

        assertThat(message.data()).containsExactly('C', 7);
        assertThat(buffer.position()).isZero();
        assertThatThrownBy(() -> buffer.put(1, (byte) 99)).isInstanceOf(ReadOnlyBufferException.class);
    }

    @Test
    void readsTypesAboveSevenBitsAsUnsigned() {
        assertThat(RawMessage.of(AT, new byte[] {(byte) 0xC3}).type()).isEqualTo((char) 0xC3);
    }

    @Test
    void rejectsAnEmptyMessage() {
        assertThatIllegalArgumentException().isThrownBy(() -> RawMessage.of(AT, new byte[0]));
    }

    @Test
    void comparesByPositionAndBytes() {
        RawMessage message = RawMessage.of(AT, new byte[] {'I', 1});

        assertThat(message)
                .isEqualTo(RawMessage.of(AT, new byte[] {'I', 1}))
                .hasSameHashCodeAs(RawMessage.of(AT, new byte[] {'I', 1}))
                .isNotEqualTo(RawMessage.of(AT, new byte[] {'I', 2}))
                .isNotEqualTo(RawMessage.of(Lsn.ZERO, new byte[] {'I', 1}));
        assertThat(message.toString()).contains("type=I", "size=2");
    }
}
