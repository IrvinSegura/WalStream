package dev.walstream.pgwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The bytes the client writes, the MD5 answer and the WAL positions, checked by hand. */
class EncodingTest {

    @Test
    void theStartupMessageCountsItsOwnLength() {
        Map<String, String> parameters = new LinkedHashMap<>();
        parameters.put("user", "u");

        ByteBuf startup = FrontendMessages.startup(parameters);

        // length 4, version 4, "user\0" 5, "u\0" 2, final NUL 1.
        assertThat(startup.readableBytes()).isEqualTo(16);
        assertThat(startup.getInt(0)).isEqualTo(16);
        assertThat(startup.getInt(4)).isEqualTo(196_608);
        startup.release();
    }

    @Test
    void aStandbyStatusUpdateIsCopyDataOfThirtyFourBytes() {
        ByteBuf status = FrontendMessages.standbyStatus(0x30L, 0x20L, 0x20L, 7L);

        assertThat(status.getByte(0)).isEqualTo((byte) 'd');
        assertThat(status.getInt(1)).isEqualTo(4 + 34);
        assertThat(status.getByte(5)).isEqualTo((byte) 'r');
        assertThat(status.getLong(6)).isEqualTo(0x30L);
        assertThat(status.getLong(14)).isEqualTo(0x20L);
        assertThat(status.getLong(22)).isEqualTo(0x20L);
        assertThat(status.getLong(30)).isEqualTo(7L);
        assertThat(status.getByte(38)).isZero();
        status.release();
    }

    @Test
    void aQueryIsNulTerminated() {
        ByteBuf query = FrontendMessages.query("IDENTIFY_SYSTEM");

        assertThat(ByteBufUtil.getBytes(query)).startsWith((byte) 'Q', (byte) 0, (byte) 0, (byte) 0, (byte) 20)
                .endsWith((byte) 0);
        query.release();
        assertThatIllegalArgumentException().isThrownBy(() -> FrontendMessages.query("a\0b"));
    }

    @Test
    void answersMd5AsPostgresqlExpects() {
        // md5(md5("secret" + "walstream") in hex + salt), worked out with Python's hashlib.
        assertThat(Md5Password.answer("walstream", "secret", new byte[] {1, 2, 3, 4}))
                .isEqualTo("md5deab0fa790e398b8036268155581d045");
    }

    @Test
    void writesAndReadsWalPositions() {
        assertThat(Lsns.format(0x16_B374_D848L)).isEqualTo("16/B374D848");
        assertThat(Lsns.format(0)).isEqualTo("0/0");
        assertThat(Lsns.parse("16/B374D848")).isEqualTo(0x16_B374_D848L);
        assertThat(Lsns.parse("FFFFFFFF/FFFFFFFF")).isEqualTo(-1L);
        assertThatIllegalArgumentException().isThrownBy(() -> Lsns.parse("16"));
        assertThatIllegalArgumentException().isThrownBy(() -> Lsns.parse("/1"));
        assertThatIllegalArgumentException().isThrownBy(() -> Lsns.parse("123456789/1"));
    }

    @Test
    void quotesNamesAndValuesOfReplicationCommands() {
        assertThat(ReplicationConnection.identifier("a\"b")).isEqualTo("\"a\"\"b\"");
        assertThat(ReplicationConnection.literal("it's")).isEqualTo("'it''s'");
    }

    @Test
    void readsAServerErrorWithItsState() throws SQLException {
        byte[] body = ("SFATAL\0VFATAL\0C28P01\0Mpassword authentication failed for user \"x\"\0\0")
                .getBytes(StandardCharsets.UTF_8);

        SQLException error = Failures.serverError(body);

        assertThat(error.getSQLState()).isEqualTo("28P01");
        assertThat(error.getMessage()).isEqualTo("FATAL: password authentication failed for user \"x\"");
    }
}
