package dev.walstream.pgoutput;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class HexDumpTest {

    @Test
    void formatsLikeHexdumpCanonical() {
        byte[] bytes = "I\u0000\u0000@\u0001N\u0000\u0002t\u0000\u0000\u0000\u00011t\u0000"
                .getBytes(StandardCharsets.ISO_8859_1);

        assertThat(HexDump.format(bytes)).isEqualTo(
                "00000000  49 00 00 40 01 4e 00 02  74 00 00 00 01 31 74 00  |I..@.N..t....1t.|\n");
    }

    @Test
    void padsTheLastLineSoTheAsciiColumnLinesUp() {
        byte[] bytes = new byte[18];
        bytes[16] = 'h';
        bytes[17] = (byte) 0xFF;

        String[] lines = HexDump.format(bytes).split("\n");

        assertThat(lines).hasSize(2);
        assertThat(lines[1]).startsWith("00000010  68 ff ").endsWith(" |h.|");
        assertThat(lines[1].indexOf('|')).isEqualTo(lines[0].indexOf('|'));
    }

    @Test
    void cutsAtTheLimitAndSaysHowMuchIsLeft() {
        String[] lines = HexDump.format(new byte[40], 16).split("\n");

        assertThat(lines).hasSize(2);
        assertThat(lines[0]).startsWith("00000000  00 ");
        assertThat(lines[1]).isEqualTo("... (24 more bytes)");
    }

    @Test
    void emptyInputGivesNoLines() {
        assertThat(HexDump.format(new byte[0])).isEmpty();
    }
}
