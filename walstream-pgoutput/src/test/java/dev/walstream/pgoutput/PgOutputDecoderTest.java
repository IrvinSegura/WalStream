package dev.walstream.pgoutput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.pgoutput.PgOutputMessage.Begin;
import dev.walstream.pgoutput.PgOutputMessage.Insert;
import dev.walstream.pgoutput.PgOutputMessage.LogicalMessage;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.StreamAbort;
import dev.walstream.pgoutput.PgOutputMessage.StreamCommit;
import dev.walstream.pgoutput.PgOutputMessage.StreamStart;
import dev.walstream.pgoutput.PgOutputMessage.StreamStop;
import dev.walstream.pgoutput.PgOutputMessage.Streamed;
import dev.walstream.pgoutput.PgOutputMessage.Truncate;
import dev.walstream.pgoutput.PgOutputMessage.Type;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Edge cases and corrupt input; real messages are covered by {@link GoldenFilesTest}. */
class PgOutputDecoderTest {

    private final PgOutputDecoder decoder = new PgOutputDecoder();

    @Test
    void decodesAStreamBlockWhoseChangesCarryTheirTransaction() {
        byte[] start = MessageBytes.type('S').int32(900).int8(1).build();
        byte[] insert = MessageBytes.type('I').int32(901).int32(16_391).int8('N').int16(1).text("1").build();
        byte[] message = MessageBytes.type('M').int32(900).int8(1).int64(5).cstring("p").int32(1).int8('x').build();
        byte[] stop = MessageBytes.type('E').build();

        assertThat(decoder.decode(start)).isEqualTo(new StreamStart(900, true));
        Streamed change = (Streamed) decoder.decode(insert);
        assertThat(change.xid()).isEqualTo(901);
        assertThat(((Insert) change.change()).relationOid()).isEqualTo(16_391);
        assertThat(((Streamed) decoder.decode(message)).change()).isInstanceOf(LogicalMessage.class);
        assertThat(decoder.decode(stop)).isEqualTo(new StreamStop());

        // Outside the block, a change has no transaction id again.
        byte[] plain = MessageBytes.type('I').int32(16_391).int8('N').int16(1).text("1").build();
        assertThat(decoder.decode(plain)).isInstanceOf(Insert.class);
    }

    @Test
    void decodesAStreamCommitAndAbort() {
        byte[] commit = MessageBytes.type('c').int32(900).int8(0).int64(0x10).int64(0x20).int64(0).build();
        byte[] abort = MessageBytes.type('A').int32(900).int32(901).build();
        byte[] wholeAbort = MessageBytes.type('A').int32(900).int32(900).build();

        assertThat(decoder.decode(commit)).isEqualTo(new StreamCommit(900, 0, new Lsn(0x10),
                new Lsn(0x20), Instant.parse("2000-01-01T00:00:00Z")));
        assertThat(((StreamAbort) decoder.decode(abort)).wholeTransaction()).isFalse();
        assertThat(((StreamAbort) decoder.decode(wholeAbort)).wholeTransaction()).isTrue();
    }

    @Test
    void rejectsMessagesThatDoNotBelongInOrOutsideAStreamBlock() {
        byte[] start = MessageBytes.type('S').int32(900).int8(1).build();
        byte[] begin = MessageBytes.type('B').int64(1).int64(0).int32(1).build();

        assertThatThrownBy(() -> decoder.decode(MessageBytes.type('E').build()))
                .isInstanceOf(ProtocolException.class).hasMessageContaining("outside a stream block");
        decoder.decode(start);
        assertThatThrownBy(() -> decoder.decode(begin))
                .isInstanceOf(ProtocolException.class).hasMessageContaining("inside a stream block");
    }

    @Test
    void readsOidsAndXidsAsUnsigned() {
        byte[] insert = MessageBytes.type('I').int32(0xFFFF_FFFE).int8('N').int16(0).build();
        byte[] begin = MessageBytes.type('B').int64(1).int64(0).int32(0xFFFF_FFFF).build();

        assertThat(((Insert) decoder.decode(insert)).relationOid()).isEqualTo(4_294_967_294L);
        assertThat(((Begin) decoder.decode(begin)).xid()).isEqualTo(4_294_967_295L);
    }

    @Test
    void convertsPostgresTimestampsIncludingBefore2000() {
        byte[] epoch = MessageBytes.type('B').int64(1).int64(0).int32(1).build();
        byte[] before = MessageBytes.type('B').int64(1).int64(-1).int32(1).build();

        assertThat(((Begin) decoder.decode(epoch)).commitTime()).isEqualTo(Instant.parse("2000-01-01T00:00:00Z"));
        assertThat(((Begin) decoder.decode(before)).commitTime())
                .isEqualTo(Instant.parse("1999-12-31T23:59:59.999999Z"));
    }

    @Test
    void decodesBinaryColumns() {
        byte[] insert = MessageBytes.type('I').int32(1).int8('N').int16(1)
                .int8('b').int32(2).bytes(new byte[] {(byte) 0xCA, (byte) 0xFE}).build();

        assertThat(((Insert) decoder.decode(insert)).newTuple().get(0))
                .isEqualTo(TupleValue.Binary.of(new byte[] {(byte) 0xCA, (byte) 0xFE}));
    }

    @Test
    void namesTheCatalogSchemaThatTheServerLeavesEmpty() {
        byte[] type = MessageBytes.type('Y').int32(16).cstring("").cstring("bool").build();
        byte[] relation = MessageBytes.type('R').int32(1).cstring("").cstring("pg_class").int8('n').int16(0).build();

        assertThat(((Type) decoder.decode(type)).schema()).isEqualTo("pg_catalog");
        assertThat(((Relation) decoder.decode(relation)).tableId().toString()).isEqualTo("pg_catalog.pg_class");
    }

    @Test
    void decodesAnEmptyTruncateAndMessage() {
        byte[] truncate = MessageBytes.type('T').int32(0).int8(0).build();
        byte[] message = MessageBytes.type('M').int8(0).int64(5).cstring("").int32(0).build();

        assertThat(decoder.decode(truncate)).isEqualTo(new Truncate(List.of(), false, false));
        assertThat(((LogicalMessage) decoder.decode(message)).content()).isEmpty();
    }

    @Test
    void readsFromTheBufferPositionWithoutMovingIt() {
        byte[] golden = GoldenFilesTest.golden("insert");
        ByteBuffer buffer = ByteBuffer.allocate(golden.length + 3);
        buffer.put(new byte[] {9, 9, 9}).put(golden).position(3);

        PgOutputMessage decoded = decoder.decode(buffer.asReadOnlyBuffer().position(3));

        assertThat(decoded).isEqualTo(decoder.decode(golden));
        assertThat(buffer.position()).isEqualTo(3);
    }

    @Test
    void rejectsAnEmptyMessage() {
        assertThatThrownBy(() -> decoder.decode(new byte[0]))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("message type");
    }

    @ParameterizedTest
    // Two-phase commit messages (protocol 3), and garbage.
    @ValueSource(chars = {'P', 'K', 'r', 'x', 0})
    void rejectsMessageTypesOutsideProtocols1And2(char type) {
        assertThatThrownBy(() -> decoder.decode(new byte[] {(byte) type}))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unsupported message type");
    }

    @Test
    void rejectsEveryTruncationOfARealMessage() {
        for (String name : new String[] {"begin", "commit", "relation", "update-key", "truncate", "origin",
                "message-transactional"}) {
            byte[] golden = GoldenFilesTest.golden(name);
            for (int length = 1; length < golden.length; length++) {
                byte[] truncated = Arrays.copyOf(golden, length);
                assertThatThrownBy(() -> decoder.decode(truncated))
                        .as("%s cut to %d bytes", name, length)
                        .isInstanceOf(ProtocolException.class);
            }
        }
    }

    @Test
    void rejectsTrailingBytes() {
        byte[] golden = GoldenFilesTest.golden("commit");
        byte[] longer = Arrays.copyOf(golden, golden.length + 1);

        assertThatThrownBy(() -> decoder.decode(longer))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("1 unexpected bytes after the C message");
    }

    @Test
    void rejectsAnUnknownColumnKind() {
        byte[] insert = MessageBytes.type('I').int32(1).int8('N').int16(1).int8('z').build();

        assertThatThrownBy(() -> decoder.decode(insert)).isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unknown tuple column kind 'z' at offset 8");
    }

    @Test
    void rejectsAWrongTupleMarker() {
        byte[] insert = MessageBytes.type('I').int32(1).int8('K').int16(0).build();
        byte[] update = MessageBytes.type('U').int32(1).int8('K').int16(0).int8('K').int16(0).build();
        byte[] delete = MessageBytes.type('D').int32(1).int8('N').int16(0).build();

        assertThatThrownBy(() -> decoder.decode(insert)).hasMessageContaining("Expected new tuple marker 'N'");
        assertThatThrownBy(() -> decoder.decode(update)).hasMessageContaining("Expected new tuple marker 'N'");
        assertThatThrownBy(() -> decoder.decode(delete)).hasMessageContaining("Expected old tuple marker");
    }

    @Test
    void rejectsAnUnknownReplicaIdentity() {
        byte[] relation = MessageBytes.type('R').int32(1).cstring("public").cstring("t").int8('x').int16(0).build();

        assertThatThrownBy(() -> decoder.decode(relation)).isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unknown replica identity 'x'");
    }

    @Test
    void rejectsAStringWithoutTerminator() {
        byte[] origin = MessageBytes.type('O').int64(1).bytes("unterminated".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> decoder.decode(origin)).hasMessageContaining("origin name at offset 9 has no NUL");
    }

    @Test
    void rejectsTextThatIsNotUtf8InsteadOfReplacingIt() {
        // Latin-1 'é', as a SQL_ASCII database would send it.
        byte[] insert = MessageBytes.type('I').int32(1).int8('N').int16(1)
                .int8('t').int32(1).bytes(new byte[] {(byte) 0xE9}).build();

        assertThatThrownBy(() -> decoder.decode(ByteBuffer.wrap(insert).asReadOnlyBuffer()))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("text value at offset 13 is not valid UTF-8");
    }

    @Test
    void keepsARealReplacementCharacter() {
        byte[] insert = MessageBytes.type('I').int32(1).int8('N').int16(1).text("a�b").build();

        assertThat(((Insert) decoder.decode(insert)).newTuple().get(0)).isEqualTo(new TupleValue.Text("a�b"));
    }

    @Test
    void decodesTheSameFromReadOnlyBuffers() {
        for (String name : new String[] {"relation", "update-key", "update-full", "origin", "type"}) {
            byte[] golden = GoldenFilesTest.golden(name);

            assertThat(decoder.decode(ByteBuffer.wrap(golden).asReadOnlyBuffer())).isEqualTo(decoder.decode(golden));
        }
    }

    @Test
    void neverTrustsALengthBeforeCheckingIt() {
        byte[] negative = MessageBytes.type('I').int32(1).int8('N').int16(1).int8('t').int32(-1).build();
        byte[] huge = MessageBytes.type('I').int32(1).int8('N').int16(1).int8('t').int32(Integer.MAX_VALUE).build();
        byte[] columns = MessageBytes.type('I').int32(1).int8('N').int16(Short.MAX_VALUE).build();
        byte[] relations = MessageBytes.type('T').int32(Integer.MAX_VALUE).int8(0).build();
        byte[] content = MessageBytes.type('M').int8(1).int64(1).cstring("p").int32(Integer.MAX_VALUE).build();

        assertThatThrownBy(() -> decoder.decode(negative)).hasMessageContaining("negative length -1");
        assertThatThrownBy(() -> decoder.decode(huge)).hasMessageContaining("Message truncated");
        assertThatThrownBy(() -> decoder.decode(columns)).hasMessageContaining("Column count 32767 does not fit");
        assertThatThrownBy(() -> decoder.decode(relations)).hasMessageContaining("Truncate lists 2147483647");
        assertThatThrownBy(() -> decoder.decode(content)).hasMessageContaining("Message truncated");
    }
}
