package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.pgoutput.ProtocolException;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.TableChunkReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TransactionReaderTest {

    private static final Lsn AT = Lsn.parse("0/1BE8630");
    private static final Lsn END = Lsn.parse("0/1BE8660");

    private final TransactionReader reader = new TransactionReader("db");

    @Test
    void returnsATransactionOnItsCommit() {
        assertThat(reader.read(RawMessage.of(AT, begin()))).isEmpty();

        Optional<TransactionBatch> transaction = reader.read(RawMessage.of(AT, commit()))
                .map(TransactionReader.CompletedTransaction::batch);

        assertThat(transaction).hasValueSatisfying(batch -> {
            assertThat(batch.xid()).isEqualTo(762);
            assertThat(batch.commitLsn()).isEqualTo(AT);
            assertThat(batch.endLsn()).isEqualTo(END);
            assertThat(batch.isEmpty()).isTrue();
        });
    }

    @Test
    void failsATransactionLargerThanTheLimitAndCountsEachTransactionAfresh() {
        int begin = begin().length;
        int commit = commit().length;
        TransactionReader limited = new TransactionReader("db", new dev.walstream.pipeline.TypeConverter(),
                begin + commit);

        // Exactly at the limit, twice: the count starts over after each commit.
        limited.read(RawMessage.of(AT, begin()));
        assertThat(limited.read(RawMessage.of(AT, commit()))).isPresent();
        limited.read(RawMessage.of(AT, begin()));
        assertThat(limited.read(RawMessage.of(AT, commit()))).isPresent();

        limited.read(RawMessage.of(AT, begin()));
        assertThatThrownBy(() -> {
            limited.read(RawMessage.of(AT, message(true, "app", "x")));
            limited.read(RawMessage.of(AT, commit()));
        })
                .isInstanceOf(TransactionTooLargeException.class)
                .hasMessageContaining("maxTransactionBytes");
    }

    @Test
    void carriesTheSnapshotWatermarksOfTheTransactionAndNoOtherMessages() {
        reader.read(RawMessage.of(AT, begin()));
        reader.read(RawMessage.of(AT, message(true, TableChunkReader.WATERMARK_PREFIX, "low:1")));
        reader.read(RawMessage.of(AT, message(true, "someone.else", "low:2")));
        reader.read(RawMessage.of(AT, message(false, TableChunkReader.WATERMARK_PREFIX, "low:3")));

        Optional<TransactionReader.CompletedTransaction> first = reader.read(RawMessage.of(AT, commit()));
        reader.read(RawMessage.of(AT, begin()));
        Optional<TransactionReader.CompletedTransaction> second = reader.read(RawMessage.of(AT, commit()));

        assertThat(first.orElseThrow().watermarks()).isEqualTo(List.of("low:1"));
        assertThat(second.orElseThrow().watermarks()).isEmpty();
    }

    @Test
    void aStreamedTransactionCarriesItsOwnWatermarksAndBytesToItsCommit() {
        byte[] watermark = streamed(900, message(true, TableChunkReader.WATERMARK_PREFIX, "low:1"));
        reader.read(RawMessage.of(AT, streamStart(900)));
        reader.read(RawMessage.of(AT, watermark));
        reader.read(RawMessage.of(AT, streamStop()));

        // A transaction that commits in between keeps neither.
        reader.read(RawMessage.of(AT, begin()));
        TransactionReader.CompletedTransaction between = reader.read(RawMessage.of(AT, commit())).orElseThrow();
        TransactionReader.CompletedTransaction streamed = reader.read(RawMessage.of(AT, streamCommit(900)))
                .orElseThrow();

        assertThat(between.watermarks()).isEmpty();
        assertThat(between.bytes()).isEqualTo(begin().length + commit().length);
        assertThat(streamed.batch().xid()).isEqualTo(900);
        assertThat(streamed.watermarks()).isEqualTo(List.of("low:1"));
        assertThat(streamed.bytes()).isEqualTo(watermark.length + streamStop().length);
    }

    @Test
    void limitsWhatTheStreamedTransactionsInProgressHoldTogether() {
        byte[] change = streamed(900, message(true, "app", "x"));
        TransactionReader limited = new TransactionReader("db", new dev.walstream.pipeline.TypeConverter(),
                streamStart(900).length + change.length + streamStop().length);
        limited.read(RawMessage.of(AT, streamStart(900)));
        limited.read(RawMessage.of(AT, change));
        limited.read(RawMessage.of(AT, streamStop()));

        // Another transaction, streamed at the same time, is too much on top.
        limited.read(RawMessage.of(AT, streamStart(901)));
        assertThatThrownBy(() -> limited.read(RawMessage.of(AT, streamed(901, message(true, "app", "x")))))
                .isInstanceOf(TransactionTooLargeException.class);
    }

    @Test
    void namesThePositionAndShowsTheStartOfAnUndecodableMessage() {
        byte[] bytes = new byte[1000];
        bytes[0] = 'Z';
        RawMessage message = RawMessage.of(AT, bytes);

        assertThatThrownBy(() -> reader.read(message))
                .isInstanceOf(ProtocolException.class)
                .hasCauseInstanceOf(ProtocolException.class)
                .hasMessageContaining("Cannot decode the 1000-byte message at 0/1BE8630: Unsupported message type 'Z'")
                .hasMessageContaining("00000000  5a 00")
                .hasMessageContaining("(" + (1000 - TransactionReader.ERROR_DUMP_BYTES) + " more bytes)")
                .satisfies(e -> assertThat(e.getMessage().lines().count())
                        .isEqualTo(1 + TransactionReader.ERROR_DUMP_BYTES / 16 + 1));
    }

    @Test
    void namesTheMessageThatCannotBecomeAnEvent() {
        // Insert into relation 16391, a new tuple of no columns, outside a transaction.
        RawMessage insert = RawMessage.of(AT, new byte[] {'I', 0, 0, 0x40, 0x07, 'N', 0, 0});

        assertThatThrownBy(() -> reader.read(insert))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot turn the 'I' message at 0/1BE8630 into events: Insert outside a transaction");
    }

    // Begin: final LSN, commit time (microseconds since 2000-01-01), xid.
    private static byte[] begin() {
        return ByteBuffer.allocate(21).put((byte) 'B').putLong(AT.value()).putLong(0).putInt(762).array();
    }

    // Logical message: flags, its LSN, prefix (C string), content length and content.
    private static byte[] message(boolean transactional, String prefix, String content) {
        byte[] prefixBytes = prefix.getBytes(StandardCharsets.UTF_8);
        byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 1 + 8 + prefixBytes.length + 1 + 4 + contentBytes.length)
                .put((byte) 'M').put((byte) (transactional ? 1 : 0)).putLong(AT.value()).put(prefixBytes)
                .put((byte) 0).putInt(contentBytes.length).put(contentBytes).array();
    }

    // Stream Start: xid, whether it is the first block.
    private static byte[] streamStart(int xid) {
        return ByteBuffer.allocate(6).put((byte) 'S').putInt(xid).put((byte) 1).array();
    }

    private static byte[] streamStop() {
        return new byte[] {'E'};
    }

    // A change inside a stream block: its type, the (sub)transaction, then its usual fields.
    private static byte[] streamed(int xid, byte[] change) {
        return ByteBuffer.allocate(change.length + 4).put(change[0]).putInt(xid)
                .put(change, 1, change.length - 1).array();
    }

    // Stream Commit: xid, flags, commit LSN, end LSN, commit time.
    private static byte[] streamCommit(int xid) {
        return ByteBuffer.allocate(30).put((byte) 'c').putInt(xid).put((byte) 0).putLong(AT.value())
                .putLong(END.value()).putLong(0).array();
    }

    // Commit: flags, commit LSN, end LSN, commit time.
    private static byte[] commit() {
        return ByteBuffer.allocate(26).put((byte) 'C').put((byte) 0).putLong(AT.value()).putLong(END.value())
                .putLong(0).array();
    }
}
