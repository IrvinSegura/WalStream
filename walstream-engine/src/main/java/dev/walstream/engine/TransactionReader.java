package dev.walstream.engine;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.pgoutput.HexDump;
import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pgoutput.PgOutputMessage;
import dev.walstream.pgoutput.ProtocolException;
import dev.walstream.pipeline.SchemaRegistry;
import dev.walstream.pipeline.TransactionAssembler;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.TableChunkReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Turns the raw messages of one stream into transactions: decodes each one and assembles them.
 * An error names the message that caused it, which the decoder and the assembler do not know.
 *
 * <p>The watermarks of on-demand table snapshots, transactional logical messages with prefix
 * {@value TableChunkReader#WATERMARK_PREFIX}, come with the transaction that wrote them, also
 * when it was streamed while in progress (protocol 2).
 *
 * <p>Not thread-safe: one instance follows one stream.
 */
final class TransactionReader {

    // Enough to see the message type, the table and the first columns, without copying a whole
    // row (possibly personal data, possibly megabytes) into the error output and its logs.
    static final int ERROR_DUMP_BYTES = 256;

    private final PgOutputDecoder decoder = new PgOutputDecoder();
    private final TransactionAssembler assembler;
    private final long maxTransactionBytes;
    // The watermarks of the transaction being assembled.
    private final List<String> watermarks = new ArrayList<>(0);
    // The bytes of the messages of the transaction being assembled.
    private long transactionBytes;
    // Protocol 2: what each transaction streamed while in progress holds so far, the sum of their
    // bytes, and the one whose stream block is open (null outside one).
    private final Map<Long, Streamed> streamed = new HashMap<>();
    private long streamedBytes;
    private Long streamingXid;

    /**
     * @param database the source database, which events name in their source
     * @param types types the column values
     * @param maxTransactionBytes the most message bytes one transaction may hold; 0 for no limit
     */
    TransactionReader(String database, TypeConverter types, long maxTransactionBytes) {
        this.assembler = new TransactionAssembler(database, new SchemaRegistry(), types);
        this.maxTransactionBytes = maxTransactionBytes;
    }

    /** With {@code int8} as numbers and no limit on a transaction's size. */
    TransactionReader(String database) {
        this(database, new TypeConverter(), 0);
    }

    /**
     * Takes the next message of the stream.
     *
     * @return the transaction it completes, if it is a {@code Commit}
     * @throws ProtocolException if the message cannot be decoded; the message shows its start in hex
     * @throws IllegalStateException if the message cannot become events
     * @throws TransactionTooLargeException if the message, or what the open transaction and the
     *     transactions streamed while in progress hold together, is larger than the limit
     */
    Optional<CompletedTransaction> read(RawMessage message) {
        countBytes(message);
        PgOutputMessage decoded = decode(message);
        Optional<Streamed> committedStream = trackStreams(decoded);
        Optional<TransactionBatch> completed = assemble(decoded, message);
        long bytes = transactionBytes;
        if (!assembler.inTransaction()) {
            transactionBytes = 0; // a commit, or a message outside any transaction
        }
        if (committedStream.isPresent()) {
            Streamed stream = committedStream.get();
            return completed.map(batch -> new CompletedTransaction(batch, stream.watermarks, stream.bytes));
        }
        if (completed.isEmpty()) {
            return Optional.empty();
        }
        CompletedTransaction transaction = new CompletedTransaction(completed.get(), watermarks, bytes);
        watermarks.clear();
        return Optional.of(transaction);
    }

    /**
     * A transaction of the stream.
     *
     * @param batch its changes
     * @param watermarks the contents of the snapshot watermarks it wrote, in order; usually none
     * @param bytes the bytes of its {@code pgoutput} messages
     */
    record CompletedTransaction(TransactionBatch batch, List<String> watermarks, long bytes) {

        CompletedTransaction {
            Objects.requireNonNull(batch, "batch");
            watermarks = List.copyOf(watermarks);
            if (bytes < 0) {
                throw new IllegalArgumentException("bytes must not be negative, got " + bytes);
            }
        }

        CompletedTransaction(TransactionBatch batch, List<String> watermarks) {
            this(batch, watermarks, 0);
        }
    }

    // Before decoding: the decoder and the assembler copy the message again. A message inside a
    // stream block counts towards its streamed transaction. The limit is on what is held at once:
    // the open transaction and every streamed one in progress, which may interleave.
    private void countBytes(RawMessage message) {
        if (streamingXid != null) {
            streamed.computeIfAbsent(streamingXid, xid -> new Streamed()).bytes += message.size();
            streamedBytes += message.size();
        } else {
            transactionBytes += message.size();
        }
        long held = transactionBytes + streamedBytes;
        if (maxTransactionBytes > 0 && held > maxTransactionBytes) {
            throw new TransactionTooLargeException(message.walStart(), held, maxTransactionBytes);
        }
    }

    // Follows the stream blocks and the watermarks; what a streamed transaction held, on its commit.
    private Optional<Streamed> trackStreams(PgOutputMessage decoded) {
        switch (decoded) {
            case PgOutputMessage.StreamStart start -> streamingXid = start.xid();
            case PgOutputMessage.StreamStop ignored -> streamingXid = null;
            case PgOutputMessage.StreamCommit commit -> {
                return Optional.ofNullable(forget(commit.xid()));
            }
            case PgOutputMessage.StreamAbort abort when abort.wholeTransaction() -> forget(abort.xid());
            case PgOutputMessage.Streamed change when isWatermark(change.change()) -> streamed
                    .computeIfAbsent(streamingXid, xid -> new Streamed()).watermarks.add(watermark(change.change()));
            default -> {
                if (isWatermark(decoded)) {
                    watermarks.add(watermark(decoded));
                }
            }
        }
        return Optional.empty();
    }

    private Streamed forget(long xid) {
        Streamed stream = streamed.remove(xid);
        if (stream != null) {
            streamedBytes -= stream.bytes;
        }
        return stream;
    }

    private static boolean isWatermark(PgOutputMessage message) {
        return message instanceof PgOutputMessage.LogicalMessage logical && logical.transactional()
                && logical.prefix().equals(TableChunkReader.WATERMARK_PREFIX);
    }

    private static String watermark(PgOutputMessage message) {
        return new String(((PgOutputMessage.LogicalMessage) message).content(), StandardCharsets.UTF_8);
    }

    /** What a transaction streamed while in progress holds until its commit. */
    private static final class Streamed {
        long bytes;
        final List<String> watermarks = new ArrayList<>(0);
    }

    private PgOutputMessage decode(RawMessage message) {
        try {
            return decoder.decode(message.buffer());
        } catch (ProtocolException e) {
            throw new ProtocolException("Cannot decode the " + message.size() + "-byte message at "
                    + message.walStart() + ": " + e.getMessage() + "\n"
                    + HexDump.format(message.data(), ERROR_DUMP_BYTES), e);
        }
    }

    // No hex dump here: these errors are about the values, which are row data.
    private Optional<TransactionBatch> assemble(PgOutputMessage decoded, RawMessage message) {
        try {
            return assembler.process(decoded);
        } catch (IllegalStateException | IllegalArgumentException e) {
            throw new IllegalStateException("Cannot turn the '" + message.type() + "' message at "
                    + message.walStart() + " into events: " + e.getMessage(), e);
        }
    }
}
