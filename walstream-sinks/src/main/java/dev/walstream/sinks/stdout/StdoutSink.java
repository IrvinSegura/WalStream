package dev.walstream.sinks.stdout;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.CharArrayWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;

/**
 * Prints each change event as one line of JSON (JSON Lines, in the {@link ChangeEventJson}
 * format), ready for {@code jq} or a log shipper.
 *
 * <p>A transaction is printed whole: its lines are built first and flushed together, so one that
 * fails halfway prints nothing rather than part of a transaction. Once {@link #deliver} returns,
 * the lines have been handed to the operating system: they survive the process being killed,
 * though not the machine losing power.
 *
 * <p>When it falls behind, the dispatcher hands it every queued transaction at once
 * ({@link GroupCommitSink}): they are printed with one flush, not one per transaction.
 *
 * <p>Not thread-safe: one instance follows one stream.
 */
public final class StdoutSink implements GroupCommitSink {

    /**
     * The output was closed, for example because the reader of a pipe exited. Fatal: nothing more
     * can be printed, so the stream stops.
     */
    public static final class OutputClosedException extends SinkException {

        private static final long serialVersionUID = 1L;

        OutputClosedException() {
            super("The output is closed", null, false, true);
        }
    }

    /** The name of a sink created without one. */
    public static final String DEFAULT_NAME = "stdout";

    private final String name;
    private final PrintWriter out;

    /** @param out where the lines go; usually standard output */
    public StdoutSink(PrintWriter out) {
        this(DEFAULT_NAME, out);
    }

    /**
     * @param name the sink's name
     * @param out where the lines go; usually standard output
     */
    public StdoutSink(String name, PrintWriter out) {
        this.name = Objects.requireNonNull(name, "name");
        this.out = Objects.requireNonNull(out, "out");
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Writes one line per event of {@code transaction}.
     *
     * @throws OutputClosedException if the output can no longer be written
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; nothing of the
     *     transaction is printed then
     */
    @Override
    public void deliver(TransactionBatch transaction) throws OutputClosedException {
        print(List.of(transaction));
    }

    /**
     * Writes one line per event of every batch, in order, with one flush for the whole group.
     * Fails like {@link #deliver}, for the whole group: nothing of it is printed if a value is
     * not valid JSON.
     */
    @Override
    public void deliverGroup(List<TransactionBatch> batches) throws OutputClosedException {
        print(batches);
    }

    private void print(List<TransactionBatch> batches) throws OutputClosedException {
        // A new buffer each time, so one huge transaction does not keep its memory afterwards.
        CharArrayWriter lines = new CharArrayWriter();
        boolean any = false;
        for (TransactionBatch batch : batches) {
            // JSON Lines ends every line with \n, also on Windows, where println would write \r\n.
            ChangeEventJson.writeLines(batch.events(), lines);
            any |= !batch.isEmpty();
        }
        if (any) {
            // Straight from the buffer, without copying the transactions' text into a String.
            try {
                lines.writeTo(out);
            } catch (IOException e) {
                // A PrintWriter never throws; its errors show up in checkError() below.
                throw new UncheckedIOException(e);
            }
            out.flush();
        }
        // PrintWriter swallows I/O errors; this is how a closed output shows up.
        if (out.checkError()) {
            throw new OutputClosedException();
        }
    }
}
