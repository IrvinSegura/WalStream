package dev.walstream.sinks.file;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.GroupCommitSink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Appends each change event to a file as one line of JSON (JSON Lines, in the
 * {@link ChangeEventJson} format).
 *
 * <p>A batch is appended whole and forced to disk before {@link #deliver} returns, so once its
 * position is confirmed it survives a power cut. A crash mid-append leaves at most an unfinished
 * last line, which the next {@link #open} cuts off; the batch is then streamed again. After a
 * crash the file can hold the same events twice, with the same ids. The file is created
 * readable by its owner only, and a symbolic link in its place is refused (see
 * {@link AppendOnlyFile}).
 *
 * <p>When it falls behind, the dispatcher hands it every queued transaction at once
 * ({@link GroupCommitSink}), and the group is appended and forced to disk with a single
 * {@code fsync}: forcing each transaction on its own caps a sink at a few hundred transactions per
 * second on many disks.
 *
 * <p>Thread-safe, so it can be partitioned; batches from different partitions are appended one
 * after the other.
 */
public final class JsonLinesFileSink implements GroupCommitSink {

    static final int EVENTS_PER_CHUNK = 1_000;

    private final String name;
    private final AppendOnlyFile file;

    private JsonLinesFileSink(String name, AppendOnlyFile file) {
        this.name = name;
        this.file = file;
    }

    /**
     * Opens {@code path} for appending, creating it and its directory if missing.
     *
     * @param name the sink's name
     */
    public static JsonLinesFileSink open(String name, Path path) throws IOException {
        Objects.requireNonNull(name, "name");
        return new JsonLinesFileSink(name, AppendOnlyFile.open(path));
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Appends one line per event of {@code batch}.
     *
     * @throws SinkException retryable, if the file could not be written (a full disk, say);
     *     nothing of the batch is left in it. Fatal once the file may be damaged (a failed write
     *     that could not be undone, or a failed {@code fsync}): the stream stops, and it takes a
     *     restart, which cuts off any unfinished line
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; nothing is
     *     written then
     */
    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        append(lines(batch).iterator());
    }

    /**
     * Appends one line per event of every batch, in order, and forces them to disk once. The
     * whole group is turned into JSON before the file is locked, so partitions that share the file
     * do not wait for each other's serializing, only for each other's writes; memory holds the
     * group's lines, which the dispatcher bounds ({@code maxGroupEvents}). Fails like
     * {@link #deliver}, for the whole group: nothing of it is left in the file.
     */
    @Override
    public void deliverGroup(List<TransactionBatch> batches) throws SinkException {
        List<byte[]> chunks = new ArrayList<>();
        for (TransactionBatch batch : batches) {
            chunks.addAll(lines(batch));
        }
        append(chunks.iterator());
    }

    private void append(Iterator<byte[]> chunks) throws SinkException {
        try {
            file.append(chunks);
        } catch (AppendOnlyFile.DamagedFileException e) {
            // Retrying cannot help, and dead-lettering every later batch would move the stream past
            // them: only reopening the file (a restart) can.
            throw SinkException.fatal("Cannot write to " + file.path() + ": " + e.getMessage(), e);
        } catch (IOException e) {
            throw SinkException.retryable("Cannot write to " + file.path() + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void close() throws SinkException {
        try {
            file.close();
        } catch (IOException e) {
            throw new SinkException("Cannot close " + file.path() + ": " + e.getMessage(), e);
        }
    }

    /**
     * The events of {@code batch} as JSON Lines, in UTF-8, each ending with {@code \n}, in chunks
     * of up to {@value #EVENTS_PER_CHUNK} events: a transaction of millions of rows then takes
     * about its size in memory once, not again in a growing buffer and its copy.
     */
    static List<byte[]> lines(TransactionBatch batch) {
        List<ChangeEvent> events = batch.events();
        List<byte[]> chunks = new ArrayList<>(Math.ceilDiv(events.size(), EVENTS_PER_CHUNK));
        for (int start = 0; start < events.size(); start += EVENTS_PER_CHUNK) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (Writer out = new OutputStreamWriter(bytes, StandardCharsets.UTF_8)) {
                ChangeEventJson.writeLines(events.subList(start, Math.min(start + EVENTS_PER_CHUNK, events.size())), out);
            } catch (IOException e) {
                // A ByteArrayOutputStream never fails.
                throw new UncheckedIOException(e);
            }
            chunks.add(bytes.toByteArray());
        }
        return chunks;
    }
}
