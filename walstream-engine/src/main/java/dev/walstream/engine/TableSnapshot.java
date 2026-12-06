package dev.walstream.engine;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.TransactionReader.CompletedTransaction;
import dev.walstream.pipeline.SnapshotChunk;
import dev.walstream.pipeline.SnapshotVisibility;
import dev.walstream.pipeline.SnapshotWindow;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.TableChunkReader;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/**
 * One on-demand snapshot of one table while the stream goes on (ADR-0011).
 *
 * <p>Two threads meet here. Its own virtual thread reads the table chunk by chunk: it opens a
 * {@link SnapshotWindow}, writes the low watermark, reads the chunk, hands it over, writes the high
 * watermark, and waits for the stream to reach it. The reading thread of the stream calls
 * {@link #observe} with every transaction: while a window is open it records what they change, and
 * when the high watermark arrives it puts the chunk's surviving rows in that transaction's place,
 * so they reach the sinks exactly there. It is finished once every sink delivered the last chunk.
 *
 * <p>A commit becomes visible a moment after the stream can already carry it, so a transaction
 * streamed just before a window opened may still be invisible to that window's chunk: the
 * transactions that changed the table since the last chunk read (and, for the first window, the
 * last few small ones before the snapshot started) are recorded in each new window too, and the
 * window forgets those its snapshots see.
 *
 * <p>It may start after a key, where an earlier run stopped, and tells its {@link Progress} the key
 * of each chunk once every sink delivered it, so a restart reads on from there.
 *
 * <p>Anything that goes wrong fails the snapshot, never the stream. Single use.
 */
final class TableSnapshot {

    /** Hears how far a snapshot got, on its own thread; what it throws fails the snapshot. */
    interface Progress {

        /** Every row up to {@code lastKey} is delivered by every sink. */
        void delivered(List<String> lastKey) throws Exception;

        /** Every row is delivered: the snapshot finished. */
        void finished() throws Exception;

        /** Hears nothing. */
        Progress NONE = new Progress() {
            @Override
            public void delivered(List<String> lastKey) {
            }

            @Override
            public void finished() {
            }
        };
    }

    static final int DEFAULT_CHUNK_SIZE = 1_024;

    private static final String LOW_WATERMARK = "low:";
    private static final String HIGH_WATERMARK = "high:";
    // How long the reading thread waits between checks for a stop.
    private static final Duration WAIT_SLICE = Duration.ofMillis(200);
    private static final Duration STOP_WAIT = Duration.ofSeconds(5);
    // Between windows, the most transactions of the table kept for the next one; the oldest go
    // first, and are by far the likeliest to be visible to it already.
    static final int MAX_RECENT_TRANSACTIONS = 10_000;

    private final String database;
    private final TableId table;
    private final TableChunkSource chunks;
    private final int chunkSize;
    private final TypeConverter types;
    private final Supplier<Lsn> deliveredLsn;
    private final Clock clock;
    private final BiConsumer<TableId, Exception> onFailure;
    private final Instant startedAt;
    private final Optional<List<String>> startAfter;
    private final Progress progress;
    // Lets the stream skip the lock while no window is open.
    private volatile boolean windowOpen;
    // Lets the stream skip the lock once the snapshot ended.
    private volatile boolean running = true;
    // Guarded by this: the table's changes streamed while no window was open, that the latest
    // chunk's snapshot did not see, for the next window; only this table's events.
    private final ArrayDeque<TransactionBatch> recent = new ArrayDeque<>();
    // Guarded by this: the snapshot of the latest chunk read.
    private SnapshotVisibility lastChunkSaw;

    // Guarded by this.
    private SnapshotWindow window;
    private String windowId;
    private Lsn lastHighWatermarkEnd = Lsn.ZERO;
    private TableSnapshotStatus.State state = TableSnapshotStatus.State.RUNNING;
    private int chunksDone;
    private long rowsRead;
    private long rowsDropped;
    private Instant endedAt;
    private String failure;
    private Thread reader;

    /**
     * @param database the source database, which events name in their source
     * @param chunks reads the table; closed when the snapshot ends
     * @param types types the column values the chunks read
     * @param deliveredLsn up to where every sink delivered the stream
     * @param onFailure hears why the snapshot failed, on either thread; what it throws is ignored
     * @param earlier the last transactions streamed before it started, oldest first
     * @param startAfter the key to read after, where an earlier run stopped; empty from the start
     * @param progress hears how far it got
     */
    TableSnapshot(String database, TableId table, TableChunkSource chunks, int chunkSize, TypeConverter types,
            Supplier<Lsn> deliveredLsn, Clock clock, BiConsumer<TableId, Exception> onFailure,
            List<TransactionBatch> earlier, Optional<List<String>> startAfter, Progress progress) {
        this.database = Objects.requireNonNull(database, "database");
        this.table = Objects.requireNonNull(table, "table");
        this.chunks = Objects.requireNonNull(chunks, "chunks");
        if (chunkSize < 1) {
            throw new IllegalArgumentException("A chunk holds at least 1 row, got " + chunkSize);
        }
        this.chunkSize = chunkSize;
        this.types = Objects.requireNonNull(types, "types");
        this.deliveredLsn = Objects.requireNonNull(deliveredLsn, "deliveredLsn");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.onFailure = Objects.requireNonNull(onFailure, "onFailure");
        this.startedAt = clock.instant();
        this.startAfter = Objects.requireNonNull(startAfter, "startAfter");
        this.progress = Objects.requireNonNull(progress, "progress");
        earlier.forEach(this::remember);
    }

    TableSnapshot(String database, TableId table, TableChunkSource chunks, int chunkSize, TypeConverter types,
            Supplier<Lsn> deliveredLsn, Clock clock, BiConsumer<TableId, Exception> onFailure,
            List<TransactionBatch> earlier) {
        this(database, table, chunks, chunkSize, types, deliveredLsn, clock, onFailure, earlier, Optional.empty(),
                Progress.NONE);
    }

    TableSnapshot(String database, TableId table, TableChunkSource chunks, int chunkSize, TypeConverter types,
            Supplier<Lsn> deliveredLsn, Clock clock, BiConsumer<TableId, Exception> onFailure) {
        this(database, table, chunks, chunkSize, types, deliveredLsn, clock, onFailure, List.of());
    }

    /** Starts reading chunks on a virtual thread. */
    synchronized void start() {
        if (reader != null) {
            throw new IllegalStateException("A table snapshot starts only once");
        }
        reader = Thread.ofVirtual().name("walstream-table-snapshot").start(this::readChunks);
    }

    /**
     * Takes the next transaction of the stream, on the stream's reading thread.
     *
     * @return what to hand to the sinks in its place: itself, or, at a high watermark, itself with
     *     the chunk's surviving rows
     */
    TransactionBatch observe(CompletedTransaction completed) {
        if (!windowOpen) {
            if (running) {
                synchronized (this) {
                    if (window == null) {
                        remember(completed.batch());
                    }
                }
            }
            if (!windowOpen) {
                return completed.batch();
            }
        }
        RuntimeException failed;
        synchronized (this) {
            if (window == null) {
                return completed.batch();
            }
            try {
                window.record(completed.batch());
                // The low watermark needs nothing here: the window judges each change by whether
                // the chunk's snapshot saw it, not by which side of the low watermark it is on.
                if (completed.watermarks().contains(HIGH_WATERMARK + windowId)) {
                    return closeWindow(completed.batch());
                }
                return completed.batch();
            } catch (RuntimeException e) {
                failed = fail(e) ? e : null;
            }
        }
        if (failed != null) {
            report(failed);
        }
        return completed.batch();
    }

    synchronized boolean running() {
        return state == TableSnapshotStatus.State.RUNNING;
    }

    synchronized TableSnapshotStatus status() {
        return new TableSnapshotStatus(table, state, chunksDone, rowsRead, rowsDropped, startedAt,
                Optional.ofNullable(endedAt), Optional.ofNullable(failure));
    }

    /**
     * Stops it, if it still runs, and waits a moment for its thread to end. Any thread; an
     * interrupt cuts the wait short and stays set.
     */
    void stop() {
        Thread thread;
        synchronized (this) {
            if (state == TableSnapshotStatus.State.RUNNING) {
                end(TableSnapshotStatus.State.STOPPED, null);
            }
            thread = reader;
        }
        // Ends a chunk read or watermark write in progress.
        chunks.abort();
        if (thread != null) {
            try {
                thread.join(STOP_WAIT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void readChunks() {
        boolean finished = false;
        try (chunks) {
            Optional<List<String>> after = startAfter;
            // The last chunk's key and its high watermark's end, until every sink has it.
            List<String> undeliveredKey = null;
            Lsn undeliveredEnd = Lsn.ZERO;
            while (true) {
                if (undeliveredKey != null && deliveredLsn.get().compareTo(undeliveredEnd) >= 0) {
                    progress.delivered(undeliveredKey);
                    undeliveredKey = null;
                }
                String id = openWindow();
                if (id == null) {
                    return;
                }
                String lowWatermarkSnapshot = chunks.writeWatermark(LOW_WATERMARK + id);
                if (!lowWatermarkWritten(id, SnapshotVisibility.parse(lowWatermarkSnapshot))) {
                    return;
                }
                TableChunkReader.Chunk chunk = chunks.read(after, chunkSize);
                SnapshotChunk typed = SnapshotChunk.fromText(chunk.schema(), chunk.rows(),
                        SnapshotVisibility.parse(chunk.snapshot()), types);
                if (!handOverChunk(id, typed)) {
                    return;
                }
                chunks.writeWatermark(HIGH_WATERMARK + id);
                if (!awaitWindowClosed(id)) {
                    return;
                }
                if (chunk.rows().size() < chunkSize || chunk.lastKey().isEmpty()) {
                    if (awaitDelivered()) {
                        finish();
                        finished = true;
                    }
                    return;
                }
                after = chunk.lastKey();
                undeliveredKey = after.get();
                synchronized (this) {
                    undeliveredEnd = lastHighWatermarkEnd;
                }
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                synchronized (this) {
                    if (state == TableSnapshotStatus.State.RUNNING) {
                        end(TableSnapshotStatus.State.STOPPED, null);
                    }
                }
                return;
            }
            boolean failed;
            synchronized (this) {
                failed = fail(e);
            }
            if (failed) {
                report(e);
            }
        } finally {
            // Every way out above ends it; only an Error gets here still running.
            synchronized (this) {
                if (state == TableSnapshotStatus.State.RUNNING) {
                    end(TableSnapshotStatus.State.FAILED, "The snapshot's thread ended unexpectedly");
                }
            }
            if (finished) {
                reportFinished();
            }
        }
    }

    // After the chunk reader closed: what comes next may open another one. The snapshot is
    // finished either way; a failure here only means a restart reads its last chunk again.
    private void reportFinished() {
        try {
            progress.finished();
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            report(e);
        }
    }

    // Registers the window before its low watermark exists; null once stopped.
    private synchronized String openWindow() {
        if (state != TableSnapshotStatus.State.RUNNING) {
            return null;
        }
        windowId = UUID.randomUUID().toString();
        window = new SnapshotWindow(database, table, chunks.keyColumns());
        recent.forEach(window::record);
        recent.clear();
        windowOpen = true;
        return windowId;
    }

    // Under the lock, or in the constructor: keeps the table's part of a transaction the latest
    // chunk could not see, for the next window.
    private void remember(TransactionBatch transaction) {
        if (lastChunkSaw != null && lastChunkSaw.sees(transaction.xid())) {
            return;
        }
        List<ChangeEvent> events = transaction.events().stream()
                .filter(event -> event.source().table().equals(table))
                .toList();
        if (events.isEmpty()) {
            return;
        }
        if (recent.size() == MAX_RECENT_TRANSACTIONS) {
            recent.removeFirst();
        }
        recent.addLast(new TransactionBatch(transaction.xid(), transaction.commitLsn(), transaction.endLsn(),
                transaction.commitTime(), events));
    }

    private synchronized boolean lowWatermarkWritten(String id, SnapshotVisibility visibility) {
        if (state != TableSnapshotStatus.State.RUNNING || !id.equals(windowId)) {
            return false;
        }
        window.lowWatermarkWritten(visibility);
        return true;
    }

    // Before the high watermark is written, so the stream always finds the chunk there.
    private synchronized boolean handOverChunk(String id, SnapshotChunk chunk) {
        if (state != TableSnapshotStatus.State.RUNNING || !id.equals(windowId)) {
            return false;
        }
        window.chunkRead(chunk);
        lastChunkSaw = chunk.visibility();
        rowsRead += chunk.rows().size();
        return true;
    }

    // Until the stream reached the high watermark; false once stopped.
    private synchronized boolean awaitWindowClosed(String id) throws InterruptedException {
        while (state == TableSnapshotStatus.State.RUNNING && id.equals(windowId)) {
            wait(WAIT_SLICE.toMillis());
        }
        return state == TableSnapshotStatus.State.RUNNING;
    }

    // Until every sink delivered the last chunk; false once stopped. Asks for the delivered
    // position outside the lock, which the stream's thread takes.
    private boolean awaitDelivered() throws InterruptedException {
        Lsn end;
        synchronized (this) {
            end = lastHighWatermarkEnd;
        }
        while (deliveredLsn.get().compareTo(end) < 0) {
            synchronized (this) {
                if (state != TableSnapshotStatus.State.RUNNING) {
                    return false;
                }
                wait(WAIT_SLICE.toMillis());
            }
        }
        return true;
    }

    // Under the lock, on the stream's thread.
    private TransactionBatch closeWindow(TransactionBatch highWatermark) {
        SnapshotWindow.Merged merged = window.close(highWatermark);
        chunksDone++;
        rowsDropped += merged.droppedRows();
        lastHighWatermarkEnd = highWatermark.endLsn();
        clearWindow();
        notifyAll();
        return merged.transaction();
    }

    private synchronized void finish() {
        if (state == TableSnapshotStatus.State.RUNNING) {
            end(TableSnapshotStatus.State.FINISHED, null);
        }
    }

    // Under the lock. Only the first end counts: a stop is not a failure. True if this one ended
    // it, and the failure is to be reported, outside the lock.
    private boolean fail(Exception e) {
        if (state != TableSnapshotStatus.State.RUNNING) {
            return false;
        }
        end(TableSnapshotStatus.State.FAILED, describe(e));
        return true;
    }

    // Not under the lock, and never into the stream.
    private void report(Exception e) {
        try {
            onFailure.accept(table, e);
        } catch (RuntimeException ignored) {
            // The status already holds the failure.
        }
    }

    // Under the lock.
    private void end(TableSnapshotStatus.State ended, String reason) {
        state = ended;
        running = false;
        recent.clear();
        failure = reason;
        endedAt = clock.instant();
        clearWindow();
        notifyAll();
    }

    private void clearWindow() {
        window = null;
        windowId = null;
        windowOpen = false;
    }

    // Shown by the admin API without a token, so no message that could quote a value.
    private static String describe(Exception e) {
        return switch (e) {
            case ReplicationSetupException setup -> setup.getMessage();
            case SQLException sql -> "The database refused a chunk read (SQLSTATE " + sql.getSQLState() + ")";
            default -> "Unexpected " + e.getClass().getSimpleName() + " while reading a chunk";
        };
    }
}
