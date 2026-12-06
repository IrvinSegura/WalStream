package dev.walstream.engine;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.TransactionReader.CompletedTransaction;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.ReplicationSetupException;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Starts, feeds and stops the on-demand table snapshots of one {@link CaptureEngine}: at most one
 * runs at a time, and none starts once the stream ended, since its window would never close.
 *
 * <p>With a {@link SnapshotProgressStore}, it keeps how far the snapshots got: the tables queued
 * (one for a snapshot asked for, every published table for an incremental initial snapshot) and
 * the key of the last chunk every sink delivered. {@link #resume} starts again from there after a
 * restart, and each finished table starts the next one queued.
 *
 * <p>{@link #start} may be called from any thread; {@link #observe} only from the streaming
 * thread; {@link #streamEnded} once, when the stream ends.
 */
final class TableSnapshotCoordinator {

    // Far more than the transactions that can commit while one is becoming visible.
    static final int RECENT_TRANSACTIONS = 64;
    // A larger one is not kept: it would stay in memory on a quiet database.
    static final int MAX_RECENT_EVENTS = 1_024;
    // What they may hold in all, in pgoutput bytes: kept even when no snapshot runs, so wide rows
    // must not pin hundreds of megabytes. The oldest go first.
    static final long MAX_RECENT_BYTES = 8L * 1024 * 1024;

    private final String database;
    private final ChangeSource source;
    private final TypeConverter types;
    private final Supplier<Lsn> deliveredLsn;
    private final BiConsumer<TableId, Exception> onFailure;
    private final Optional<SnapshotProgressStore> progressStore;
    // Guards starting a snapshot apart from the lock status() takes; held for no I/O.
    private final Object lock = new Object();
    // The running or last snapshot; read by the streaming thread for every transaction.
    private volatile TableSnapshot current;
    // Guarded by lock: once the stream ended, no snapshot starts.
    private boolean ended;
    // Guarded by lock: a request is asking the database whether it can start one.
    private boolean starting;
    // The last few small transactions streamed, for a snapshot that starts: one of them may still be
    // invisible to its first chunk. Guarded by itself: the streaming thread adds, a request copies.
    private final ArrayDeque<Recent> lastStreamed = new ArrayDeque<>(RECENT_TRANSACTIONS);
    // Guarded by lastStreamed: the bytes of what it holds.
    private long lastStreamedBytes;

    /**
     * @param database the source database, which events name in their source
     * @param source opens the chunk readers
     * @param types types the column values the chunks read
     * @param deliveredLsn up to where every sink delivered the stream
     * @param onFailure hears why a snapshot failed
     * @param progressStore keeps how far the snapshots got, so a restart resumes them; empty to
     *     start each over
     */
    TableSnapshotCoordinator(String database, ChangeSource source, TypeConverter types, Supplier<Lsn> deliveredLsn,
            BiConsumer<TableId, Exception> onFailure, Optional<SnapshotProgressStore> progressStore) {
        this.database = Objects.requireNonNull(database, "database");
        this.source = Objects.requireNonNull(source, "source");
        this.types = Objects.requireNonNull(types, "types");
        this.deliveredLsn = Objects.requireNonNull(deliveredLsn, "deliveredLsn");
        this.onFailure = Objects.requireNonNull(onFailure, "onFailure");
        this.progressStore = Objects.requireNonNull(progressStore, "progressStore");
    }

    TableSnapshotCoordinator(String database, ChangeSource source, TypeConverter types, Supplier<Lsn> deliveredLsn,
            BiConsumer<TableId, Exception> onFailure) {
        this(database, source, types, deliveredLsn, onFailure, Optional.empty());
    }

    /**
     * Queues {@code tables} to be read in this order, from their start, replacing whatever was
     * queued; {@link #resume} starts them.
     *
     * @throws IllegalStateException without a progress store
     */
    void queue(List<TableId> tables, int chunkSize) throws IOException {
        progressStore.orElseThrow(() -> new IllegalStateException("Queued snapshots need a progress store"))
                .save(SnapshotProgress.start(tables, chunkSize));
    }

    /**
     * Starts the snapshot an earlier run left unfinished, from after the last chunk every sink
     * delivered, if there is one. Call once the slot exists and the stream is about to open. A
     * failure to start it fails that snapshot, never the stream, and leaves the progress for the
     * next run.
     *
     * @throws IOException if the progress cannot be read
     */
    void resume() throws IOException {
        if (progressStore.isPresent()) {
            progressStore.get().load().ifPresent(this::startQueued);
        }
    }

    // Opens and starts the queued snapshot that progress names; what fails is reported.
    private void startQueued(SnapshotProgress progress) {
        synchronized (lock) {
            if (ended || starting) {
                return;
            }
            starting = true;
        }
        TableChunkSource chunks = null;
        try {
            chunks = source.openTableChunks(progress.current());
        } catch (SQLException | RuntimeException e) {
            onFailure.accept(progress.current(), e);
        } finally {
            if (chunks == null) {
                synchronized (lock) {
                    starting = false;
                }
            }
        }
        if (chunks != null) {
            launch(chunks, progress);
        }
    }

    /**
     * Checks on the database that {@code table} can be read in chunks, then starts reading it.
     *
     * @param streaming whether the engine is streaming and not stopping, asked under the lock
     * @param notStreaming the answer when it is not
     */
    TableSnapshotRequestResult start(TableId table, int chunkSize, BooleanSupplier streaming,
            Supplier<TableSnapshotRequestResult> notStreaming) {
        Objects.requireNonNull(table, "table");
        if (chunkSize < 1) {
            throw new IllegalArgumentException("A chunk holds at least 1 row, got " + chunkSize);
        }
        synchronized (lock) {
            if (ended || !streaming.getAsBoolean()) {
                return notStreaming.get();
            }
            TableSnapshot running = current;
            if (starting || running != null && running.running()) {
                return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.BUSY,
                        "A table snapshot is starting or running; wait for it to end");
            }
            starting = true;
        }
        // Several tables queued and not finished, such as an initial snapshot that failed on one:
        // replacing them would lose the tables still to read. One table's leftover is replaced.
        try {
            Optional<SnapshotProgress> queued = progressStore.isEmpty() ? Optional.empty() : progressStore.get().load();
            if (queued.isPresent() && queued.get().tables().size() > 1) {
                synchronized (lock) {
                    starting = false;
                }
                return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.BUSY,
                        "Snapshots are queued, from table " + queued.get().current()
                                + "; they resume on the next run, or delete the progress file to drop them");
            }
        } catch (IOException e) {
            synchronized (lock) {
                starting = false;
            }
            return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.UNAVAILABLE,
                    "Cannot read the snapshot progress: " + e.getMessage());
        }
        // Outside the lock, which the end of the stream takes, however long the database takes.
        TableChunkSource chunks = null;
        try {
            chunks = source.openTableChunks(table);
        } catch (ReplicationSetupException e) {
            return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.REFUSED, e.getMessage());
        } catch (SQLException e) {
            return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.UNAVAILABLE,
                    "Cannot ask the database (SQLSTATE " + e.getSQLState() + ")");
        } finally {
            if (chunks == null) {
                synchronized (lock) {
                    starting = false;
                }
            }
        }
        SnapshotProgress progress = SnapshotProgress.start(List.of(table), chunkSize);
        if (progressStore.isPresent()) {
            try {
                progressStore.get().save(progress);
            } catch (IOException e) {
                synchronized (lock) {
                    starting = false;
                }
                chunks.close();
                return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.UNAVAILABLE,
                        "Cannot save the snapshot progress: " + e.getMessage());
            }
        }
        if (!launch(chunks, progress)) {
            return notStreaming.get();
        }
        return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.STARTED,
                "Snapshot of " + table + " started, in chunks of " + chunkSize + " rows");
    }

    // Starts reading progress's current table with chunks, which it then owns; false if the
    // stream ended first. Clears starting.
    private boolean launch(TableChunkSource chunks, SnapshotProgress progress) {
        boolean streamEnded;
        try {
            synchronized (lock) {
                starting = false;
                streamEnded = ended;
                if (!streamEnded) {
                    TableSnapshot started = new TableSnapshot(database, progress.current(), chunks,
                            progress.chunkSize(), types, deliveredLsn, Clock.systemUTC(), onFailure, lastStreamed(),
                            progress.after(), progressStore.isPresent() ? new Tracker(progress) : TableSnapshot.Progress.NONE);
                    // Current before it starts, so the stream sees its first watermark.
                    TableSnapshot previous = current;
                    current = started;
                    try {
                        started.start();
                    } catch (RuntimeException e) {
                        current = previous;
                        throw e;
                    }
                }
            }
        } catch (RuntimeException e) {
            chunks.close();
            throw e;
        }
        if (streamEnded) {
            chunks.close(); // Outside the lock: it closes a connection.
            return false;
        }
        return true;
    }

    /** Saves how far one snapshot got, and starts the next one queued when it finishes. */
    private final class Tracker implements TableSnapshot.Progress {

        // Only the snapshot's own thread uses it.
        private SnapshotProgress progress;

        Tracker(SnapshotProgress progress) {
            this.progress = progress;
        }

        @Override
        public void delivered(List<String> lastKey) throws IOException {
            progress = progress.after(lastKey);
            progressStore.orElseThrow().save(progress);
        }

        @Override
        public void finished() throws IOException {
            Optional<SnapshotProgress> next = progress.next();
            if (next.isEmpty()) {
                progressStore.orElseThrow().clear();
                return;
            }
            progressStore.orElseThrow().save(next.get());
            startQueued(next.get());
        }
    }

    /**
     * Takes the next transaction of the stream: at a snapshot's high watermark it comes back with
     * the chunk's rows.
     */
    TransactionBatch observe(CompletedTransaction completed) {
        TransactionBatch batch = completed.batch();
        if (!batch.isEmpty() && batch.events().size() <= MAX_RECENT_EVENTS
                && completed.bytes() <= MAX_RECENT_BYTES) {
            synchronized (lastStreamed) {
                lastStreamed.addLast(new Recent(batch, completed.bytes()));
                lastStreamedBytes += completed.bytes();
                while (lastStreamed.size() > RECENT_TRANSACTIONS || lastStreamedBytes > MAX_RECENT_BYTES) {
                    lastStreamedBytes -= lastStreamed.removeFirst().bytes();
                }
            }
        }
        TableSnapshot running = current;
        return running == null ? completed.batch() : running.observe(completed);
    }

    private List<TransactionBatch> lastStreamed() {
        synchronized (lastStreamed) {
            return lastStreamed.stream().map(Recent::batch).toList();
        }
    }

    // A transaction kept for the next snapshot, with its pgoutput bytes.
    private record Recent(TransactionBatch batch, long bytes) {
    }

    /** The running or last snapshot; empty before the first. */
    Optional<TableSnapshotStatus> status() {
        return Optional.ofNullable(current).map(TableSnapshot::status);
    }

    /** The stream ended: stops the running snapshot, and no other starts. */
    void streamEnded() {
        TableSnapshot running;
        synchronized (lock) {
            ended = true;
            running = current;
        }
        if (running != null) {
            running.stop();
        }
    }
}
