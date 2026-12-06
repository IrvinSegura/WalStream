package dev.walstream.engine;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.engine.TransactionReader.CompletedTransaction;
import dev.walstream.offsets.OffsetTracker;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.pipeline.SnapshotAssembler;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.MessageHandler;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.postgres.StreamControl;
import dev.walstream.sinks.DeliveryException;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.SinkDispatcher;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs change data capture end to end: streams the slot, turns its messages into transactions,
 * hands each one to every sink and confirms to PostgreSQL only what every sink has delivered.
 *
 * <p>Threads: the thread that calls {@link #run()} reads the stream, decodes and assembles; each
 * sink delivers on its own virtual threads (one per partition) from bounded queues, retrying and
 * dead-lettering as its {@link SinkConfig} says. When a queue is full the reader
 * stops reading but keeps sending status updates, so a slow sink never gets the connection
 * dropped for {@code wal_sender_timeout}.
 *
 * <p>With {@link CaptureOptions#initialSnapshot()}, a run that creates the slot first delivers
 * every row of the published tables as {@code READ} events, through the same sinks, and then
 * streams from where the snapshot was taken (see {@link InitialSnapshot}). Every event, snapshot
 * or streamed, goes through the {@link EventTransformer} before any sink sees it.
 *
 * <p>The guarantee is at-least-once: a position is confirmed only once the slowest sink delivered
 * up to it ({@link OffsetTracker}), so a crash at any moment replays, with the same event ids,
 * whatever was not confirmed, and loses nothing.
 *
 * <p>With {@link CaptureOptions#heartbeatInterval()}, a virtual thread writes a heartbeat to the WAL
 * that often while streaming, so the slot advances even when the published tables are quiet. They
 * also prove the connection alive: a stream that receives nothing, not even a heartbeat, for
 * {@link CaptureOptions#silenceTimeout()} fails, so whatever supervises WalStream restarts it.
 *
 * <p>While streaming, {@link #snapshotTable} reads one published table again, in chunks placed
 * between watermarks in the stream, and delivers its rows among the streamed changes without ever
 * overwriting a newer one (see {@link TableSnapshot}, started by {@link TableSnapshotCoordinator}).
 *
 * <p>{@link #status()}, {@link #pauseSink}/{@link #resumeSink} and {@link #snapshotTable} may be
 * called from any thread at any time, as an admin API does; a {@link CaptureObserver} hears every
 * transaction, delivery, retry, dead letter and heartbeat, as metrics do.
 *
 * <p>The sinks and their dead letter queues are not closed: whoever created them does. Single use.
 */
public final class CaptureEngine implements CaptureControl {

    // How long the reader waits for room in a queue, or for the sinks on stop, between keepalives.
    private static final Duration WAIT_SLICE = Duration.ofMillis(200);
    // Snapshot rows per batch handed to the sinks, which may split it further.
    private static final int SNAPSHOT_MAX_EVENTS_PER_BATCH = 500;
    // How long run() waits for the heartbeat thread to end before returning.
    private static final Duration HEARTBEAT_STOP_WAIT = Duration.ofSeconds(5);
    // read_only_sql_transaction: a standby, or a server in read-only mode, never takes a heartbeat.
    private static final String READ_ONLY_SQL_TRANSACTION = "25006";

    private final String database;
    private final List<SinkConfig> sinks;
    private final EventTransformer transformer;
    private final CaptureOptions options;
    private final ChangeSource source;
    private final CaptureObserver observer;
    private final OffsetTracker offsetTracker;
    private final TypeConverter types;
    private final TableSnapshotCoordinator tableSnapshots;
    private final AtomicBoolean started = new AtomicBoolean();
    private volatile boolean stopping;

    // For status(): written by the engine's threads, read by any.
    private volatile CaptureStatus.Phase phase = CaptureStatus.Phase.NOT_STARTED;
    private volatile Lsn receivedLsn = Lsn.ZERO;
    private volatile Instant lastHeartbeat;
    private volatile boolean heartbeatsOn;
    // Why the latest heartbeat failed; null once one succeeds.
    private volatile String heartbeatFailure;
    private final AtomicReference<Instant> lastDeliveredCommit = new AtomicReference<>();
    // Each transaction handed to the sinks that not every sink has delivered yet, by end position;
    // bounded by what the queues hold, and in bytes by inFlight.
    private final NavigableMap<Lsn, Pending> undelivered = new ConcurrentSkipListMap<>();
    // The transaction limit is also the budget of what the sinks may hold at once: the
    // transaction being assembled, plus this, stays near twice the limit.
    private final InFlightBytes inFlight;
    // Guarded by this: the paused sinks, and the dispatcher they apply to while running.
    private final Set<String> pausedSinks = new HashSet<>();
    private SinkDispatcher dispatcher;

    /**
     * @param config the source to stream
     * @param sinks where every transaction goes, and how; at least one, with unique names
     * @param options where to start, whether to confirm, and limits
     */
    public CaptureEngine(SourceConfig config, List<SinkConfig> sinks, CaptureOptions options) {
        this(config, sinks, EventTransformer.NONE, options);
    }

    /**
     * @param config the source to stream
     * @param sinks where every transaction goes, and how; at least one, with unique names
     * @param transformer filters, masks and renames every event before the sinks see it
     * @param options where to start, whether to confirm, and limits
     */
    public CaptureEngine(SourceConfig config, List<SinkConfig> sinks, EventTransformer transformer,
            CaptureOptions options) {
        this(config, sinks, transformer, options, CaptureObserver.NONE);
    }

    /**
     * @param config the source to stream
     * @param sinks where every transaction goes, and how; at least one, with unique names
     * @param transformer filters, masks and renames every event before the sinks see it
     * @param options where to start, whether to confirm, limits and heartbeats
     * @param observer hears what the engine does, for metrics
     */
    public CaptureEngine(SourceConfig config, List<SinkConfig> sinks, EventTransformer transformer,
            CaptureOptions options, CaptureObserver observer) {
        this(config.database(), ChangeSource.of(config, options.silenceTimeout(), options.snapshotReaders(),
                options.streamInProgress()), sinks,
                transformer, options, observer);
    }

    /** With any source of messages: the seam unit tests use. */
    CaptureEngine(String database, ChangeSource source, List<SinkConfig> sinks, EventTransformer transformer,
            CaptureOptions options, CaptureObserver observer) {
        this.database = Objects.requireNonNull(database, "database");
        this.source = Objects.requireNonNull(source, "source");
        this.sinks = List.copyOf(sinks);
        this.transformer = Objects.requireNonNull(transformer, "transformer");
        this.options = Objects.requireNonNull(options, "options");
        this.inFlight = new InFlightBytes(options.maxTransactionBytes());
        this.observer = Objects.requireNonNull(observer, "observer");
        this.offsetTracker = new OffsetTracker(this.sinks.stream().map(SinkConfig::name).toList());
        this.types = new TypeConverter(options.int8AsString());
        this.tableSnapshots = new TableSnapshotCoordinator(database, source, types, offsetTracker::deliveredLsn,
                observer::tableSnapshotFailed,
                options.snapshotProgressFile().map(FileSnapshotProgressStore::new));
    }

    /**
     * Takes the initial snapshot if asked and needed, then streams until {@link #stop()}, the
     * transaction limit, or a failure. Blocks the caller.
     *
     * <p>A stop during the snapshot abandons it; the next run with the snapshot on starts it over.
     * On a stop while streaming, it waits up to the drain timeout for the sinks to deliver what is queued, and
     * confirms it, before closing the connection.
     *
     * @throws DeliveryException if a sink failed; nothing from the failed transaction on was
     *     confirmed
     * @throws ReplicationSetupException if the snapshot is off and an earlier run left one
     *     unfinished, or a transformation rule names a table the publication does not publish
     * @throws IllegalStateException if called a second time
     */
    public void run() throws SQLException, InterruptedException {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("A capture engine runs only once");
        }
        phase = CaptureStatus.Phase.STARTING;
        boolean failed = true;
        try {
            capture();
            failed = false;
        } finally {
            phase = failed ? CaptureStatus.Phase.FAILED : CaptureStatus.Phase.STOPPED;
            source.close();
        }
    }

    private void capture() throws SQLException, InterruptedException {
        requireRuledTablesPublished();
        TransactionReader reader = new TransactionReader(database, types, options.maxTransactionBytes());
        try (SinkDispatcher running = SinkDispatcher.start(sinks, new DeliveryListener())) {
            attach(running);
            try {
                if (options.initialSnapshot() && !options.incrementalSnapshot()) {
                    if (source.snapshotIfNeeded(new SnapshotLoader(running)) == InitialSnapshot.Outcome.STOPPED) {
                        return;
                    }
                } else {
                    source.requireNoPendingSnapshot();
                    if (options.initialSnapshot() && !source.slotExists()) {
                        queueInitialSnapshot();
                    }
                }
                phase = CaptureStatus.Phase.STREAMING;
                resumeTableSnapshots();
                Thread heartbeats = startHeartbeats();
                try {
                    source.stream(options.startLsn(), new StreamHandler(reader, running));
                } finally {
                    tableSnapshots.streamEnded();
                    stopHeartbeats(heartbeats);
                }
            } finally {
                attach(null);
            }
        }
    }

    // An incremental initial snapshot: every published table, checked first so that one that
    // cannot be read in chunks fails the run before anything starts, queued, and only then the
    // slot, so a crash in between queues them again rather than streaming without them.
    private void queueInitialSnapshot() throws SQLException {
        List<TableId> tables = source.publishedTables().stream()
                .sorted(Comparator.comparing(TableId::toString))
                .toList();
        for (TableId table : tables) {
            source.openTableChunks(table).close(); // Opening it is the check.
        }
        if (!tables.isEmpty()) {
            try {
                tableSnapshots.queue(tables, TableSnapshot.DEFAULT_CHUNK_SIZE);
            } catch (IOException e) {
                throw new ReplicationSetupException("Cannot save the initial snapshot's progress: " + e.getMessage(),
                        e);
            }
        }
        source.createSlot();
    }

    // Once the slot exists: a watermark written before it would never be streamed.
    private void resumeTableSnapshots() throws SQLException {
        try {
            tableSnapshots.resume();
        } catch (IOException e) {
            throw new ReplicationSetupException("Cannot read the table snapshots' progress: " + e.getMessage(), e);
        }
    }

    // A rule on a misspelled table would let the real table's columns through unmasked.
    private void requireRuledTablesPublished() throws SQLException {
        if (transformer.isIdentity()) {
            return;
        }
        Set<TableId> published = source.publishedTables();
        for (TableId table : transformer.tables()) {
            if (!published.contains(table)) {
                throw new ReplicationSetupException("A transformation rule names table " + table
                        + ", which the publication does not publish: check its name, as PostgreSQL spells it");
            }
        }
    }

    /** Makes {@link #run()} stop reading, deliver what is queued and return. Safe from any thread. */
    public void stop() {
        stopping = true;
        source.stop();
    }

    /** The position every sink has delivered: what is confirmed, or would be with confirmation on. */
    public Lsn deliveredLsn() {
        return offsetTracker.deliveredLsn();
    }

    @Override
    public CaptureStatus status() {
        Map<String, List<Integer>> depths;
        Set<String> paused;
        synchronized (this) {
            depths = dispatcher == null ? Map.of() : dispatcher.queueDepths();
            paused = Set.copyOf(pausedSinks);
        }
        List<CaptureStatus.SinkStatus> sinkStatuses = sinks.stream()
                .map(sink -> new CaptureStatus.SinkStatus(sink.name(), offsetTracker.delivered(sink.name()),
                        paused.contains(sink.name()), depths.getOrDefault(sink.name(), List.of())))
                .toList();
        // The minimum of the positions just read, so it never shows ahead of a sink in the same status.
        Lsn safe = sinkStatuses.stream().map(CaptureStatus.SinkStatus::deliveredLsn)
                .min(Comparator.naturalOrder()).orElse(Lsn.ZERO);
        return new CaptureStatus(phase, receivedLsn, safe, Optional.ofNullable(lastDeliveredCommit.get()),
                Optional.ofNullable(lastHeartbeat), Optional.ofNullable(heartbeatFailure), sinkStatuses,
                tableSnapshots.status());
    }

    /** Like {@link #snapshotTable(TableId, int)}, with chunks of 1,024 rows. */
    @Override
    public TableSnapshotRequestResult snapshotTable(TableId table) {
        return snapshotTable(table, TableSnapshot.DEFAULT_CHUNK_SIZE);
    }

    /**
     * Starts reading {@code table} again while streaming: see {@link CaptureControl#snapshotTable}.
     * Checks on the database that the table can be read in chunks before it starts.
     *
     * @param chunkSize how many rows each chunk reads
     */
    public TableSnapshotRequestResult snapshotTable(TableId table, int chunkSize) {
        return tableSnapshots.start(table, chunkSize, () -> phase == CaptureStatus.Phase.STREAMING && !stopping,
                this::notStreaming);
    }

    private TableSnapshotRequestResult notStreaming() {
        return new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.NOT_STREAMING,
                "WalStream is not streaming (" + phase + "); a table can be snapshotted only while it is");
    }

    /** {@inheritDoc} A sink paused before {@link #run()} starts paused. */
    @Override
    public synchronized boolean pauseSink(String sink) {
        if (!hasSink(sink)) {
            return false;
        }
        pausedSinks.add(sink);
        if (dispatcher != null) {
            dispatcher.pause(sink);
        }
        return true;
    }

    @Override
    public synchronized boolean resumeSink(String sink) {
        if (!hasSink(sink)) {
            return false;
        }
        pausedSinks.remove(sink);
        if (dispatcher != null) {
            dispatcher.resume(sink);
        }
        return true;
    }

    private boolean hasSink(String name) {
        return sinks.stream().anyMatch(sink -> sink.name().equals(name));
    }

    // Under the same lock as pause and resume, so no pause is lost between start and attach.
    private synchronized void attach(SinkDispatcher running) {
        dispatcher = running;
        if (running != null) {
            pausedSinks.forEach(running::pause);
        }
    }

    // Records what is about to go to the sinks, then tells the observer. Its bytes were already
    // taken from inFlight; delivery gives them back.
    private void handOver(TransactionBatch transaction, long bytes) {
        undelivered.put(transaction.endLsn(), new Pending(transaction.commitTime(), bytes));
        observer.transactionHandedOver(transaction);
    }

    // A transaction not every sink has delivered: its commit time, and its pgoutput bytes.
    private record Pending(Instant commitTime, long bytes) {
    }

    private Thread startHeartbeats() {
        Duration interval = options.heartbeatInterval();
        if (interval.isZero()) {
            return null;
        }
        heartbeatsOn = true;
        return Thread.ofVirtual().name("walstream-heartbeat").start(() -> {
            try {
                // Its own flag too: run() can end without stop(), and an interrupt does not reach a
                // thread blocked in JDBC.
                while (!stopping && heartbeatsOn) {
                    Thread.sleep(interval);
                    emitHeartbeat();
                }
            } catch (InterruptedException e) {
                // Stopped by stopHeartbeats().
            }
        });
    }

    private void emitHeartbeat() {
        try {
            source.emitHeartbeat();
            lastHeartbeat = Instant.now();
            heartbeatFailure = null;
            observer.heartbeatSent();
        } catch (SQLException e) {
            heartbeatFailed(e);
            if (READ_ONLY_SQL_TRANSACTION.equals(e.getSQLState())) {
                // Retrying would fail the same way every interval: the slot advances only with changes.
                heartbeatFailure = "heartbeats stopped: the server is read-only (a standby?) and cannot write them";
                heartbeatsOn = false;
            }
        } catch (RuntimeException e) {
            heartbeatFailed(e);
        }
    }

    // A missed heartbeat only delays the slot; streaming goes on and the next one retries. The
    // status shows it, besides the observer, so an admin sees it without metrics.
    private void heartbeatFailed(Exception e) {
        heartbeatFailure = e instanceof SQLException sql && sql.getSQLState() != null
                ? "SQLSTATE " + sql.getSQLState() : e.getClass().getSimpleName();
        observer.heartbeatFailed(e);
    }

    private void stopHeartbeats(Thread heartbeats) throws InterruptedException {
        heartbeatsOn = false;
        if (heartbeats != null) {
            heartbeats.interrupt();
            heartbeats.join(HEARTBEAT_STOP_WAIT);
        }
    }

    /** Hears deliveries on the sink threads: tracks them and confirms what every sink has. */
    private final class DeliveryListener implements SinkDispatcher.Listener {

        @Override
        public void delivered(String sink, Lsn endLsn) {
            offsetTracker.markDelivered(sink, endLsn);
            Lsn safe = offsetTracker.deliveredLsn();
            if (options.confirm()) {
                source.confirm(safe);
            }
            // Entry by entry: sink threads deliver at once, and each entry's bytes go back once.
            NavigableMap<Lsn, Pending> everywhere = undelivered.headMap(safe, true);
            Map.Entry<Lsn, Pending> entry;
            Instant newest = null;
            while ((entry = everywhere.pollFirstEntry()) != null) {
                inFlight.release(entry.getValue().bytes());
                newest = entry.getValue().commitTime();
            }
            if (newest != null) {
                lastDeliveredCommit.accumulateAndGet(newest,
                        (current, next) -> current == null || next.isAfter(current) ? next : current);
            }
        }

        @Override
        public void failed(DeliveryException failure) {
            // Stops reading even when the stream is idle; the reader then throws the failure.
            source.stop();
        }

        @Override
        public void batchDelivered(String sink, int events, Duration duration) {
            observer.batchDelivered(sink, events, duration);
        }

        @Override
        public void retrying(String sink) {
            observer.retrying(sink);
        }

        @Override
        public void deadLettered(String sink, int events) {
            observer.deadLettered(sink, events);
        }
    }

    /** Hands the initial snapshot to the sinks; runs on the thread that called {@link #run()}. */
    private final class SnapshotLoader implements InitialSnapshot.Handler {

        private final SinkDispatcher dispatcher;
        // Created once the snapshot is imported; null when no table was read.
        private SnapshotAssembler assembler;

        SnapshotLoader(SinkDispatcher dispatcher) {
            this.dispatcher = dispatcher;
        }

        @Override
        public void started(Lsn consistentPoint, Instant takenAt) {
            phase = CaptureStatus.Phase.SNAPSHOT;
            assembler = new SnapshotAssembler(database, types, consistentPoint, takenAt,
                    SNAPSHOT_MAX_EVENTS_PER_BATCH);
        }

        @Override
        public boolean row(TableSchema schema, List<String> values) throws InterruptedException {
            Optional<TransactionBatch> batch = assembler.add(schema, values);
            return batch.isEmpty() || offer(batch.get());
        }

        @Override
        public boolean finished() throws InterruptedException {
            Optional<TransactionBatch> last = assembler == null ? Optional.empty() : assembler.flush();
            if (last.isPresent() && !offer(last.get())) {
                return false;
            }
            // The snapshot only counts as taken once every sink has it: until then a crash must
            // start it over.
            while (!dispatcher.awaitDelivered(WAIT_SLICE)) {
                if (stopping) {
                    return false;
                }
            }
            return true;
        }

        // No stream is open yet, so waiting for room needs no keepalives; false on a stop.
        private boolean offer(TransactionBatch batch) throws InterruptedException {
            TransactionBatch transformed = transformer.apply(batch);
            // Snapshot batches are bounded in events, and the queues bound how many wait.
            handOver(transformed, 0);
            while (!dispatcher.offer(transformed, WAIT_SLICE)) {
                if (stopping) {
                    return false;
                }
            }
            return !stopping;
        }
    }

    /** Runs on the streaming thread. */
    private final class StreamHandler implements MessageHandler {

        private final TransactionReader reader;
        private final SinkDispatcher dispatcher;
        private int transactions;

        StreamHandler(TransactionReader reader, SinkDispatcher dispatcher) {
            this.reader = reader;
            this.dispatcher = dispatcher;
        }

        @Override
        public void handle(RawMessage message, StreamControl control) throws SQLException, InterruptedException {
            Optional<CompletedTransaction> completed = reader.read(message);
            if (completed.isEmpty()) {
                return;
            }
            // Room first: what the sinks still hold, plus this one, stays within the budget.
            long bytes = completed.get().bytes();
            while (!inFlight.acquire(bytes, WAIT_SLICE)) {
                if (control.isStopping()) {
                    return; // Neither delivered nor confirmed: the next run streams it again.
                }
                control.keepAlive();
            }
            TransactionBatch read = tableSnapshots.observe(completed.get());
            receivedLsn = read.endLsn();
            TransactionBatch transaction = transformer.apply(read);
            handOver(transaction, bytes);
            while (!dispatcher.offer(transaction, WAIT_SLICE)) {
                if (control.isStopping()) {
                    return; // Neither delivered nor confirmed: the next run streams it again.
                }
                control.keepAlive();
            }
            if (!transaction.isEmpty() && options.transactionLimit() > 0
                    && ++transactions >= options.transactionLimit()) {
                source.stop();
            }
        }

        @Override
        public void beforeClose(StreamControl control) throws SQLException, InterruptedException {
            long deadline = System.nanoTime() + options.drainTimeout().toNanos();
            while (!dispatcher.awaitDelivered(WAIT_SLICE)) {
                if (System.nanoTime() - deadline >= 0) {
                    return; // What is still queued is not confirmed: the next run streams it again.
                }
                control.keepAlive();
            }
        }
    }
}
