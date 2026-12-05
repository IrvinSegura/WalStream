package dev.walstream.postgres;

import dev.walstream.core.Lsn;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Streams raw {@code pgoutput} messages from a logical replication slot.
 *
 * <p>Status updates, which keep the connection alive, are sent between messages and whenever the
 * handler calls {@link StreamControl#keepAlive()}. The handler runs on the streaming thread: while
 * it waits without calling it, PostgreSQL hears nothing and closes the connection after
 * {@code wal_sender_timeout} (60 s by default).
 *
 * <p>A position is confirmed to PostgreSQL only through {@link #confirm}; until then the slot
 * does not advance and the same changes are streamed again on the next run.
 *
 * <p>Single use: once stopped, {@link #stream} returns at once; reconnecting needs a new instance.
 *
 * <p>The replication protocol is spoken by pgjdbc, or by WalStream's own client, as the config's
 * {@link SourceConfig#replicationClient()} says; both behave the same from here.
 *
 * <p>With PostgreSQL 14+ the stream also carries logical messages ({@code pg_logical_emit_message})
 * from any session in the database, whatever the publication lists.
 *
 * <p>A network that drops packets without closing the connection looks, from here, exactly like a
 * quiet database: nothing arrives, and status updates still leave without error. Given a silence
 * timeout, a stream that receives nothing for that long while waiting for data asks the server, on
 * a separate short-lived connection, whether the slot is still being streamed to this connection.
 * Only if that query fails, or the slot is idle or held by another process, does the stream fail;
 * otherwise the server is alive but has nothing to send yet (a quiet database, a large transaction
 * still being decoded), and the wait starts over. This works with or without heartbeats; heartbeats
 * written to the WAL more often than the timeout only make the query rare. Time spent in the
 * handler (a sink applying backpressure) does not count.
 */
public final class ReplicationSource implements AutoCloseable {

    // While the handler waits, a status update at least this often: well under any sane
    // wal_sender_timeout, and only a few dozen bytes each.
    private static final long KEEP_ALIVE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    // While messages keep coming, how often the confirmed position goes out: one status update
    // per transaction would cost a network write on the reading thread for each. A crash replays
    // at most this much more.
    private static final long CONFIRM_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
    // Pause when nothing is pending, so an idle stream does not spin a CPU core: short at first,
    // since the socket also runs dry between the server's bursts while it drains a backlog
    // (ADR-0010), then longer once the stream has been quiet for about 100 polls. The native
    // client wakes as soon as a message arrives; pgjdbc's sleeps the whole pause.
    private static final long BRIEF_IDLE_POLL_MILLIS = 1;
    private static final long QUIET_IDLE_POLL_MILLIS = 10;
    private static final int BRIEF_IDLE_POLLS = 100;
    private static final int PROTOCOL_VERSION = 1;
    // Protocol 2 streams large transactions while in progress (streaming 'on').
    private static final int STREAMING_PROTOCOL_VERSION = 2;
    // pgoutput's `messages` option, and protocol 2, exist since PostgreSQL 14.
    private static final int LOGICAL_MESSAGES_MIN_SERVER_VERSION = 14;
    private static final int STREAMING_MIN_SERVER_VERSION = 14;
    // SQLSTATE connection_failure, so callers treat a silent connection like a dropped one.
    private static final String CONNECTION_FAILURE = "08006";
    // How long the liveness query may take to connect, and then to answer: the silence timeout,
    // within these bounds. Both together (20 s at most) stay well under the default
    // wal_sender_timeout (60 s), since the stream sends no status update while it waits.
    private static final Duration MIN_PROBE_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_PROBE_TIMEOUT = Duration.ofSeconds(10);
    // SQLSTATE class connection_exception: the probe could not reach the server.
    private static final String CONNECTION_EXCEPTION_CLASS = "08";
    private static final String SLOT_HOLDER = "SELECT active_pid FROM pg_replication_slots WHERE slot_name = ?";
    // object_in_use: START_REPLICATION on a slot another connection still holds.
    private static final String OBJECT_IN_USE = "55006";
    // undefined_object: a slot or publication that does not exist.
    private static final String UNDEFINED_OBJECT = "42704";
    // How long a restart waits for the server to release the slot of a connection that just died:
    // it notices only at wal_sender_timeout (60 s by default), or when its socket times out.
    static final Duration SLOT_RELEASE_WAIT = Duration.ofSeconds(90);
    private static final long SLOT_RELEASE_POLL_MILLIS = 500;

    private final SourceConfig config;
    private final Duration silenceTimeout;
    private final boolean streamInProgress;
    private final AtomicLong confirmed = new AtomicLong(0);
    private volatile boolean running = true;

    /** Without a silence timeout: a silent connection is waited on until the operating system gives up. */
    public ReplicationSource(SourceConfig config) {
        this(config, Duration.ZERO);
    }

    /**
     * @param config the source to stream
     * @param silenceTimeout how long the stream may receive nothing while waiting for data before
     *     it asks the server whether the connection is still alive; {@link Duration#ZERO} for no
     *     limit. Heartbeats more frequent than this make the question rare
     */
    public ReplicationSource(SourceConfig config, Duration silenceTimeout) {
        this(config, silenceTimeout, false);
    }

    /**
     * @param streamInProgress whether to ask for protocol 2 with {@code streaming 'on'}, so the
     *     server sends a transaction larger than its {@code logical_decoding_work_mem} while it is
     *     still in progress, in blocks, instead of spilling it to its own disk and sending it after
     *     the commit. Only on PostgreSQL 14 or later; an older server gets protocol 1
     */
    public ReplicationSource(SourceConfig config, Duration silenceTimeout, boolean streamInProgress) {
        this.config = Objects.requireNonNull(config, "config");
        this.streamInProgress = streamInProgress;
        this.silenceTimeout = Objects.requireNonNull(silenceTimeout, "silenceTimeout");
        if (silenceTimeout.isNegative()) {
            throw new IllegalArgumentException("The silence timeout must not be negative, got " + silenceTimeout);
        }
    }

    /**
     * Streams until {@link #stop()} is called or the thread is interrupted. Blocks the caller.
     *
     * <p>After a stop, the handler's {@link MessageHandler#beforeClose} runs, then the last
     * confirmed position is sent and the connection closes. After an error nothing more is sent.
     *
     * @param startLsn where to start; {@link Lsn#ZERO} resumes from the slot's confirmed position
     * @param handler receives every message, in WAL order, on the calling thread
     * @throws InterruptedException if the thread is interrupted while waiting for data
     * @throws SQLException with SQLSTATE {@code 08006} if nothing arrived for the silence timeout
     *     and the server no longer streams the slot to this connection, or cannot be asked; the
     *     connection is then aborted rather than closed, since closing it waits for the server
     * @throws ReplicationSetupException if another connection still holds the slot after
     *     {@link #SLOT_RELEASE_WAIT}: on a restart the server keeps a dead connection's slot until
     *     it notices, so the stream retries that long first
     */
    public void stream(Lsn startLsn, MessageHandler handler) throws SQLException, InterruptedException {
        Objects.requireNonNull(startLsn, "startLsn");
        Objects.requireNonNull(handler, "handler");
        long releaseDeadline = System.nanoTime() + SLOT_RELEASE_WAIT.toNanos();
        while (running) {
            try {
                streamOnce(startLsn, handler);
                return;
            } catch (SlotInUseException e) {
                if (System.nanoTime() - releaseDeadline >= 0) {
                    throw e.failure();
                }
                TimeUnit.MILLISECONDS.sleep(SLOT_RELEASE_POLL_MILLIS);
            }
        }
    }

    // Throws SlotInUseException only before anything was streamed, so a retry repeats nothing.
    private void streamOnce(Lsn startLsn, MessageHandler handler) throws SQLException, InterruptedException {
        try (ReplicationStream stream = open(startLsn)) {
            Session session = new Session(stream);
            SilenceWatch silence = new SilenceWatch(silenceTimeout.toNanos(), System::nanoTime);
            int idlePolls = 0;
            try {
                while (running) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("Replication stream interrupted");
                    }
                    RawMessage message = stream.readPending();
                    if (message == null) {
                        if (silence.expired()) {
                            session.keepAlive(); // the probe may take a while: tell the server first
                            if (!stillStreamingTo(stream)) {
                                throw silentConnection(stream);
                            }
                            silence.heard();
                        }
                        // Idle: what was delivered is confirmed at once, then at most every 200 ms
                        // while a sink keeps acknowledging in drips.
                        if (idlePolls == 0) {
                            session.reportConfirmed();
                        } else {
                            session.reportConfirmedIfDue();
                        }
                        stream.awaitMessage(TimeUnit.MILLISECONDS.toNanos(
                                idlePolls < BRIEF_IDLE_POLLS ? BRIEF_IDLE_POLL_MILLIS : QUIET_IDLE_POLL_MILLIS));
                        idlePolls = Math.min(idlePolls + 1, BRIEF_IDLE_POLLS);
                        continue;
                    }
                    idlePolls = 0;
                    session.reportConfirmedIfDue();
                    handler.handle(message, session);
                    // After the handler: a sink that held it up was not the server being silent.
                    silence.heard();
                }
                handler.beforeClose(session);
                session.reportConfirmed();
            } catch (SQLException | InterruptedException | RuntimeException e) {
                session.reportConfirmedAfter(e);
                throw e;
            }
        }
    }

    /**
     * Confirms that everything up to {@code lsn} was delivered, so PostgreSQL may release the WAL
     * before it and the next run resumes after it. Positions only move forward; an older one is
     * ignored. Safe from any thread; sent on the next loop of {@link #stream} or the next
     * {@link StreamControl#keepAlive()}.
     */
    public void confirm(Lsn lsn) {
        long value = Objects.requireNonNull(lsn, "lsn").value();
        confirmed.accumulateAndGet(value, (current, next) -> Long.compareUnsigned(next, current) > 0 ? next : current);
    }

    // Silence only decides when to ask; the server's answer decides whether to fail. True while
    // its WAL sender still streams the slot to this very connection. False when the server says
    // otherwise, or cannot be reached within the probe timeout: on a dead network the query fails
    // too. Any other failure (too many connections, authentication) says nothing about this
    // connection, so it counts as alive and the wait starts over.
    private boolean stillStreamingTo(ReplicationStream replication) {
        Duration probeTimeout = silenceTimeout.compareTo(MIN_PROBE_TIMEOUT) < 0 ? MIN_PROBE_TIMEOUT
                : silenceTimeout.compareTo(MAX_PROBE_TIMEOUT) > 0 ? MAX_PROBE_TIMEOUT : silenceTimeout;
        try (Connection regular = PgjdbcConnectionFactory.openPeriodic(config, probeTimeout);
                PreparedStatement query = regular.prepareStatement(SLOT_HOLDER)) {
            int ownPid = replication.backendPid();
            query.setString(1, config.slot());
            try (ResultSet result = query.executeQuery()) {
                return result.next() && ownPid != 0 && result.getInt(1) == ownPid;
            }
        } catch (SQLException e) {
            return !unreachable(e);
        }
    }

    // Whether a failure means the server could not be reached, or did not answer in time.
    static boolean unreachable(SQLException failure) {
        String state = failure.getSQLState();
        return state == null || state.startsWith(CONNECTION_EXCEPTION_CLASS);
    }

    // Closing the stream would wait for the server to acknowledge the end of the copy, forever on
    // this connection; aborting closes the socket at once.
    private SQLException silentConnection(ReplicationStream stream) {
        stream.abort();
        return new SQLException("Nothing received from PostgreSQL for " + silenceTimeout
                + ", heartbeats included, and the server no longer streams slot " + config.slot()
                + " to this connection or cannot be asked: presuming the replication connection dead",
                CONNECTION_FAILURE);
    }

    private ReplicationStream open(Lsn startLsn) throws SQLException, InterruptedException {
        try {
            return ReplicationStream.open(config, startLsn, this::pluginOptions);
        } catch (SQLException e) {
            if (UNDEFINED_OBJECT.equals(e.getSQLState())) {
                throw new ReplicationSetupException("Slot " + config.slot() + " or publication "
                        + config.publication() + " does not exist; run `walstream init` first", e);
            }
            if (OBJECT_IN_USE.equals(e.getSQLState())) {
                throw new SlotInUseException(new ReplicationSetupException("Slot " + config.slot()
                        + " is still in use after " + SLOT_RELEASE_WAIT + ": another WalStream, or another"
                        + " tool, streams from it; stop it, or give this one a slot of its own", e));
            }
            throw e;
        }
    }

    // pgoutput's options for a server of this major version.
    private Map<String, String> pluginOptions(int serverVersion) {
        Map<String, String> options = new LinkedHashMap<>();
        if (streamInProgress && serverVersion >= STREAMING_MIN_SERVER_VERSION) {
            options.put("proto_version", Integer.toString(STREAMING_PROTOCOL_VERSION));
            options.put("streaming", "on");
        } else {
            options.put("proto_version", Integer.toString(PROTOCOL_VERSION));
        }
        options.put("publication_names", config.publication());
        // Logical messages (pg_logical_emit_message) are only sent on request, which older
        // servers reject as an unknown option. Read from the startup parameters: no query.
        if (serverVersion >= LOGICAL_MESSAGES_MIN_SERVER_VERSION) {
            options.put("messages", "true");
        }
        return options;
    }

    /** Makes {@link #stream} return after the message it is handling. Safe from any thread. */
    public void stop() {
        running = false;
    }

    /** Same as {@link #stop()}: {@link #stream} closes the connection itself when it returns. */
    @Override
    public void close() {
        stop();
    }

    // The slot is held by another connection: perhaps the previous run's, which the server has not
    // noticed is gone yet. Thrown before anything was streamed, so retrying is safe.
    private static final class SlotInUseException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient ReplicationSetupException failure;

        SlotInUseException(ReplicationSetupException failure) {
            super(failure.getMessage(), failure, false, false);
            this.failure = failure;
        }

        ReplicationSetupException failure() {
            return failure;
        }
    }

    /** One open stream and what was last sent on it. Used only by the streaming thread. */
    private final class Session implements StreamControl {

        private final ReplicationStream stream;
        // The confirmed position last sent; starts at 0/0, so the first confirmation goes out.
        private long reported;
        private long lastStatusNanos = System.nanoTime();

        Session(ReplicationStream stream) {
            this.stream = stream;
        }

        /** Sends the confirmed position if it advanced since the last time; true if it did. */
        boolean reportConfirmed() throws SQLException {
            long target = confirmed.get();
            if (Long.compareUnsigned(target, reported) <= 0) {
                return false;
            }
            stream.confirm(new Lsn(target));
            sendStatus();
            reported = target;
            return true;
        }

        /**
         * While messages keep coming, sends the confirmed position at most every
         * {@link #CONFIRM_INTERVAL_NANOS} rather than once per transaction.
         */
        void reportConfirmedIfDue() throws SQLException {
            if (System.nanoTime() - lastStatusNanos >= CONFIRM_INTERVAL_NANOS) {
                reportConfirmed();
            }
        }

        /**
         * After {@code failure}, still sends the confirmed position, which only covers delivered
         * work, so the next run does not repeat it. Skipped when the connection is what failed.
         */
        void reportConfirmedAfter(Exception failure) {
            if (failure instanceof SQLException) {
                return;
            }
            try {
                reportConfirmed();
            } catch (SQLException e) {
                failure.addSuppressed(e);
            }
        }

        @Override
        public void keepAlive() throws SQLException {
            if (!reportConfirmed() && System.nanoTime() - lastStatusNanos >= KEEP_ALIVE_INTERVAL_NANOS) {
                sendStatus();
            }
        }

        @Override
        public boolean isStopping() {
            return !running;
        }

        private void sendStatus() throws SQLException {
            stream.sendStatus();
            lastStatusNanos = System.nanoTime();
        }
    }
}
