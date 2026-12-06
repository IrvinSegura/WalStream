package dev.walstream.engine;

import dev.walstream.core.Lsn;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * How a {@link CaptureEngine} runs. How each sink is fed (its queue, partitions, retries) is the
 * sink's own {@link dev.walstream.sinks.SinkConfig}.
 *
 * @param startLsn where to start; {@link Lsn#ZERO} resumes from the slot's confirmed position
 * @param confirm whether to confirm to PostgreSQL what every sink delivered, so the slot advances
 *     and the next run resumes after it; without it every run streams the same changes again
 * @param transactionLimit stop after this many transactions with changes; 0 for no limit
 * @param drainTimeout on stop, how long to wait for the sinks to deliver what is already queued,
 *     so that it is confirmed
 * @param initialSnapshot whether to create the slot with a snapshot of the published tables and
 *     deliver it before streaming, when the slot does not exist yet (see
 *     {@link dev.walstream.postgres.InitialSnapshot}); needs {@code startLsn} {@link Lsn#ZERO}.
 *     Without it, a run fails if an earlier one left an initial snapshot unfinished
 * @param heartbeatInterval while streaming, how often to write a heartbeat to the WAL (see
 *     {@link dev.walstream.postgres.HeartbeatEmitter}), so the slot advances, and the WAL is
 *     released, even when the published tables see no changes; {@link Duration#ZERO} for none
 * @param silenceTimeout how long the stream may bring nothing at all, not even a heartbeat, before
 *     WalStream asks the server whether its connection still holds the slot and fails the run if
 *     not, so a network that drops packets without closing the connection does not stall it
 *     forever; {@link Duration#ZERO} for no limit. With heartbeats on, at least twice the interval.
 *     Without them the check works the same, and runs more often on a quiet database
 * @param int8AsString whether {@code int8} values become JSON strings rather than numbers: a
 *     JavaScript consumer reads a number above 2<sup>53</sup> wrong, without noticing
 * @param maxTransactionBytes the most bytes of {@code pgoutput} messages one transaction, or one
 *     message, may hold, since protocol 1 keeps a whole transaction in memory until its commit: a
 *     larger one fails the run with a message that says so, rather than exhausting the heap. It
 *     also bounds the bytes of the transactions the sinks hold at once: past it, reading waits
 *     for them to deliver. 0 for no limit
 * @param snapshotReaders how many connections read the initial snapshot's tables at once, each a
 *     whole table at a time, in the same snapshot; from 1 to {@value #MAX_SNAPSHOT_READERS}
 * @param incrementalSnapshot whether the initial snapshot, when one is on, reads the tables in
 *     chunks while streaming, one table after another, as table snapshots do, instead of in one
 *     exported snapshot before streaming: it holds no transaction open for long, and a restart
 *     resumes it from the last chunk every sink delivered. Needs {@code snapshotProgressFile}, and
 *     a primary key on every published table
 * @param snapshotProgressFile where to keep how far the table snapshots got, so a restart resumes
 *     them; empty to start a stopped one over by asking again
 * @param streamInProgress whether to have PostgreSQL 14+ stream a large transaction while it is in
 *     progress (protocol 2), rather than spill it to its own disk and send it after the commit:
 *     the server's disk and the delay after a large commit go down. WalStream still holds the
 *     transaction until it commits, within {@code maxTransactionBytes}
 */
public record CaptureOptions(Lsn startLsn, boolean confirm, int transactionLimit, Duration drainTimeout,
        boolean initialSnapshot, Duration heartbeatInterval, Duration silenceTimeout, boolean int8AsString,
        long maxTransactionBytes, int snapshotReaders, boolean incrementalSnapshot,
        Optional<Path> snapshotProgressFile, boolean streamInProgress) {

    // The CLI waits this long plus 2 s on Ctrl+C, so the final confirmation still goes out.
    public static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(3);
    // Ten default heartbeats: long enough for the server to read through a large transaction,
    // which it sends only once it reaches the commit, before anything else comes.
    public static final Duration DEFAULT_SILENCE_TIMEOUT = Duration.ofMinutes(5);
    // What `walstream run` and `watch --confirm` use unless configured; CaptureOptions.of() leaves
    // heartbeats off.
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(30);
    // The shortest interval a configuration may ask for: each heartbeat is a write to the WAL. A
    // policy of the configuration file only; options built in code may use any interval.
    public static final Duration MIN_HEARTBEAT_INTERVAL = Duration.ofSeconds(1);
    // Far beyond any useful value, and well inside what Duration.toNanos() can hold.
    public static final Duration MAX_SILENCE_TIMEOUT = Duration.ofDays(1);
    // The longest interval that still leaves room for a silence timeout of twice as long.
    public static final Duration MAX_HEARTBEAT_INTERVAL = MAX_SILENCE_TIMEOUT.dividedBy(2);
    // A shorter one would open a connection to ask the server every few moments on a quiet database.
    public static final Duration MIN_SILENCE_TIMEOUT = Duration.ofSeconds(1);
    /**
     * An eighth of the heap: the events a transaction becomes take several times its bytes, and the
     * sinks may hold up to as many bytes again, of any number of transactions, while the next one
     * is assembled.
     */
    public static final long DEFAULT_MAX_TRANSACTION_BYTES = Runtime.getRuntime().maxMemory() / 8;
    /** Each reader is a connection and a transaction held open for the whole copy. */
    public static final int MAX_SNAPSHOT_READERS = 16;

    public CaptureOptions {
        Objects.requireNonNull(startLsn, "startLsn");
        Objects.requireNonNull(drainTimeout, "drainTimeout");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
        Objects.requireNonNull(silenceTimeout, "silenceTimeout");
        if (transactionLimit < 0) {
            throw new IllegalArgumentException("The transaction limit must be 0 or more, got " + transactionLimit);
        }
        if (drainTimeout.isNegative()) {
            throw new IllegalArgumentException("The drain timeout must not be negative, got " + drainTimeout);
        }
        if (heartbeatInterval.isNegative()) {
            throw new IllegalArgumentException("The heartbeat interval must not be negative, got " + heartbeatInterval);
        }
        if (!silenceTimeout.isZero() && (silenceTimeout.compareTo(MIN_SILENCE_TIMEOUT) < 0
                || silenceTimeout.compareTo(MAX_SILENCE_TIMEOUT) > 0)) {
            throw new IllegalArgumentException("The silence timeout must be 0 (no limit) or between "
                    + MIN_SILENCE_TIMEOUT + " and " + MAX_SILENCE_TIMEOUT + ", got " + silenceTimeout);
        }
        // Heartbeats arrive about one interval apart, so a shorter wait would fail a healthy stream.
        if (!heartbeatInterval.isZero() && !silenceTimeout.isZero()
                && silenceTimeout.compareTo(heartbeatInterval.multipliedBy(2)) < 0) {
            throw new IllegalArgumentException("The silence timeout must be 0 (no limit) or at least twice the"
                    + " heartbeat interval " + heartbeatInterval + ", got " + silenceTimeout);
        }
        if (initialSnapshot && !startLsn.equals(Lsn.ZERO)) {
            throw new IllegalArgumentException("An initial snapshot starts the stream where the slot starts;"
                    + " it cannot start at " + startLsn);
        }
        if (maxTransactionBytes < 0) {
            throw new IllegalArgumentException("The transaction size limit must be 0 (no limit) or more, got "
                    + maxTransactionBytes);
        }
        if (snapshotReaders < 1 || snapshotReaders > MAX_SNAPSHOT_READERS) {
            throw new IllegalArgumentException("The snapshot readers must be from 1 to " + MAX_SNAPSHOT_READERS
                    + ", got " + snapshotReaders);
        }
        Objects.requireNonNull(snapshotProgressFile, "snapshotProgressFile");
        if (incrementalSnapshot && snapshotProgressFile.isEmpty()) {
            throw new IllegalArgumentException("An incremental initial snapshot needs a progress file to resume from");
        }
    }

    /**
     * Without an initial snapshot or heartbeats, with the default silence timeout and transaction
     * size limit, {@code int8} as numbers and one snapshot reader.
     */
    public CaptureOptions(Lsn startLsn, boolean confirm, int transactionLimit, Duration drainTimeout) {
        this(startLsn, confirm, transactionLimit, drainTimeout, false, Duration.ZERO, DEFAULT_SILENCE_TIMEOUT, false,
                DEFAULT_MAX_TRANSACTION_BYTES, 1, false, Optional.empty(), false);
    }

    /**
     * The given start, confirmation and limit, with the default drain timeout, silence timeout and
     * transaction size limit, no initial snapshot, no heartbeats, {@code int8} as numbers and one
     * snapshot reader.
     */
    public static CaptureOptions of(Lsn startLsn, boolean confirm, int transactionLimit) {
        return new CaptureOptions(startLsn, confirm, transactionLimit, DEFAULT_DRAIN_TIMEOUT);
    }

    /**
     * The silence timeout for heartbeats this often when none is given: the default, or twice the
     * interval if that is longer, at most {@link #MAX_SILENCE_TIMEOUT}.
     */
    public static Duration defaultSilenceTimeout(Duration heartbeatInterval) {
        Duration twice = heartbeatInterval.multipliedBy(2);
        if (twice.compareTo(MAX_SILENCE_TIMEOUT) > 0) {
            return MAX_SILENCE_TIMEOUT;
        }
        return twice.compareTo(DEFAULT_SILENCE_TIMEOUT) > 0 ? twice : DEFAULT_SILENCE_TIMEOUT;
    }

    /**
     * A builder that starts from these options, to change several at once: the options are only
     * checked together, by {@link Builder#build()}, so the order of the changes does not matter.
     */
    public Builder toBuilder() {
        return new Builder(this);
    }

    /** These options, with the initial snapshot on or off. */
    public CaptureOptions withInitialSnapshot(boolean initialSnapshot) {
        return toBuilder().initialSnapshot(initialSnapshot).build();
    }

    /**
     * These options, with heartbeats this often ({@link Duration#ZERO} for none) and this silence
     * timeout ({@link Duration#ZERO} for no limit). Both at once, since each is checked against the
     * other: set one at a time, a change could fail in one order and pass in the other.
     */
    public CaptureOptions withHeartbeat(Duration heartbeatInterval, Duration silenceTimeout) {
        return toBuilder().heartbeat(heartbeatInterval, silenceTimeout).build();
    }

    /** These options, with {@code int8} values as JSON strings or numbers. */
    public CaptureOptions withInt8AsString(boolean int8AsString) {
        return toBuilder().int8AsString(int8AsString).build();
    }

    /** These options, with this limit on the bytes of one transaction; 0 for no limit. */
    public CaptureOptions withMaxTransactionBytes(long maxTransactionBytes) {
        return toBuilder().maxTransactionBytes(maxTransactionBytes).build();
    }

    /** These options, with the initial snapshot read in chunks while streaming, or exported. */
    public CaptureOptions withIncrementalSnapshot(boolean incrementalSnapshot) {
        return toBuilder().incrementalSnapshot(incrementalSnapshot).build();
    }

    /** These options, with large transactions streamed while in progress (protocol 2), or not. */
    public CaptureOptions withStreamInProgress(boolean streamInProgress) {
        return toBuilder().streamInProgress(streamInProgress).build();
    }

    /** These options, keeping the table snapshots' progress in this file, or nowhere. */
    public CaptureOptions withSnapshotProgressFile(Optional<Path> snapshotProgressFile) {
        return toBuilder().snapshotProgressFile(snapshotProgressFile).build();
    }

    /** These options, with this many connections reading the initial snapshot's tables at once. */
    public CaptureOptions withSnapshotReaders(int snapshotReaders) {
        return toBuilder().snapshotReaders(snapshotReaders).build();
    }

    /** Changes to a {@link CaptureOptions}, checked together when built. Not thread-safe. */
    public static final class Builder {

        private Lsn startLsn;
        private boolean confirm;
        private int transactionLimit;
        private Duration drainTimeout;
        private boolean initialSnapshot;
        private Duration heartbeatInterval;
        private Duration silenceTimeout;
        private boolean int8AsString;
        private long maxTransactionBytes;
        private int snapshotReaders;
        private boolean incrementalSnapshot;
        private Optional<Path> snapshotProgressFile;
        private boolean streamInProgress;

        private Builder(CaptureOptions from) {
            startLsn = from.startLsn;
            confirm = from.confirm;
            transactionLimit = from.transactionLimit;
            drainTimeout = from.drainTimeout;
            initialSnapshot = from.initialSnapshot;
            heartbeatInterval = from.heartbeatInterval;
            silenceTimeout = from.silenceTimeout;
            int8AsString = from.int8AsString;
            maxTransactionBytes = from.maxTransactionBytes;
            snapshotReaders = from.snapshotReaders;
            incrementalSnapshot = from.incrementalSnapshot;
            snapshotProgressFile = from.snapshotProgressFile;
            streamInProgress = from.streamInProgress;
        }

        public Builder startLsn(Lsn startLsn) {
            this.startLsn = startLsn;
            return this;
        }

        public Builder confirm(boolean confirm) {
            this.confirm = confirm;
            return this;
        }

        public Builder transactionLimit(int transactionLimit) {
            this.transactionLimit = transactionLimit;
            return this;
        }

        public Builder drainTimeout(Duration drainTimeout) {
            this.drainTimeout = drainTimeout;
            return this;
        }

        public Builder initialSnapshot(boolean initialSnapshot) {
            this.initialSnapshot = initialSnapshot;
            return this;
        }

        public Builder heartbeat(Duration heartbeatInterval, Duration silenceTimeout) {
            this.heartbeatInterval = heartbeatInterval;
            this.silenceTimeout = silenceTimeout;
            return this;
        }

        public Builder int8AsString(boolean int8AsString) {
            this.int8AsString = int8AsString;
            return this;
        }

        public Builder maxTransactionBytes(long maxTransactionBytes) {
            this.maxTransactionBytes = maxTransactionBytes;
            return this;
        }

        public Builder snapshotReaders(int snapshotReaders) {
            this.snapshotReaders = snapshotReaders;
            return this;
        }

        public Builder incrementalSnapshot(boolean incrementalSnapshot) {
            this.incrementalSnapshot = incrementalSnapshot;
            return this;
        }

        public Builder snapshotProgressFile(Optional<Path> snapshotProgressFile) {
            this.snapshotProgressFile = snapshotProgressFile;
            return this;
        }

        public Builder streamInProgress(boolean streamInProgress) {
            this.streamInProgress = streamInProgress;
            return this;
        }

        /**
         * The options.
         *
         * @throws IllegalArgumentException if they do not fit together, as the record's
         *     constructor checks
         */
        public CaptureOptions build() {
            return new CaptureOptions(startLsn, confirm, transactionLimit, drainTimeout, initialSnapshot,
                    heartbeatInterval, silenceTimeout, int8AsString, maxTransactionBytes, snapshotReaders,
                    incrementalSnapshot, snapshotProgressFile, streamInProgress);
        }
    }
}
