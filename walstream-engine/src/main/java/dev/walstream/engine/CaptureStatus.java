package dev.walstream.engine;

import dev.walstream.core.Lsn;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * What a {@link CaptureEngine} is doing, at one moment.
 *
 * @param phase where in its life the engine is
 * @param receivedLsn the end of the newest transaction read from the stream; {@link Lsn#ZERO}
 *     before the first
 * @param deliveredLsn the position every sink has delivered: confirmed to PostgreSQL when confirmation
 *     is on
 * @param lastDeliveredCommit when the newest transaction that every sink has delivered was
 *     committed (for the initial snapshot, when it was taken); empty before the first
 * @param lastHeartbeat when the last heartbeat was written; empty before the first or without
 *     heartbeats
 * @param heartbeatFailure why the latest heartbeat failed (an SQLSTATE or an error type, never row
 *     data); empty while they succeed, or without heartbeats
 * @param sinks each sink, in the order the engine was given them
 * @param tableSnapshot the running or last on-demand table snapshot; empty before the first
 */
public record CaptureStatus(Phase phase, Lsn receivedLsn, Lsn deliveredLsn, Optional<Instant> lastDeliveredCommit,
        Optional<Instant> lastHeartbeat, Optional<String> heartbeatFailure, List<SinkStatus> sinks, Optional<TableSnapshotStatus> tableSnapshot) {

    /** Where in its life an engine is. */
    public enum Phase {
        /** {@link CaptureEngine#run()} was not called yet. */
        NOT_STARTED,
        /** Checking the setup, before reading anything. */
        STARTING,
        /** Delivering the initial snapshot. */
        SNAPSHOT,
        /** Reading the replication stream. */
        STREAMING,
        /** {@link CaptureEngine#run()} returned. */
        STOPPED,
        /** {@link CaptureEngine#run()} threw. */
        FAILED,
        /**
         * Never set by the engine: whoever runs it shows this, before starting it, while another
         * WalStream instance holds the leader lock (high availability).
         */
        STANDBY,
        /**
         * Never set by the engine: like {@link #STANDBY}, but the leader lock is held by a session
         * of another role, so no instance may be streaming.
         */
        LOCKED_OUT
    }

    /**
     * One sink.
     *
     * @param name the sink's name
     * @param deliveredLsn the position it has delivered
     * @param paused whether it was paused through {@link CaptureEngine#pauseSink}
     * @param queueDepths how many work items wait in each of its partitions' queues; empty when
     *     the engine is not running
     */
    public record SinkStatus(String name, Lsn deliveredLsn, boolean paused, List<Integer> queueDepths) {

        public SinkStatus {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(deliveredLsn, "deliveredLsn");
            queueDepths = List.copyOf(queueDepths);
        }
    }

    /** This status with another phase, such as {@link Phase#STANDBY} for an engine not started yet. */
    public CaptureStatus withPhase(Phase other) {
        return new CaptureStatus(other, receivedLsn, deliveredLsn, lastDeliveredCommit, lastHeartbeat, heartbeatFailure,
                sinks, tableSnapshot);
    }

    /**
     * How far behind the sinks are at {@code now}: the time since the newest transaction every
     * sink has delivered was committed. Empty before the first; never negative, even when the
     * clocks of PostgreSQL and WalStream disagree.
     */
    public Optional<Duration> deliveryLag(Instant now) {
        return lastDeliveredCommit.map(commit -> {
            Duration lag = Duration.between(commit, now);
            return lag.isNegative() ? Duration.ZERO : lag;
        });
    }

    public CaptureStatus {
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(receivedLsn, "receivedLsn");
        Objects.requireNonNull(deliveredLsn, "deliveredLsn");
        Objects.requireNonNull(lastDeliveredCommit, "lastDeliveredCommit");
        Objects.requireNonNull(lastHeartbeat, "lastHeartbeat");
        Objects.requireNonNull(heartbeatFailure, "heartbeatFailure");
        sinks = List.copyOf(sinks);
        Objects.requireNonNull(tableSnapshot, "tableSnapshot");
    }
}
