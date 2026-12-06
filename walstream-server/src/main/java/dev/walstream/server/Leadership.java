package dev.walstream.server;

import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureControl;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.TableSnapshotRequestResult;
import java.io.PrintWriter;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Runs the engine, first waiting to lead when high availability is on (ADR-0015), and shows its
 * status with {@link CaptureStatus.Phase#STANDBY} or {@link CaptureStatus.Phase#LOCKED_OUT}
 * meanwhile. The admin API reaches the engine through it.
 */
final class Leadership implements CaptureControl, AutoCloseable {

    // SQLSTATE connection_failure: losing the lock fails the run like a dropped connection.
    static final String CONNECTION_FAILURE = "08006";
    // How long run() waits for the watcher after the engine returns: a check in progress ends
    // within its timeout, one check interval.
    private static final int WATCHER_JOIN_INTERVALS = 2;

    /** The leader lock, as Leadership uses it; {@link dev.walstream.postgres.LeaderLock} in production. */
    interface Election extends AutoCloseable {

        /** Takes the lock if free; true if this instance holds it. */
        boolean tryAcquire() throws SQLException;

        /** The role of the session holding the lock, if any. */
        Optional<String> holderRole() throws SQLException;

        /** Whether this instance still holds it; throws when the server cannot be asked. */
        boolean isHeld() throws SQLException;

        /** Gives it up. */
        void release();

        @Override
        void close();
    }

    /** The engine, as Leadership drives it. */
    interface Engine extends CaptureControl {

        void run() throws SQLException, InterruptedException;

        void stop();
    }

    private final Engine engine;
    // Empty with high availability off.
    private final Optional<Election> election;
    private final String slot;
    private final String role;
    private final Duration checkInterval;
    private final PrintWriter stderr;
    private final CountDownLatch stopRequested = new CountDownLatch(1);
    // Counted down once the engine returned, so the watcher never mistakes a stop for a lost lock.
    private final CountDownLatch engineReturned = new CountDownLatch(1);
    private volatile SQLException lockLost;
    private volatile CaptureStatus.Phase waiting;

    /**
     * @param election the leader lock; empty to run the engine at once
     * @param slot the slot the instances share, for messages
     * @param role the role WalStream connects as: a lock held by another role is not a leader's
     * @param checkInterval how often to try the lock while waiting, and to check it while leading
     * @param stderr where the standby and leader messages go
     */
    Leadership(Engine engine, Optional<Election> election, String slot, String role, Duration checkInterval,
            PrintWriter stderr) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.election = Objects.requireNonNull(election, "election");
        this.slot = Objects.requireNonNull(slot, "slot");
        this.role = Objects.requireNonNull(role, "role");
        this.checkInterval = Objects.requireNonNull(checkInterval, "checkInterval");
        this.stderr = Objects.requireNonNull(stderr, "stderr");
    }

    /**
     * Runs the engine; with an election, once this instance leads, and until it no longer does.
     *
     * @throws SQLException with SQLSTATE {@code 08006} if the lock was lost while streaming
     */
    void run() throws SQLException, InterruptedException {
        if (election.isEmpty()) {
            engine.run();
            return;
        }
        Election lock = election.get();
        try {
            if (!awaitLeadership(lock)) {
                return;
            }
            Thread watcher = Thread.ofVirtual().name("walstream-leader-watch").start(() -> watchLeaderLock(lock));
            try {
                engine.run();
            } finally {
                engineReturned.countDown();
                watcher.join(checkInterval.multipliedBy(WATCHER_JOIN_INTERVALS));
            }
            SQLException lost = lockLost;
            if (lost != null) {
                throw lost;
            }
        } finally {
            lock.release();
        }
    }

    // True once this instance leads; false on a stop first.
    private boolean awaitLeadership(Election lock) throws InterruptedException {
        waiting = CaptureStatus.Phase.STANDBY;
        boolean unreachable = false;
        Optional<String> lastHolder = Optional.empty();
        try {
            while (stopRequested.getCount() > 0) {
                try {
                    if (lock.tryAcquire()) {
                        printLine("leading: this instance holds the leader lock of slot " + slot);
                        return stopRequested.getCount() > 0;
                    }
                    unreachable = false;
                    Optional<String> holder = lock.holderRole();
                    if (!holder.equals(lastHolder)) {
                        announce(holder);
                        lastHolder = holder;
                    }
                } catch (SQLException e) {
                    // Once per outage; every attempt connects again.
                    if (!unreachable) {
                        printLine("warning: standby: cannot reach the source to take the leader lock of slot "
                                + slot + ": " + e.getMessage());
                        unreachable = true;
                    }
                }
                if (stopRequested.await(checkInterval.toMillis(), TimeUnit.MILLISECONDS)) {
                    return false;
                }
            }
            return false;
        } finally {
            waiting = null;
        }
    }

    // A lock held by another role means no WalStream instance may be streaming.
    private void announce(Optional<String> holder) {
        if (holder.isPresent() && !holder.get().equals(role)) {
            waiting = CaptureStatus.Phase.LOCKED_OUT;
            printLine("warning: the leader lock of slot " + slot + " is held by role " + holder.get()
                    + ", not " + role + ": no instance may be streaming. Find that session in pg_locks and end it");
        } else {
            waiting = CaptureStatus.Phase.STANDBY;
            printLine("standby: another instance leads slot " + slot + "; trying again every "
                    + checkInterval.toSeconds() + "s");
        }
    }

    // While streaming: stops the engine as soon as the lock is gone, so this instance stops
    // reading what another leader may read too.
    private void watchLeaderLock(Election lock) {
        try {
            while (!engineReturned.await(checkInterval.toMillis(), TimeUnit.MILLISECONDS)) {
                SQLException lost = check(lock);
                // Checked again: a stop may have closed the connection under the check.
                if (lost != null && engineReturned.getCount() > 0) {
                    lockLost = lost;
                    printLine("warning: " + lost.getMessage());
                    engine.stop();
                    return;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Null while the lock is held; otherwise the failure run() throws, with its cause.
    private SQLException check(Election lock) {
        try {
            if (lock.isHeld()) {
                return null;
            }
            return lost(null);
        } catch (SQLException e) {
            return lost(e);
        }
    }

    private SQLException lost(SQLException cause) {
        return new SQLException("Lost the leader lock of slot " + slot + " while streaming; another instance may"
                + " lead now. Start this one again to wait as a standby", CONNECTION_FAILURE, cause);
    }

    void stop() {
        stopRequested.countDown();
        engine.stop();
    }

    private void printLine(String message) {
        stderr.println(message);
        stderr.flush();
    }

    @Override
    public CaptureStatus status() {
        CaptureStatus status = engine.status();
        CaptureStatus.Phase phase = waiting;
        return phase == null ? status : status.withPhase(phase);
    }

    @Override
    public boolean pauseSink(String sink) {
        return engine.pauseSink(sink);
    }

    @Override
    public boolean resumeSink(String sink) {
        return engine.resumeSink(sink);
    }

    @Override
    public TableSnapshotRequestResult snapshotTable(TableId table) {
        return engine.snapshotTable(table);
    }

    /** Stops waiting, if it was, and releases the lock. */
    @Override
    public void close() {
        stopRequested.countDown();
        election.ifPresent(Election::close);
    }
}
