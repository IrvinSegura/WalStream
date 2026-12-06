package dev.walstream.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.TableSnapshotRequestResult;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The standby and leader logic, with a fake lock and engine; HighAvailabilityIT runs it for real. */
@Timeout(30)
class LeadershipTest {

    private static final Duration INTERVAL = Duration.ofMillis(20);
    private static final Duration AWAIT = Duration.ofSeconds(10);

    private final StringWriter stderr = new StringWriter();
    private final FakeEngine engine = new FakeEngine();
    private final FakeElection election = new FakeElection();

    @Test
    void withoutAnElectionTheEngineRunsAtOnce() throws Exception {
        Leadership leadership = new Leadership(engine, Optional.empty(), "slot", "walstream", INTERVAL, out());
        engine.returns.countDown();

        leadership.run();

        assertThat(engine.runs.get()).isEqualTo(1);
        assertThat(stderr.toString()).isEmpty();
    }

    @Test
    void aStandbyStopsWithoutRunningTheEngine() throws Exception {
        election.free = false;
        election.holder = Optional.of("walstream");
        Leadership leadership = leadership();
        CompletableFuture<Void> running = runAsync(leadership);
        await().atMost(AWAIT).until(() -> leadership.status().phase() == CaptureStatus.Phase.STANDBY);

        leadership.stop();
        running.get(5, TimeUnit.SECONDS);

        assertThat(engine.runs.get()).isZero();
        assertThat(stderr.toString()).containsOnlyOnce("standby: another instance leads slot orders_slot");
        assertThat(election.released.get()).isPositive();
    }

    @Test
    void anUnreachableSourceIsReportedOncePerOutage() throws Exception {
        election.failure = new SQLException("connection refused", "08001");
        Leadership leadership = leadership();
        CompletableFuture<Void> running = runAsync(leadership);
        await().atMost(AWAIT).until(() -> election.tries.get() >= 5);

        election.failure = null;
        election.free = true;
        engine.returns.countDown();
        running.get(5, TimeUnit.SECONDS);

        assertThat(stderr.toString()).containsOnlyOnce("cannot reach the source")
                .contains("leading: this instance holds the leader lock of slot orders_slot");
        assertThat(engine.runs.get()).isEqualTo(1);
    }

    @Test
    void aLockHeldByAnotherRoleIsNotAStandby() throws Exception {
        election.free = false;
        election.holder = Optional.of("intruder");
        Leadership leadership = leadership();
        CompletableFuture<Void> running = runAsync(leadership);

        await().atMost(AWAIT).until(() -> leadership.status().phase() == CaptureStatus.Phase.LOCKED_OUT);
        assertThat(stderr.toString()).containsOnlyOnce("is held by role intruder, not walstream");

        election.holder = Optional.of("walstream");
        await().atMost(AWAIT).until(() -> leadership.status().phase() == CaptureStatus.Phase.STANDBY);
        leadership.stop();
        running.get(5, TimeUnit.SECONDS);
    }

    @Test
    void losingTheLockStopsTheEngineAndFailsTheRun() throws Exception {
        Leadership leadership = leadership();
        CompletableFuture<Void> running = runAsync(leadership);
        await().atMost(AWAIT).until(() -> engine.runs.get() == 1);
        assertThat(leadership.status().phase()).isEqualTo(CaptureStatus.Phase.STREAMING);

        SQLException timeout = new SQLException("read timed out", "08006");
        election.heldFailure = timeout;

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> running.get(5, TimeUnit.SECONDS));
        assertThat(failure.getCause()).isInstanceOf(SQLException.class)
                .hasMessageContaining("Lost the leader lock of slot orders_slot").hasCause(timeout);
        assertThat(((SQLException) failure.getCause()).getSQLState()).isEqualTo(Leadership.CONNECTION_FAILURE);
        assertThat(engine.stops.get()).isEqualTo(1);
        assertThat(election.released.get()).isPositive();
    }

    @Test
    void aStopDuringACheckIsNotALostLock() throws Exception {
        Leadership leadership = leadership();
        CompletableFuture<Void> running = runAsync(leadership);
        await().atMost(AWAIT).until(() -> engine.runs.get() == 1);

        // The next check blocks, and fails once the engine has returned, as a closed socket would.
        CountDownLatch checking = new CountDownLatch(1);
        election.blockCheck = checking;
        await().atMost(AWAIT).until(() -> election.blocked);
        leadership.stop();
        engine.returns.countDown();
        await().atMost(AWAIT).until(() -> engine.returned);
        checking.countDown();

        running.get(5, TimeUnit.SECONDS);
        assertThat(stderr.toString()).doesNotContain("Lost the leader lock");
    }

    private Leadership leadership() {
        return new Leadership(engine, Optional.of(election), "orders_slot", "walstream", INTERVAL, out());
    }

    private PrintWriter out() {
        return new PrintWriter(stderr, true);
    }

    private static CompletableFuture<Void> runAsync(Leadership leadership) {
        CompletableFuture<Void> running = new CompletableFuture<>();
        Thread.ofVirtual().start(() -> {
            try {
                leadership.run();
                running.complete(null);
            } catch (Exception e) {
                running.completeExceptionally(e);
            }
        });
        return running;
    }

    /** An engine that streams until stopped, or until {@code returns} is counted down. */
    private static final class FakeEngine implements Leadership.Engine {

        final AtomicInteger runs = new AtomicInteger();
        final AtomicInteger stops = new AtomicInteger();
        final CountDownLatch returns = new CountDownLatch(1);
        volatile boolean returned;

        @Override
        public void run() throws InterruptedException {
            runs.incrementAndGet();
            returns.await();
            returned = true;
        }

        @Override
        public void stop() {
            stops.incrementAndGet();
            if (runs.get() > 0) {
                returns.countDown();
            }
        }

        @Override
        public CaptureStatus status() {
            CaptureStatus.Phase phase = runs.get() == 0 ? CaptureStatus.Phase.NOT_STARTED
                    : returned ? CaptureStatus.Phase.STOPPED : CaptureStatus.Phase.STREAMING;
            return new CaptureStatus(phase, Lsn.ZERO, Lsn.ZERO, Optional.empty(), Optional.empty(), Optional.empty(),
                    List.of(), Optional.empty());
        }

        @Override
        public boolean pauseSink(String sink) {
            return false;
        }

        @Override
        public boolean resumeSink(String sink) {
            return false;
        }

        @Override
        public TableSnapshotRequestResult snapshotTable(TableId table) {
            throw new UnsupportedOperationException();
        }
    }

    /** A lock whose answers the test sets. */
    private final class FakeElection implements Leadership.Election {

        volatile boolean free = true;
        volatile Optional<String> holder = Optional.empty();
        volatile SQLException failure;
        volatile SQLException heldFailure;
        volatile CountDownLatch blockCheck;
        volatile boolean blocked;
        final AtomicInteger tries = new AtomicInteger();
        final AtomicInteger released = new AtomicInteger();

        @Override
        public boolean tryAcquire() throws SQLException {
            tries.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
            return free;
        }

        @Override
        public Optional<String> holderRole() {
            return holder;
        }

        @Override
        public boolean isHeld() throws SQLException {
            CountDownLatch block = blockCheck;
            if (block != null) {
                blocked = true;
                try {
                    block.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new SQLException("socket closed", "08006");
            }
            if (heldFailure != null) {
                throw heldFailure;
            }
            return true;
        }

        @Override
        public void release() {
            released.incrementAndGet();
        }

        @Override
        public void close() {
            release();
        }
    }
}
