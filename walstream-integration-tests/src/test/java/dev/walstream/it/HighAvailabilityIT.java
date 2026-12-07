package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.PASSWORD_ENV;
import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.awaitility.Awaitility.await;

import dev.walstream.engine.CaptureStatus;
import dev.walstream.server.WalStreamApplication;
import dev.walstream.server.config.ConfigLoader;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Two instances of {@code walstream run} sharing one slot: one leads, the other waits (ADR-0015). */
@Timeout(180)
class HighAvailabilityIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);

    @TempDir
    Path directory;

    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void stopThreads() throws InterruptedException {
        threads.shutdownNow();
        threads.awaitTermination(30, TimeUnit.SECONDS);
    }

    @Test
    void aStandbyTakesOverWhenTheLeaderStops() throws Exception {
        publishedTable("ha_stop_items", "id int PRIMARY KEY, name text", "ha_stop_pub", "ha_stop_slot");
        try (Instance first = start("ha_stop", "first")) {
            awaitPhase(first, CaptureStatus.Phase.STREAMING);
            try (Instance second = start("ha_stop", "second")) {
                awaitPhase(second, CaptureStatus.Phase.STANDBY);

                execute("INSERT INTO ha_stop_items VALUES (1, 'while the first leads')");
                await().atMost(AWAIT_TIMEOUT).until(() -> first.events().size() == 1);

                first.application.stop();
                first.running.get(30, TimeUnit.SECONDS);
                awaitPhase(second, CaptureStatus.Phase.STREAMING);
                execute("INSERT INTO ha_stop_items VALUES (2, 'after the second took over')");
                await().atMost(AWAIT_TIMEOUT).until(() -> second.events().stream()
                        .anyMatch(event -> event.contains("after the second took over")));

                assertThat(first.events()).singleElement().asString().contains("while the first leads");
                assertThat(first.stderr()).contains("leading: this instance holds the leader lock of slot ha_stop_slot");
                assertThat(second.stderr()).contains("standby: another instance leads slot ha_stop_slot");
            }
        }
    }

    @Test
    void aLeaderThatLosesTheLockStopsAndTheStandbyTakesOver() throws Exception {
        publishedTable("ha_lost_items", "id int PRIMARY KEY, name text", "ha_lost_pub", "ha_lost_slot");
        try (Instance first = start("ha_lost", "first"); Instance second = start("ha_lost", "second")) {
            await().atMost(AWAIT_TIMEOUT).until(() -> phases(first, second)
                    .containsAll(List.of(CaptureStatus.Phase.STREAMING, CaptureStatus.Phase.STANDBY)));
            Instance leader = first.application.status().phase() == CaptureStatus.Phase.STREAMING ? first : second;
            Instance standby = leader == first ? second : first;

            // As if the leader's connection to the lock died: the server releases the lock.
            execute("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND granted"
                    + " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())");

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> leader.running.get(30, TimeUnit.SECONDS));
            assertThat(failure.getCause()).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Lost the leader lock of slot ha_lost_slot");
            assertThat(((SQLException) failure.getCause()).getSQLState()).isEqualTo("08006");

            awaitPhase(standby, CaptureStatus.Phase.STREAMING);
            execute("INSERT INTO ha_lost_items VALUES (1, 'after the leader lost the lock')");
            await().atMost(AWAIT_TIMEOUT).until(() -> standby.events().stream()
                    .anyMatch(event -> event.contains("after the leader lost the lock")));
            assertThat(leader.events()).isEmpty();
        }
    }

    @Test
    void aStandbyStopsWithoutEverStreaming() throws Exception {
        publishedTable("ha_idle_items", "id int PRIMARY KEY, name text", "ha_idle_pub", "ha_idle_slot");
        try (Instance first = start("ha_idle", "first")) {
            awaitPhase(first, CaptureStatus.Phase.STREAMING);
            try (Instance second = start("ha_idle", "second")) {
                awaitPhase(second, CaptureStatus.Phase.STANDBY);

                second.application.stop();
                second.running.get(10, TimeUnit.SECONDS);

                execute("INSERT INTO ha_idle_items VALUES (1, 'only the leader sees this')");
                await().atMost(AWAIT_TIMEOUT).until(() -> first.events().size() == 1);
                assertThat(second.events()).isEmpty();
                assertThat(first.application.status().phase()).isEqualTo(CaptureStatus.Phase.STREAMING);
            }
        }
    }

    @Test
    void aLockTakenByAnotherRoleIsReportedNotWaitedOnQuietly() throws Exception {
        publishedTable("ha_squat_items", "id int PRIMARY KEY, name text", "ha_squat_pub", "ha_squat_slot");
        execute("DROP ROLE IF EXISTS ha_intruder", "CREATE ROLE ha_intruder LOGIN PASSWORD 'intruder'");
        long key;
        try (Instance first = start("ha_squat", "first")) {
            awaitPhase(first, CaptureStatus.Phase.STREAMING);
            // Anyone can read the key of a held advisory lock.
            key = leaderLockKey();
        }
        // A role that is not WalStream's takes the free lock first.
        try (Connection intruder = DriverManager.getConnection(POSTGRES.getJdbcUrl(), "ha_intruder", "intruder");
                PreparedStatement lock = intruder.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            lock.setLong(1, key);
            try (ResultSet taken = lock.executeQuery()) {
                taken.next();
                assertThat(taken.getBoolean(1)).isTrue();
            }
            try (Instance second = start("ha_squat", "second")) {
                awaitPhase(second, CaptureStatus.Phase.LOCKED_OUT);
                assertThat(second.stderr()).contains("is held by role ha_intruder");

                try (PreparedStatement unlock = intruder.prepareStatement("SELECT pg_advisory_unlock(?)")) {
                    unlock.setLong(1, key);
                    unlock.executeQuery().close();
                }
                awaitPhase(second, CaptureStatus.Phase.STREAMING);
            }
        }
    }

    private static long leaderLockKey() throws SQLException {
        try (Connection connection = PostgresFixture.connect();
                Statement statement = connection.createStatement();
                ResultSet held = statement.executeQuery("SELECT (classid::bigint << 32) | objid::bigint FROM pg_locks"
                        + " WHERE locktype = 'advisory' AND granted AND objsubid = 1")) {
            assertThat(held.next()).isTrue();
            return held.getLong(1);
        }
    }

    private static List<CaptureStatus.Phase> phases(Instance... instances) {
        return Arrays.stream(instances).map(instance -> instance.application.status().phase()).toList();
    }

    private static void awaitPhase(Instance instance, CaptureStatus.Phase phase) {
        await().atMost(AWAIT_TIMEOUT).until(() -> instance.application.status().phase() == phase);
    }

    // One instance with a file sink of its own, running on its own thread.
    private Instance start(String prefix, String name) throws IOException {
        Path events = directory.resolve(name + ".jsonl");
        Path config = directory.resolve(name + ".yml");
        Files.writeString(config, """
                source:
                  jdbcUrl: "%s"
                  user: %s
                  passwordEnv: %s
                  slot: %s_slot
                  publication: %s_pub
                sinks:
                  - name: archive
                    type: file
                    path: %s
                admin:
                  enabled: false
                highAvailability:
                  checkInterval: 1s
                """.formatted(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), PASSWORD_ENV, prefix, prefix,
                events.getFileName()), StandardCharsets.UTF_8);
        StringWriter stderr = new StringWriter();
        WalStreamApplication application = WalStreamApplication.open(ConfigLoader.load(config, System::getenv),
                new PrintWriter(new StringWriter()), new PrintWriter(stderr, true), System::getenv);
        Future<?> running = threads.submit(() -> {
            application.run();
            return null;
        });
        return new Instance(application, running, events, stderr);
    }

    private record Instance(WalStreamApplication application, Future<?> running, Path file, StringWriter errors)
            implements AutoCloseable {

        List<String> events() throws IOException {
            return Files.exists(file) ? Files.readAllLines(file, StandardCharsets.UTF_8) : List.of();
        }

        String stderr() {
            return errors.toString();
        }

        @Override
        public void close() throws IOException, TimeoutException {
            application.stop();
            try {
                running.get(30, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                // Asserted on where it matters.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            application.close();
        }
    }
}
