package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The engine confirms only what every sink delivered, and a stalled sink does not cost the connection. */
@Timeout(120)
class SafeConfirmationIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final String COLUMNS = "id int PRIMARY KEY";

    @Test
    void neverConfirmsPastTheSlowestSink() throws Exception {
        publishedTable("safe_items", COLUMNS, "safe_pub", "safe_slot");
        Lsn before = confirmedFlush("safe_slot");
        execute("INSERT INTO safe_items VALUES (1)", "INSERT INTO safe_items VALUES (2)",
                "INSERT INTO safe_items VALUES (3)");
        RecordingSink fast = new RecordingSink("fast");
        RecordingSink slow = new RecordingSink("slow");
        slow.hold();

        EngineRunner runner = EngineRunner.start(new CaptureEngine(config("safe_slot", "safe_pub"),
                List.of(SinkConfig.of(fast), SinkConfig.of(slow)), CaptureOptions.of(Lsn.ZERO, true, 0)));
        try {
            await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && fast.transactions().size() == 3);
            // Long enough for a confirmation to reach the server, had one been sent.
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                    .until(() -> confirmedFlush("safe_slot").equals(before));

            slow.release();

            Lsn last = fast.transactions().getLast().endLsn();
            await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("safe_slot").equals(last));
            assertThat(slow.transactions()).isEqualTo(fast.transactions());
        } finally {
            runner.stop();
        }
    }

    @Test
    void aStalledSinkDoesNotGetTheConnectionDropped() throws Exception {
        publishedTable("stalled_items", COLUMNS, "stalled_pub", "stalled_slot");
        execute("INSERT INTO stalled_items VALUES (1)", "INSERT INTO stalled_items VALUES (2)",
                "INSERT INTO stalled_items VALUES (3)", "INSERT INTO stalled_items VALUES (4)",
                "INSERT INTO stalled_items VALUES (5)");
        RecordingSink stalled = new RecordingSink("stalled");
        stalled.hold();
        // One transaction in delivery and one queued: the reader soon has to wait for room.
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0);
        // PostgreSQL drops a replication connection it hears nothing from for this long (60 s by default).
        CaptureEngine engine = new CaptureEngine(config("stalled_slot", "stalled_pub", "-c wal_sender_timeout=2s"),
                List.of(SinkConfig.of(stalled).withQueueCapacity(1)), options);

        EngineRunner runner = EngineRunner.start(engine);
        try {
            int walSender = await().atMost(AWAIT_TIMEOUT).until(() -> walSenderPid("stalled_slot"), pid -> pid != 0);
            // Three times the timeout without reading: only the keepalives keep it open.
            await().during(Duration.ofSeconds(6)).atMost(Duration.ofSeconds(10))
                    .until(() -> runner.running() && walSenderPid("stalled_slot") == walSender);

            stalled.release();

            await().atMost(AWAIT_TIMEOUT).until(() -> stalled.transactions().size() == 5);
            Lsn last = stalled.transactions().getLast().endLsn();
            await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("stalled_slot").equals(last));
            assertThat(walSenderPid("stalled_slot")).isEqualTo(walSender);
        } finally {
            runner.stop();
        }
    }

    /** The process streaming from the slot; 0 when none is. */
    private static int walSenderPid(String slot) throws SQLException {
        try (Connection connection = connect();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT coalesce(active_pid, 0) FROM pg_replication_slots WHERE slot_name = ?")) {
            statement.setString(1, slot);
            try (ResultSet rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }
}
