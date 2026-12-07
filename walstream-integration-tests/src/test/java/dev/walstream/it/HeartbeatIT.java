package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Heartbeats let the slot advance past WAL that only other tables wrote, with a role that is not
 * a superuser, as in production.
 */
@Timeout(120)
class HeartbeatIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final String ROLE = "heartbeat_role";
    private static final String ROLE_PASSWORD = "heartbeat-role-password";

    @Test
    void theSlotAdvancesWhileOnlyUnpublishedTablesChange() throws Exception {
        publishedTable("quiet_items", "id int PRIMARY KEY", "quiet_pub", "quiet_slot");
        execute("CREATE TABLE busy_log (id bigserial PRIMARY KEY, line text)",
                "CREATE ROLE " + ROLE + " WITH LOGIN REPLICATION PASSWORD '" + ROLE_PASSWORD + "'",
                "GRANT SELECT ON quiet_items TO " + ROLE);
        Lsn before = confirmedFlush("quiet_slot");
        SourceConfig asRole = new SourceConfig(POSTGRES.getJdbcUrl(), ROLE, ROLE_PASSWORD, "quiet_slot", "quiet_pub");
        RecordingSink sink = new RecordingSink("recorder");
        CaptureEngine engine = new CaptureEngine(asRole, List.of(SinkConfig.of(sink)), EventTransformer.NONE,
                CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(Duration.ofMillis(200), CaptureOptions.DEFAULT_SILENCE_TIMEOUT));

        EngineRunner runner = EngineRunner.start(engine);
        try {
            execute("INSERT INTO busy_log (line) SELECT 'line ' || n FROM generate_series(1, 1000) AS n");
            Lsn afterWrites = currentWalLsn();

            await().atMost(AWAIT_TIMEOUT).until(() -> runner.running()
                    && confirmedFlush("quiet_slot").compareTo(afterWrites) >= 0);
            assertThat(engine.status().lastHeartbeat()).isPresent();
            assertThat(sink.transactions()).as("a heartbeat is no event").allMatch(batch -> batch.isEmpty());
            assertThat(confirmedFlush("quiet_slot")).isGreaterThan(before);
        } finally {
            runner.stop();
        }
    }

    private static Lsn currentWalLsn() throws Exception {
        try (Connection connection = connect(); Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery("SELECT pg_current_wal_lsn()::text")) {
            rows.next();
            return Lsn.parse(rows.getString(1));
        }
    }
}
