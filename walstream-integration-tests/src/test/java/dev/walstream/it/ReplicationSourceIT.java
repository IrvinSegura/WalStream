package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static dev.walstream.it.StreamCollector.commits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.ReplicationSource;
import dev.walstream.postgres.SourceConfig;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

// Each test runs with both replication clients, on tables and slots of its own.
// A stream that never sees a Commit would otherwise block the build forever.
@Timeout(120)
class ReplicationSourceIT {

    // Commit: type (1) + flags (1) + commit LSN (8), then the transaction's end LSN (8).
    private static final int COMMIT_END_LSN_OFFSET = 10;

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void streamsTheMessagesOfAnInsertInCommitOrder(ReplicationClient client) throws Exception {
        SourceConfig config = tableWithSlot(client, "stream_items", "stream_pub", "stream_slot");
        execute("INSERT INTO stream_items_" + suffix(client) + " VALUES (1, 'walstream')");

        List<RawMessage> received = StreamCollector.collect(config, commits(1));

        // Begin, the table's schema (Relation), the row (Insert), Commit.
        assertThat(received).extracting(RawMessage::type).containsExactly('B', 'R', 'I', 'C');
        RawMessage insert = received.get(2);
        assertThat(new String(insert.data(), StandardCharsets.UTF_8)).contains("walstream");
        assertThat(insert.walStart().isValid()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void withoutConfirmationTheSameChangesStreamAgain(ReplicationClient client) throws Exception {
        SourceConfig config = tableWithSlot(client, "replay_items", "replay_pub", "replay_slot");
        Lsn confirmedBefore = confirmedFlush(config);
        execute("INSERT INTO replay_items_" + suffix(client) + " VALUES (1, 'again')");

        List<RawMessage> first = StreamCollector.collect(config, commits(1));
        List<RawMessage> second = StreamCollector.collect(config, commits(1));

        assertThat(second).isEqualTo(first);
        assertThat(confirmedFlush(config)).isEqualTo(confirmedBefore);
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void confirmedChangesAreNotStreamedAgain(ReplicationClient client) throws Exception {
        SourceConfig config = tableWithSlot(client, "confirm_items", "confirm_pub", "confirm_slot");
        Lsn confirmedBefore = confirmedFlush(config);
        execute("INSERT INTO confirm_items_" + suffix(client) + " VALUES (1, 'first')");

        List<RawMessage> first = StreamCollector.collect(config, (source, message) -> {
            if (message.type() == 'C') {
                source.confirm(new Lsn(message.buffer().getLong(COMMIT_END_LSN_OFFSET)));
            }
        }, received -> commits(1).holds(received) && !confirmedFlush(config).equals(confirmedBefore));
        Lsn commitEnd = new Lsn(first.getLast().buffer().getLong(COMMIT_END_LSN_OFFSET));
        assertThat(confirmedFlush(config)).isEqualTo(commitEnd);

        execute("INSERT INTO confirm_items_" + suffix(client) + " VALUES (2, 'second')");
        List<RawMessage> second = StreamCollector.collect(config, commits(1));

        assertThat(new String(second.get(2).data(), StandardCharsets.UTF_8)).contains("second").doesNotContain("first");
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void explainsAMissingSlot(ReplicationClient client) {
        try (ReplicationSource source = new ReplicationSource(
                config("no_such_slot", "no_such_pub").withReplicationClient(client))) {
            assertThatThrownBy(() -> source.stream(Lsn.ZERO, (message, control) -> { }))
                    .isInstanceOf(ReplicationSetupException.class)
                    .hasMessageContaining("walstream init");
        }
    }

    @ParameterizedTest
    @EnumSource(ReplicationClient.class)
    void waitsForAnEarlierRunToReleaseTheSlot(ReplicationClient client) throws Exception {
        SourceConfig config = tableWithSlot(client, "busy_items", "busy_pub", "busy_slot");
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ReplicationSource earlier = new ReplicationSource(config)) {
            Future<?> holding = executor.submit(() -> {
                earlier.stream(Lsn.ZERO, (message, control) -> { });
                return null;
            });
            await().atMost(Duration.ofSeconds(30)).until(() -> slotActive(config.slot()));
            execute("INSERT INTO busy_items_" + suffix(client) + " VALUES (1, 'after the restart')");
            // As a restarted process finds it: the old connection lets go a little later.
            Thread.ofPlatform().daemon().start(() -> {
                LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());
                earlier.stop();
            });

            List<RawMessage> received = StreamCollector.collect(config, commits(1));

            assertThat(received).extracting(RawMessage::type).contains('I');
            holding.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static boolean slotActive(String slot) throws Exception {
        try (Connection connection = PostgresFixture.connect();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
            statement.setString(1, slot);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    private static SourceConfig tableWithSlot(ReplicationClient client, String table, String publication, String slot)
            throws Exception {
        String suffix = "_" + suffix(client);
        publishedTable(table + suffix, "id int PRIMARY KEY, name text NOT NULL", publication + suffix, slot + suffix);
        return config(slot + suffix, publication + suffix).withReplicationClient(client);
    }

    private static String suffix(ReplicationClient client) {
        return client.name().toLowerCase(Locale.ROOT);
    }

    private static Lsn confirmedFlush(SourceConfig config) throws Exception {
        return PostgresFixture.confirmedFlush(config.slot());
    }
}
