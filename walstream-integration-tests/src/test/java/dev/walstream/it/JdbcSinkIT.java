package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static dev.walstream.sinks.TestEvents.commitLsn;
import static dev.walstream.sinks.TestEvents.inserts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.spi.SinkException;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.jdbc.JdbcSink;
import dev.walstream.testkit.RecordingSink;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Change events inserted into PostgreSQL tables exactly once: replays, retries and a second
 * instance writing as the same sink never insert an event twice.
 */
@Timeout(120)
class JdbcSinkIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration SINK_TIMEOUT = Duration.ofSeconds(10);

    @Test
    void aRunThatConfirmedNothingIsReplayedAndEachEventIsStillInsertedOnce() throws Exception {
        publishedTable("jdbc_items", "id int PRIMARY KEY, qty int", "jdbc_pub", "jdbc_slot");
        Destination destination = Destination.create("jdbc_dw_replay");
        List<String> statements = new ArrayList<>();
        for (int id = 1; id <= 10; id++) {
            statements.add("INSERT INTO jdbc_items VALUES (" + id + ", 0)");
        }
        statements.add("UPDATE jdbc_items SET qty = 1");
        statements.add("DELETE FROM jdbc_items WHERE id <= 3");
        execute(statements.toArray(String[]::new));
        Lsn before = confirmedFlush("jdbc_slot");

        // The first run delivers everything but confirms nothing, as if it died right after.
        RecordingSink recorder = new RecordingSink("recorder");
        try (JdbcSink sink = destination.open("warehouse")) {
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config("jdbc_slot", "jdbc_pub"),
                    List.of(SinkConfig.of(sink), SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, false, 0)));
            try {
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && recorder.transactions().size() == 12);
                EventId last = recorder.transactions().getLast().events().getLast().id();
                await().atMost(AWAIT_TIMEOUT).until(() -> sink.offset().equals(Optional.of(last)));
            } finally {
                runner.stop();
            }
        }
        assertThat(confirmedFlush("jdbc_slot")).isEqualTo(before);

        // The second run gets all of it again and confirms it.
        try (JdbcSink sink = destination.open("warehouse")) {
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config("jdbc_slot", "jdbc_pub"),
                    List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0)));
            try {
                Lsn end = recorder.transactions().getLast().endLsn();
                await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("jdbc_slot").equals(end));
            } finally {
                runner.stop();
            }
        }

        List<EventId> expected = recorder.transactions().stream()
                .flatMap(transaction -> transaction.events().stream()).map(ChangeEvent::id).toList();
        // 10 inserts, an update of 10 rows, 3 deletes.
        assertThat(expected).hasSize(10 + 10 + 3);
        assertThat(destination.ids("warehouse")).isEqualTo(expected);
        assertThat(destination.offset("warehouse")).contains(expected.getLast());
        List<StoredEvent> stored = destination.events("warehouse");
        assertThat(stored).extracting(StoredEvent::table).containsOnly("public.jdbc_items");
        // The event column holds the whole event, with its own id.
        assertThat(stored).extracting(StoredEvent::idInEvent)
                .isEqualTo(expected.stream().map(EventId::toString).toList());
        assertThat(stored.subList(0, 10)).allSatisfy(event -> assertThat(event)
                .extracting(StoredEvent::op, StoredEvent::qtyAfter).containsExactly("c", "0"));
        assertThat(stored.subList(10, 20)).allSatisfy(event -> assertThat(event)
                .extracting(StoredEvent::op, StoredEvent::qtyAfter).containsExactly("u", "1"));
        assertThat(stored.subList(20, 23)).allSatisfy(event -> assertThat(event)
                .extracting(StoredEvent::op, StoredEvent::qtyAfter).containsExactly("d", null));
    }

    @Test
    void aDeliveryOverlappingWhatTheDestinationHoldsInsertsOnlyTheRest() throws Exception {
        Destination destination = Destination.create("jdbc_dw_overlap");
        try (JdbcSink sink = destination.open("overlap")) {
            assertThat(sink.offset()).isEmpty();

            sink.deliver(inserts(1, 1, 2));
            sink.deliverGroup(List.of(inserts(1, 1, 2), inserts(2, 3)));
            sink.deliver(inserts(1, 1, 2));

            assertThat(destination.ids("overlap")).containsExactly(new EventId(commitLsn(1), 0),
                    new EventId(commitLsn(1), 1), new EventId(commitLsn(2), 0));
            assertThat(sink.offset()).contains(new EventId(commitLsn(2), 0));
        }
    }

    @Test
    void eventsOutOfOrderStopTheSinkRatherThanBeingSkipped() throws Exception {
        Destination destination = Destination.create("jdbc_dw_order");
        try (JdbcSink sink = destination.open("order")) {
            sink.deliver(inserts(2, 1));

            assertThatThrownBy(() -> sink.deliverGroup(List.of(inserts(4, 2), inserts(3, 3))))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.fatal()).isTrue())
                    .hasMessageContaining("one partition");
            assertThat(destination.ids("order")).as("nothing of the group").containsExactly(new EventId(commitLsn(2), 0));
            // An event behind the offset that also comes after a later one is not silently skipped.
            assertThatThrownBy(() -> sink.deliverGroup(List.of(inserts(5, 4), inserts(1, 5))))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.fatal()).isTrue());
        }
    }

    @Test
    void jsonValuesThatJsonbWouldRejectAreStillInserted() throws Exception {
        publishedTable("jdbc_docs", "id int PRIMARY KEY, doc json", "jdbc_docs_pub", "jdbc_docs_slot");
        Destination destination = Destination.create("jdbc_dw_json");
        execute("INSERT INTO jdbc_docs VALUES (1, '{\"nul\": \"a\\u0000b\", \"huge\": 1e1000000}')");
        RecordingSink recorder = new RecordingSink("recorder");

        try (JdbcSink sink = destination.open("docs")) {
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config("jdbc_docs_slot", "jdbc_docs_pub"),
                    List.of(SinkConfig.of(sink), SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, true, 0)));
            try {
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && recorder.transactions().size() == 1);
                Lsn end = recorder.transactions().getLast().endLsn();
                await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("jdbc_docs_slot").equals(end));
            } finally {
                runner.stop();
            }
        }

        assertThat(destination.ids("docs")).hasSize(1);
    }

    @Test
    void aBatchTheDestinationRejectsFailsWithoutRowDataAndIsNotRetried() throws Exception {
        Destination destination = Destination.create("jdbc_dw_rejected");
        try (JdbcSink sink = destination.open("rejected")) {
            execute("ALTER TABLE jdbc_dw_rejected.events ADD CONSTRAINT no_item_7 CHECK (event::text NOT LIKE '%item 7%')");

            assertThatThrownBy(() -> sink.deliver(inserts(1, 6, 7)))
                    .isInstanceOfSatisfying(SinkException.class, e -> {
                        assertThat(e.retryable()).isFalse();
                        assertThat(e.fatal()).isFalse();
                        assertThat(e).hasMessageContaining("23514");
                        assertThat(fullText(e)).doesNotContain("item 6").doesNotContain("item 7");
                    });
            sink.deliver(inserts(2, 8));

            assertThat(destination.ids("rejected")).containsExactly(new EventId(commitLsn(2), 0));
        }
    }

    @Test
    void aMissingTableStopsTheStreamRatherThanDeadLetteringEveryBatch() throws Exception {
        Destination destination = Destination.create("jdbc_dw_dropped");
        try (JdbcSink sink = destination.open("dropped")) {
            execute("DROP TABLE jdbc_dw_dropped.events");

            assertThatThrownBy(() -> sink.deliver(inserts(1, 1)))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.fatal()).isTrue())
                    .hasMessageContaining("42P01");
        }
    }

    @Test
    void aLockHeldTooLongTimesOutOnTheServerAndTheConnectionStaysUsable() throws Exception {
        Destination destination = Destination.create("jdbc_dw_locked");
        try (JdbcSink sink = destination.open("locked", Duration.ofSeconds(1))) {
            sink.deliver(inserts(1, 1));
            try (Connection holder = connect()) {
                holder.setAutoCommit(false);
                try (PreparedStatement lock = holder.prepareStatement(
                        "SELECT 1 FROM jdbc_dw_locked.offsets WHERE sink = 'locked' FOR UPDATE")) {
                    lock.executeQuery().close();
                }

                assertThatThrownBy(() -> sink.deliver(inserts(2, 2)))
                        .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isTrue())
                        // The lock and statement timeouts are equal, so either may fire first.
                        .hasMessageMatching("(?s).*SQLState (55P03|57014).*");
                holder.rollback();
            }
            sink.deliver(inserts(2, 2));

            assertThat(destination.ids("locked")).hasSize(2);
            try (Connection connection = connect(); PreparedStatement waiting = connection.prepareStatement(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'walstream-sink-locked'")) {
                try (ResultSet result = waiting.executeQuery()) {
                    result.next();
                    assertThat(result.getInt(1)).as("one connection, still the same").isEqualTo(1);
                }
            }
        }
    }

    @Test
    void sinksSharingTheTablesKeepTheirOwnOffsets() throws Exception {
        Destination destination = Destination.create("jdbc_dw_shared");
        try (JdbcSink first = destination.open("first"); JdbcSink second = destination.open("second")) {
            first.deliver(inserts(1, 1));
            second.deliverGroup(List.of(inserts(1, 1), inserts(2, 2)));

            assertThat(destination.ids("first")).hasSize(1);
            assertThat(destination.ids("second")).hasSize(2);
            assertThat(first.offset()).contains(new EventId(commitLsn(1), 0));
        }
    }

    @Test
    void aLostConnectionIsRetryableAndTheNextDeliveryReconnects() throws Exception {
        Destination destination = Destination.create("jdbc_dw_lost");
        try (JdbcSink sink = destination.open("lost")) {
            sink.deliver(inserts(1, 1));
            execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                    + " WHERE application_name = 'walstream-sink-lost'");

            assertThatThrownBy(() -> sink.deliver(inserts(2, 2)))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isTrue());
            sink.deliver(inserts(2, 2));

            assertThat(destination.ids("lost")).hasSize(2);
        }
    }

    @Test
    void twoInstancesWritingAsTheSameSinkTakeTurns() throws Exception {
        Destination destination = Destination.create("jdbc_dw_failover");
        List<TransactionBatch> transactions = transactions(50);

        // Both deliver each transaction at the same moment, so every delivery contends for the lock.
        onTwoInstances(destination, "failover", (sink, rounds) -> {
            for (TransactionBatch transaction : transactions) {
                rounds.startTogether();
                sink.deliver(transaction);
            }
        });

        assertThat(destination.ids("failover")).isEqualTo(idsOf(transactions));
        assertThat(destination.offset("failover")).contains(idsOf(transactions).getLast());
    }

    @Test
    void twoInstancesWithGroupsThatOverlapDifferentlyInsertEachEventOnce() throws Exception {
        Destination destination = Destination.create("jdbc_dw_staggered");
        List<TransactionBatch> transactions = transactions(60);
        // One delivers groups of 3 transactions and the other of 4, each round started together, so
        // the one behind often finds part of its group already written and inserts only the rest.
        List<Integer> groupSizes = List.of(3, 4);
        AtomicInteger next = new AtomicInteger();

        onTwoInstances(destination, "staggered", (sink, rounds) -> {
            int size = groupSizes.get(next.getAndIncrement());
            for (int from = 0; from < transactions.size(); from += size) {
                rounds.startTogether();
                sink.deliverGroup(transactions.subList(from, Math.min(from + size, transactions.size())));
            }
        });

        assertThat(destination.ids("staggered")).isEqualTo(idsOf(transactions));
        assertThat(destination.offset("staggered")).contains(idsOf(transactions).getLast());
    }

    // Transactions 1 to `count`, each inserting two rows.
    private static List<TransactionBatch> transactions(int count) {
        List<TransactionBatch> transactions = new ArrayList<>();
        for (long xid = 1; xid <= count; xid++) {
            transactions.add(inserts(xid, xid * 10, xid * 10 + 1));
        }
        return transactions;
    }

    private static List<EventId> idsOf(List<TransactionBatch> transactions) {
        return transactions.stream().flatMap(transaction -> transaction.events().stream()).map(ChangeEvent::id)
                .toList();
    }

    /** What each of two instances, writing as the same sink, does. */
    @FunctionalInterface
    private interface InstanceWork {
        void run(JdbcSink sink, Rounds rounds) throws Exception;
    }

    /** Starts each round of both instances at the same moment; one that is done stops counting. */
    private static final class Rounds {

        private final Phaser phaser = new Phaser(2);

        void startTogether() throws InterruptedException, TimeoutException {
            phaser.awaitAdvanceInterruptibly(phaser.arrive(), AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }

        void leave() {
            phaser.arriveAndDeregister();
        }
    }

    // Runs `work` on two instances of the same sink at once, each on its own thread.
    private static void onTwoInstances(Destination destination, String name, InstanceWork work) throws Exception {
        Rounds rounds = new Rounds();
        try (JdbcSink first = destination.open(name); JdbcSink second = destination.open(name)) {
            ExecutorService threads = Executors.newFixedThreadPool(2);
            try {
                CompletionService<Void> instances = new ExecutorCompletionService<>(threads);
                for (JdbcSink sink : List.of(first, second)) {
                    instances.submit(() -> {
                        try {
                            work.run(sink, rounds);
                        } finally {
                            // The other instance must not wait for one that failed or finished.
                            rounds.leave();
                        }
                        return null;
                    });
                }
                // In the order they finish, so the first failure is the one reported.
                for (int finished = 0; finished < 2; finished++) {
                    instances.take().get();
                }
            } finally {
                // Before the sinks close: a thread still running would open a new connection.
                threads.shutdownNow();
                threads.awaitTermination(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
        }
    }

    // The message of a failure and of every cause, where row data could hide.
    private static String fullText(Throwable failure) {
        StringBuilder text = new StringBuilder();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            text.append(cause).append('\n');
            if (cause instanceof SQLException sql && sql.getNextException() != null) {
                text.append(sql.getNextException()).append('\n');
            }
        }
        return text.toString();
    }

    /** A row of the events table, with the parts of its event the tests look at. */
    private record StoredEvent(String op, String table, String idInEvent, String qtyAfter) {}

    /** A schema of the test database that holds a pair of events and offsets tables. */
    private record Destination(String schema) {

        static Destination create(String schema) throws SQLException {
            execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE", "CREATE SCHEMA " + schema);
            return new Destination(schema);
        }

        JdbcSink open(String name) throws SQLException {
            return open(name, SINK_TIMEOUT);
        }

        JdbcSink open(String name, Duration timeout) throws SQLException {
            return JdbcSink.open(name, POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                    POSTGRES.getPassword().toCharArray(), new TableId(schema, "events"), new TableId(schema, "offsets"),
                    timeout);
        }

        List<EventId> ids(String sink) throws SQLException {
            return eventIds("SELECT commit_lsn::text AS commit_lsn_text, event_index FROM " + schema + ".events WHERE sink = ?"
                    + " ORDER BY commit_lsn, event_index", sink);
        }

        List<StoredEvent> events(String sink) throws SQLException {
            List<StoredEvent> events = new ArrayList<>();
            try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(
                    "SELECT op, table_name, event->>'id', event->'after'->>'qty' FROM " + schema + ".events"
                            + " WHERE sink = ? ORDER BY commit_lsn, event_index")) {
                statement.setString(1, sink);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        events.add(new StoredEvent(result.getString(1), result.getString(2), result.getString(3),
                                result.getString(4)));
                    }
                }
            }
            return events;
        }

        Optional<EventId> offset(String sink) throws SQLException {
            return eventIds("SELECT commit_lsn::text, event_index FROM " + schema + ".offsets WHERE sink = ?", sink)
                    .stream().findFirst();
        }

        private static List<EventId> eventIds(String sql, String sink) throws SQLException {
            List<EventId> ids = new ArrayList<>();
            try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, sink);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        ids.add(new EventId(Lsn.parse(result.getString(1)), result.getInt(2)));
                    }
                }
            }
            return ids;
        }
    }
}
