package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.RecordingSink;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Protocol 2: with a small {@code logical_decoding_work_mem}, the server streams a large
 * transaction while it is in progress, and WalStream still delivers it whole, on its commit,
 * without the changes of what rolled back.
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class StreamingTransactionsIT {

    private static final Duration WAIT = Duration.ofSeconds(120);
    private static final String TABLE = "streamed_items";
    private static final String SLOT = "streamed_slot";
    private static final String PUBLICATION = "streamed_pub";
    // Well past 64kB each: the server has to stream them.
    private static final int COMMITTED_ROWS = 4_000;
    private static final int ROLLED_BACK_FROM = 100_001;
    private static final int ROLLED_BACK_ROWS = 2_000;
    private static final int ABORTED_FROM = 200_001;
    private static final int BETWEEN = -2;
    private static final int SENTINEL = -1;

    @Test
    void aLargeTransactionStreamedInProgressArrivesWholeOnItsCommit() throws Exception {
        publishedTable(TABLE, "id int PRIMARY KEY, val text NOT NULL", PUBLICATION, SLOT);
        RecordingSink sink = new RecordingSink("recorder");
        CaptureEngine engine = new CaptureEngine(config(SLOT, PUBLICATION, "-c logical_decoding_work_mem=64kB"),
                List.of(SinkConfig.of(sink)), CaptureOptions.of(Lsn.ZERO, true, 0).withStreamInProgress(true));
        EngineRunner runner = EngineRunner.start(engine);
        try {
            await().atMost(WAIT).until(() -> engine.status().phase() == CaptureStatus.Phase.STREAMING
                    || !runner.running());
            try (Connection large = connect()) {
                large.setAutoCommit(false);
                try (Statement statement = large.createStatement()) {
                    statement.execute(insert(1, COMMITTED_ROWS / 2));
                    // A transaction that commits while the large one is still open, and so comes first.
                    execute("INSERT INTO " + TABLE + " VALUES (" + BETWEEN + ", 'between')");
                    statement.execute("SAVEPOINT undone");
                    statement.execute(insert(ROLLED_BACK_FROM, ROLLED_BACK_ROWS));
                    statement.execute("ROLLBACK TO SAVEPOINT undone");
                    statement.execute(insert(COMMITTED_ROWS / 2 + 1, COMMITTED_ROWS / 2));
                }
                large.commit();
            }
            try (Connection aborted = connect()) {
                aborted.setAutoCommit(false);
                try (Statement statement = aborted.createStatement()) {
                    statement.execute(insert(ABORTED_FROM, COMMITTED_ROWS));
                }
                aborted.rollback();
            }
            execute("INSERT INTO " + TABLE + " VALUES (" + SENTINEL + ", 'sentinel')");

            await().atMost(WAIT).until(() -> seen(sink, SENTINEL) && everythingDelivered(engine)
                    || !runner.running());
            // The server reports its slot statistics within a second or so.
            await().atMost(WAIT).until(() -> slotStatistic("stream_txns") + slotStatistic("spill_txns") > 0);
        } finally {
            runner.stop();
        }

        assertThat(slotStatistic("stream_txns")).as("transactions streamed in progress; %d spilled to disk instead",
                slotStatistic("spill_txns")).isPositive();
        List<TransactionBatch> transactions = sink.transactions().stream()
                .filter(batch -> !batch.events().isEmpty()).toList();
        assertThat(transactions).extracting(batch -> batch.events().size())
                .containsExactly(1, COMMITTED_ROWS, 1);
        assertThat(ids(transactions.get(0))).containsExactly(BETWEEN);
        assertThat(ids(transactions.get(1))).containsExactlyElementsOf(IntStream.rangeClosed(1, COMMITTED_ROWS)
                .boxed().toList());
        assertThat(transactions.get(1).events()).allMatch(event -> event.operation() == Operation.INSERT);
        assertThat(ids(transactions.get(2))).containsExactly(SENTINEL);
        System.out.printf("Streamed transactions: %d, %d events delivered on the large one's commit%n",
                slotStatistic("stream_txns"), transactions.get(1).events().size());
    }

    private static String insert(int from, int rows) {
        return "INSERT INTO " + TABLE + " SELECT i, repeat('x', 100) FROM generate_series(" + from + ", "
                + (from + rows - 1) + ") i";
    }

    // A column of pg_stat_replication_slots for the slot, such as how many transactions it streamed.
    private static long slotStatistic(String column) throws SQLException {
        try (Connection connection = connect();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + column + " FROM pg_stat_replication_slots WHERE slot_name = ?")) {
            statement.setString(1, SLOT);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0;
            }
        }
    }

    private static List<Integer> ids(TransactionBatch batch) {
        return batch.events().stream().map(StreamingTransactionsIT::id).toList();
    }

    private static int id(ChangeEvent event) {
        return (int) ((IntegerValue) event.key().get("id")).value();
    }

    private static boolean seen(RecordingSink sink, int id) {
        return sink.transactions().stream().flatMap(batch -> batch.events().stream())
                .anyMatch(event -> event.key().get("id") instanceof IntegerValue value && value.value() == id);
    }

    private static boolean everythingDelivered(CaptureEngine engine) {
        CaptureStatus status = engine.status();
        return status.deliveredLsn().equals(status.receivedLsn());
    }
}
