package dev.walstream.benchmarks.load;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * The application side of the load test: inserts price rows into {@code bench_prices}, each
 * stamped in {@code sent_nanos} with {@link System#nanoTime()} right before its commit.
 */
final class Workload {

    static final String TABLE = "bench_prices";
    static final String CREATE_TABLE = "CREATE TABLE " + TABLE + " (id bigserial PRIMARY KEY,"
            + " product_id bigint NOT NULL, amount numeric(12, 2) NOT NULL, currency text NOT NULL,"
            + " observed_at timestamptz NOT NULL DEFAULT now(), sent_nanos bigint NOT NULL)";
    private static final String INSERT = "INSERT INTO " + TABLE
            + " (product_id, amount, currency, sent_nanos) VALUES (?, ?, 'MXN', ?)";
    private static final long PRODUCTS = 1_000;
    // Negative sent_nanos: counted, not timed (see LatencySink).
    private static final String BIG_TRANSACTION = "INSERT INTO " + TABLE
            + " (product_id, amount, currency, sent_nanos)"
            + " SELECT g % " + PRODUCTS + " + 1, 1000.00, 'MXN', -1 FROM generate_series(1, ?) g";

    private final String jdbcUrl;
    private final String user;
    private final String password;

    Workload(String jdbcUrl, String user, String password) {
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
    }

    /**
     * Inserts {@code rows} rows as fast as {@code writers} connections can, in transactions of
     * {@code rowsPerTransaction}, and returns how long it took.
     */
    Duration burst(int rows, int writers, int rowsPerTransaction) throws InterruptedException, SQLException {
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            List<Future<?>> done = new ArrayList<>();
            long started = System.nanoTime();
            for (int writer = 0; writer < writers; writer++) {
                int share = rows / writers + (writer < rows % writers ? 1 : 0);
                done.add(pool.submit(() -> {
                    insert(share, rowsPerTransaction);
                    return null;
                }));
            }
            for (Future<?> writer : done) {
                await(writer);
            }
            return Duration.ofNanos(System.nanoTime() - started);
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Inserts one row per transaction, {@code perSecond} times a second, for {@code duration}, from
     * one connection. Falls behind, rather than bursting to catch up, if the database cannot keep up.
     *
     * @return how long it took, which is longer than {@code duration} if it fell behind
     */
    Duration steady(int perSecond, Duration duration) throws SQLException {
        long period = TimeUnit.SECONDS.toNanos(1) / perSecond;
        int total = (int) (duration.toSeconds() * perSecond);
        long started = System.nanoTime();
        try (Connection connection = connect(); PreparedStatement insert = connection.prepareStatement(INSERT)) {
            connection.setAutoCommit(true);
            long next = System.nanoTime();
            for (int row = 0; row < total; row++) {
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    LockSupport.parkNanos(wait);
                }
                bind(insert, row, System.nanoTime());
                insert.executeUpdate();
                next = Math.max(next + period, System.nanoTime() - period);
            }
        }
        return Duration.ofNanos(System.nanoTime() - started);
    }

    /** Inserts {@code rows} rows in one transaction, one statement, and returns how long it took. */
    Duration bigTransaction(int rows) throws SQLException {
        long started = System.nanoTime();
        try (Connection connection = connect(); PreparedStatement insert = connection.prepareStatement(BIG_TRANSACTION)) {
            insert.setInt(1, rows);
            insert.executeUpdate();
        }
        return Duration.ofNanos(System.nanoTime() - started);
    }

    private void insert(int rows, int rowsPerTransaction) throws SQLException {
        try (Connection connection = connect(); PreparedStatement insert = connection.prepareStatement(INSERT)) {
            connection.setAutoCommit(false);
            for (int first = 0; first < rows; first += rowsPerTransaction) {
                // One stamp for the whole transaction, taken right before it is sent and committed.
                long sentNanos = System.nanoTime();
                for (int row = first; row < Math.min(first + rowsPerTransaction, rows); row++) {
                    bind(insert, row, sentNanos);
                    insert.addBatch();
                }
                insert.executeBatch();
                connection.commit();
            }
        }
    }

    private static void bind(PreparedStatement insert, int row, long sentNanos) throws SQLException {
        insert.setLong(1, row % PRODUCTS + 1);
        insert.setBigDecimal(2, BigDecimal.valueOf(100_000 + row % 900_000, 2));
        insert.setLong(3, sentNanos);
    }

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(jdbcUrl, user, password);
    }

    private static void await(Future<?> writer) throws InterruptedException, SQLException {
        try {
            writer.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof SQLException failure) {
                throw failure;
            }
            throw new IllegalStateException("A writer failed", e.getCause());
        }
    }
}
