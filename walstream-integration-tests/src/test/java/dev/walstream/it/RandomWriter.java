package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.connect;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Commits small random transactions of inserts, updates and deletes on a table
 * {@code (id int PRIMARY KEY, val int)} until stopped, from one or more connections at once.
 */
final class RandomWriter implements AutoCloseable {

    private static final long STOP_WAIT_SECONDS = 30;
    private static final String DEADLOCK = "40P01";

    private final String table;
    private final int maxId;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger transactions = new AtomicInteger();
    private final ExecutorService executor;
    private final List<Future<?>> writers = new ArrayList<>();

    private RandomWriter(String table, int maxId, int connections) {
        this.table = table;
        this.maxId = maxId;
        this.executor = Executors.newFixedThreadPool(connections);
    }

    /** Starts writing rows with ids from 1 to {@code maxId}, on {@code connections} connections. */
    static RandomWriter start(String table, int maxId, int connections) {
        RandomWriter writer = new RandomWriter(table, maxId, connections);
        for (int i = 0; i < connections; i++) {
            writer.writers.add(writer.executor.submit(() -> {
                writer.run();
                return null;
            }));
        }
        return writer;
    }

    /** How many transactions committed so far. */
    int transactions() {
        return transactions.get();
    }

    /** Stops writing, waits for the last transactions to commit, and throws what a writer threw. */
    void stop() throws Exception {
        running.set(false);
        for (Future<?> writer : writers) {
            writer.get(STOP_WAIT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Override
    public void close() {
        running.set(false);
        executor.shutdownNow();
    }

    private void run() throws SQLException {
        Random random = new Random();
        try (Connection connection = connect()) {
            connection.setAutoCommit(false);
            try (PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO " + table + " VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET val = excluded.val");
                    PreparedStatement update = connection.prepareStatement("UPDATE " + table + " SET val = ? WHERE id = ?");
                    PreparedStatement delete = connection.prepareStatement("DELETE FROM " + table + " WHERE id = ?")) {
                while (running.get()) {
                    try {
                        for (int i = 0, changes = 1 + random.nextInt(5); i < changes; i++) {
                            change(random, insert, update, delete);
                        }
                        connection.commit();
                        transactions.incrementAndGet();
                    } catch (SQLException e) {
                        // Writers changing the same rows in another order deadlock now and then.
                        if (!DEADLOCK.equals(e.getSQLState())) {
                            throw e;
                        }
                        connection.rollback();
                    }
                }
            }
        }
    }

    private void change(Random random, PreparedStatement insert, PreparedStatement update, PreparedStatement delete)
            throws SQLException {
        int id = 1 + random.nextInt(maxId);
        switch (random.nextInt(3)) {
            case 0 -> {
                insert.setInt(1, id);
                insert.setInt(2, random.nextInt(1_000_000));
                insert.executeUpdate();
            }
            case 1 -> {
                update.setInt(1, random.nextInt(1_000_000));
                update.setInt(2, id);
                update.executeUpdate();
            }
            default -> {
                delete.setInt(1, id);
                delete.executeUpdate();
            }
        }
    }
}
