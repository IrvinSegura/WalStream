package dev.walstream.benchmarks.load;

import dev.walstream.postgres.SourceConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Samples a slot's lag in the background and keeps the largest. */
final class LagSampler implements AutoCloseable {

    private static final Duration SAMPLE_INTERVAL = Duration.ofMillis(100);
    // The WAL between where the server writes now and what the slot confirmed.
    private static final String SLOT_LAG = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint"
            + " FROM pg_replication_slots WHERE slot_name = ?";

    private final AtomicLong max = new AtomicLong();
    private final AtomicReference<SQLException> failure = new AtomicReference<>();
    private final Thread thread;
    private volatile boolean running = true;

    private LagSampler(SourceConfig source) {
        // One connection for every sample, so sampling costs PostgreSQL as little as it can.
        thread = Thread.ofPlatform().daemon().name("walstream-lag-sampler").start(() -> {
            try (Connection connection = DriverManager.getConnection(source.jdbcUrl(), source.user(),
                    source.password()); PreparedStatement query = connection.prepareStatement(SLOT_LAG)) {
                query.setString(1, source.slot());
                while (running) {
                    try (ResultSet result = query.executeQuery()) {
                        max.accumulateAndGet(result.next() ? result.getLong(1) : 0, Math::max);
                    }
                    Thread.sleep(SAMPLE_INTERVAL);
                }
            } catch (InterruptedException e) {
                // Closed.
            } catch (SQLException e) {
                failure.set(e);
            }
        });
    }

    /** Starts sampling the lag of {@code source}'s slot, every 100 ms. */
    static LagSampler start(SourceConfig source) {
        return new LagSampler(source);
    }

    /** The most WAL the slot was behind, in bytes, so far. */
    long maxBytes() {
        if (failure.get() != null) {
            throw new IllegalStateException("Could not sample the slot's lag", failure.get());
        }
        return max.get();
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
