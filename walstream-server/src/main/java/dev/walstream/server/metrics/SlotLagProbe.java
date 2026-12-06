package dev.walstream.server.metrics;

import dev.walstream.postgres.SlotInfo;
import dev.walstream.postgres.SlotMonitor;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Reads the slot's lag from PostgreSQL every few seconds, on a virtual thread of its own, so a
 * scrape or a status call never waits on the database. Until the first read, while reads fail,
 * and once the last read is older than {@value #STALE_AFTER_INTERVALS} intervals (a read stuck on
 * the network), the lag is unknown.
 *
 * <p>Thread-safe.
 */
public final class SlotLagProbe implements AutoCloseable {

    /** How often the slot is read. */
    public static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(5);
    static final int STALE_AFTER_INTERVALS = 3;

    /** Reads the slot; {@link SlotMonitor} outside tests. */
    @FunctionalInterface
    public interface SlotReader extends AutoCloseable {
        Optional<SlotInfo> read() throws SQLException;

        @Override
        default void close() throws SQLException {}
    }

    private final SlotReader reader;
    private final Duration interval;
    private volatile Reading latest = new Reading(Optional.empty(), System.nanoTime());
    private Thread thread;

    // The slot as read, and when, from System.nanoTime().
    private record Reading(Optional<SlotInfo> slot, long readAtNanos) {}

    public SlotLagProbe(SlotReader reader, Duration interval) {
        this.reader = Objects.requireNonNull(reader, "reader");
        this.interval = Objects.requireNonNull(interval, "interval");
        if (interval.isNegative() || interval.isZero()) {
            throw new IllegalArgumentException("The probe interval must be positive, got " + interval);
        }
    }

    /** Starts reading, now and then every interval. */
    public synchronized SlotLagProbe start() {
        if (thread != null) {
            throw new IllegalStateException("Already started");
        }
        thread = Thread.ofVirtual().name("walstream-slot-probe").start(this::poll);
        return this;
    }

    /** WAL written since the slot's confirmed position, as of the last read; empty if unknown. */
    public OptionalLong lagBytes() {
        return current().map(slot -> OptionalLong.of(slot.lagBytes())).orElse(OptionalLong.empty());
    }

    /** WAL the slot keeps on the server, as of the last read; empty if unknown. */
    public OptionalLong retainedWalBytes() {
        return current().map(slot -> OptionalLong.of(slot.retainedWalBytes())).orElse(OptionalLong.empty());
    }

    private Optional<SlotInfo> current() {
        Reading reading = latest;
        long age = System.nanoTime() - reading.readAtNanos();
        return age > interval.toNanos() * STALE_AFTER_INTERVALS ? Optional.empty() : reading.slot();
    }

    private void poll() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Optional<SlotInfo> slot;
                try {
                    slot = reader.read();
                } catch (SQLException | RuntimeException e) {
                    // Unknown rather than stale: a lag that stopped changing would look healthy.
                    slot = Optional.empty();
                }
                latest = new Reading(slot, System.nanoTime());
                Thread.sleep(interval);
            }
        } catch (InterruptedException e) {
            // Stopped by close().
        }
    }

    /** Stops reading and closes the reader's connection. */
    @Override
    public synchronized void close() throws SQLException {
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(interval.plusSeconds(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        reader.close();
    }
}
