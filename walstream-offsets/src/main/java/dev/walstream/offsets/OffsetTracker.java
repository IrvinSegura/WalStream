package dev.walstream.offsets;

import dev.walstream.core.Lsn;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks how far each sink has delivered, and from that the position that is safe to confirm to
 * PostgreSQL: the lowest of them.
 *
 * <p>Every sink is registered up front and starts at {@link Lsn#ZERO}, so nothing is safe until
 * every sink has delivered something. A sink that has not reported yet holds the position back;
 * it is never left out of the minimum.
 *
 * <p>A sink's position is the end of the last transaction it delivered, and it covers everything
 * before it: each sink must report in commit order. A sink split across partitions, which finish
 * out of order, reports the watermark the dispatcher keeps for it: the end of the last transaction
 * that, with every one before it, is fully delivered.
 *
 * <p>Thread-safe: each sink reports from its own thread while the stream reads the minimum.
 */
public final class OffsetTracker {

    private final Map<String, AtomicLong> deliveredBySink;

    /**
     * @param sinks the names of every sink that must deliver a transaction before its position is
     *     safe
     * @throws IllegalArgumentException if there are no sinks or a name is repeated
     */
    public OffsetTracker(Collection<String> sinks) {
        Objects.requireNonNull(sinks, "sinks");
        if (sinks.isEmpty()) {
            throw new IllegalArgumentException("At least one sink is needed");
        }
        Map<String, AtomicLong> positions = new LinkedHashMap<>();
        for (String sink : sinks) {
            if (positions.put(Objects.requireNonNull(sink, "sink"), new AtomicLong()) != null) {
                throw new IllegalArgumentException("Sink " + sink + " is registered twice");
            }
        }
        this.deliveredBySink = Map.copyOf(positions);
    }

    /**
     * Records that {@code sink} delivered every transaction up to {@code endLsn}. Positions only
     * move forward; an older one is ignored.
     *
     * @throws IllegalArgumentException if {@code sink} was not registered
     */
    public void markDelivered(String sink, Lsn endLsn) {
        long value = Objects.requireNonNull(endLsn, "endLsn").value();
        position(sink).accumulateAndGet(value, (current, next) -> Long.compareUnsigned(next, current) > 0 ? next : current);
    }

    /** How far {@code sink} has delivered; {@link Lsn#ZERO} until it delivers something. */
    public Lsn delivered(String sink) {
        return new Lsn(position(sink).get());
    }

    /**
     * The position every sink has delivered, which may be confirmed to PostgreSQL; {@link Lsn#ZERO}
     * while some sink has delivered nothing.
     */
    public Lsn deliveredLsn() {
        // Each position only grows, so a minimum read while sinks report is a position that every
        // sink did reach: possibly behind, never ahead.
        long safe = -1L; // the largest unsigned value
        for (AtomicLong position : deliveredBySink.values()) {
            long value = position.get();
            if (Long.compareUnsigned(value, safe) < 0) {
                safe = value;
            }
        }
        return new Lsn(safe);
    }

    private AtomicLong position(String sink) {
        AtomicLong position = deliveredBySink.get(Objects.requireNonNull(sink, "sink"));
        if (position == null) {
            throw new IllegalArgumentException("Unknown sink " + sink);
        }
        return position;
    }
}
