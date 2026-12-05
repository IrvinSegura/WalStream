package dev.walstream.pipeline;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Which committed transactions a PostgreSQL snapshot sees, from {@code pg_current_snapshot()}.
 *
 * <p>Transaction ids here are full 64-bit ids ({@code xid8}); the stream sends 32-bit ones, which
 * {@link #sees(long)} places in the snapshot's epoch.
 *
 * @param xmin every transaction before it had ended when the snapshot was taken
 * @param xmax no transaction from it on had ended
 * @param inProgress the transactions between the two that were still running, so not seen
 */
public record SnapshotVisibility(long xmin, long xmax, Set<Long> inProgress) {

    private static final long XID_MASK = 0xFFFF_FFFFL;

    public SnapshotVisibility {
        if (xmin < 0 || xmax < xmin) {
            throw new IllegalArgumentException("Invalid snapshot bounds " + xmin + ":" + xmax);
        }
        inProgress = Set.copyOf(Objects.requireNonNull(inProgress, "inProgress"));
        for (long xid : inProgress) {
            if (xid < xmin || xid >= xmax) {
                throw new IllegalArgumentException("Running transaction " + xid + " is outside " + xmin + ":" + xmax);
            }
        }
    }

    /**
     * Parses the text form of a {@code pg_snapshot}: {@code xmin:xmax:xip,xip,...}, with an empty
     * list when nothing was running.
     *
     * @throws IllegalArgumentException if {@code text} is not in that form
     */
    public static SnapshotVisibility parse(String text) {
        String[] parts = Objects.requireNonNull(text, "text").split(":", -1);
        if (parts.length != 3) {
            throw new IllegalArgumentException("Not a snapshot: '" + text + "'");
        }
        try {
            Set<Long> running = new HashSet<>();
            if (!parts[2].isEmpty()) {
                for (String xid : parts[2].split(",", -1)) {
                    running.add(Long.parseLong(xid));
                }
            }
            return new SnapshotVisibility(Long.parseLong(parts[0]), Long.parseLong(parts[1]), running);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a snapshot: '" + text + "'", e);
        }
    }

    /**
     * Whether the snapshot sees the changes of {@code xid}, a committed transaction as the stream
     * names it (32 bits, without the epoch). Ids within 2^31 of the snapshot's are placed in its
     * epoch, which every live transaction id is.
     */
    public boolean sees(long xid) {
        // The signed 32-bit distance from xmax, applied to the full xmax, gives the full id.
        int distance = (int) ((xid & XID_MASK) - (xmax & XID_MASK));
        long full = xmax + distance;
        if (full < xmin) {
            return true;
        }
        return full < xmax && !inProgress.contains(full);
    }
}
