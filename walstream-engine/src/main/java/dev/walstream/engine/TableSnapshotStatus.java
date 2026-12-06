package dev.walstream.engine;

import dev.walstream.core.schema.TableId;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * How an on-demand snapshot of one table is going (see {@link CaptureEngine#snapshotTable}).
 *
 * @param table the table being read
 * @param state where it is
 * @param chunks how many chunks were read and handed to the sinks
 * @param rowsRead how many rows the chunks read
 * @param rowsDropped how many of them were not delivered because the stream changed them while
 *     their chunk was read (their newest state came through the stream)
 * @param startedAt when it was requested
 * @param endedAt when it finished, failed or was stopped; empty while it runs
 * @param failure why it failed, without row data; empty unless {@link State#FAILED}
 */
public record TableSnapshotStatus(TableId table, State state, int chunks, long rowsRead, long rowsDropped,
        Instant startedAt, Optional<Instant> endedAt, Optional<String> failure) {

    /** Where an on-demand table snapshot is. */
    public enum State {
        /** Reading chunks. */
        RUNNING,
        /** Every chunk was read and handed to the sinks. */
        FINISHED,
        /** A chunk could not be read; the stream goes on. */
        FAILED,
        /** The engine stopped first. */
        STOPPED
    }

    public TableSnapshotStatus {
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(startedAt, "startedAt");
        Objects.requireNonNull(endedAt, "endedAt");
        Objects.requireNonNull(failure, "failure");
    }
}
