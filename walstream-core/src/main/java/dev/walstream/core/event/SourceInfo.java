package dev.walstream.core.event;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import java.time.Instant;
import java.util.Objects;

/**
 * Where a change comes from.
 *
 * @param database the source database
 * @param table the changed table
 * @param commitLsn where the transaction's commit record starts
 * @param xid the transaction id
 * @param commitTime when the transaction committed
 * @param snapshot true for rows read by the initial snapshot rather than streamed from the WAL
 */
public record SourceInfo(String database, TableId table, Lsn commitLsn, long xid, Instant commitTime,
        boolean snapshot) {

    public SourceInfo {
        Objects.requireNonNull(database, "database");
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(commitLsn, "commitLsn");
        Objects.requireNonNull(commitTime, "commitTime");
    }
}
