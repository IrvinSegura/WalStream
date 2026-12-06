package dev.walstream.engine;

import dev.walstream.core.schema.TableId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * How far the table snapshots got: the tables still to read, the one being read first, and the
 * key of the last row every sink has of that one. A restart reads on after that key.
 *
 * @param tables the tables not finished yet, in the order they are read; never empty
 * @param after the key of the last row of {@code tables.getFirst()} that every sink delivered, as
 *     text in key order ({@code null} for SQL {@code NULL}); empty when none was
 * @param chunkSize the rows of each chunk
 */
public record SnapshotProgress(List<TableId> tables, Optional<List<String>> after, int chunkSize) {

    public SnapshotProgress {
        tables = List.copyOf(tables);
        if (tables.isEmpty()) {
            throw new IllegalArgumentException("Progress names at least one table");
        }
        Objects.requireNonNull(after, "after");
        // Key values may be null: kept as given, not copied with List.copyOf.
        after = after.map(key -> Collections.unmodifiableList(new ArrayList<>(key)));
        if (chunkSize < 1) {
            throw new IllegalArgumentException("A chunk holds at least 1 row, got " + chunkSize);
        }
    }

    /** At the start of {@code tables}. */
    public static SnapshotProgress start(List<TableId> tables, int chunkSize) {
        return new SnapshotProgress(tables, Optional.empty(), chunkSize);
    }

    /** The table being read. */
    public TableId current() {
        return tables.getFirst();
    }

    /** The same, with every row up to {@code key} of the current table delivered. */
    SnapshotProgress after(List<String> key) {
        return new SnapshotProgress(tables, Optional.of(key), chunkSize);
    }

    /** The tables after the current one, from their start; empty when it was the last. */
    Optional<SnapshotProgress> next() {
        return tables.size() == 1
                ? Optional.empty()
                : Optional.of(start(tables.subList(1, tables.size()), chunkSize));
    }
}
