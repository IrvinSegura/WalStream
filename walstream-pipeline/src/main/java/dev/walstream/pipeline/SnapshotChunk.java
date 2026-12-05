package dev.walstream.pipeline;

import dev.walstream.core.event.Row;
import dev.walstream.core.schema.TableSchema;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The rows of one chunk of an on-demand table snapshot, typed, with the snapshot they were read in.
 *
 * @param schema the table's columns, as described in that snapshot
 * @param rows the rows, in primary-key order
 * @param visibility which transactions the snapshot saw
 */
public record SnapshotChunk(TableSchema schema, List<Row> rows, SnapshotVisibility visibility) {

    public SnapshotChunk {
        Objects.requireNonNull(schema, "schema");
        rows = List.copyOf(rows);
        Objects.requireNonNull(visibility, "visibility");
    }

    /**
     * Types rows read as text, the way {@link SnapshotAssembler} does for the initial snapshot.
     *
     * @param rows one value per column of {@code schema}, {@code null} for SQL {@code NULL}
     * @throws IllegalArgumentException if a value does not match its type's output format
     */
    public static SnapshotChunk fromText(TableSchema schema, List<List<String>> rows, SnapshotVisibility visibility,
            TypeConverter types) {
        RowConverter converter = new RowConverter(Objects.requireNonNull(types, "types"));
        List<Row> typed = new ArrayList<>(rows.size());
        for (List<String> values : rows) {
            typed.add(converter.convertText(schema, values));
        }
        return new SnapshotChunk(schema, typed, visibility);
    }
}
