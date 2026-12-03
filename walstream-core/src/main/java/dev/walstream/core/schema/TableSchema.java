package dev.walstream.core.schema;

import java.util.List;
import java.util.Objects;

/**
 * The columns of a table at one point of the stream.
 *
 * @param table the table
 * @param version starts at 1 and goes up each time the columns change while streaming
 * @param columns in the order rows list them
 */
public record TableSchema(TableId table, int version, List<ColumnSchema> columns) {

    public TableSchema {
        Objects.requireNonNull(table, "table");
        if (version < 1) {
            throw new IllegalArgumentException("Schema versions start at 1, got " + version);
        }
        columns = List.copyOf(columns);
    }
}
