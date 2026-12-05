package dev.walstream.pipeline;

import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Row;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.pgoutput.TupleData;
import dev.walstream.pgoutput.TupleValue;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;

/** Names and types the columns of a {@code pgoutput} tuple after its table's schema. */
final class RowConverter {

    private final TypeConverter types;

    RowConverter(TypeConverter types) {
        this.types = types;
    }

    /**
     * @param keysOnly for an old tuple of kind {@code KEY}: the server sends every non-key column
     *     as {@code NULL}, which is not its old value, so those columns are left out
     * @throws IllegalStateException if the tuple does not have one value per column
     * @throws IllegalArgumentException if a value does not match its type's output format
     */
    Row convert(TableSchema schema, TupleData tuple, boolean keysOnly) {
        List<ColumnSchema> columns = schema.columns();
        if (tuple.size() != columns.size()) {
            throw new IllegalStateException("Row of " + schema.table() + " has " + tuple.size()
                    + " columns but its Relation has " + columns.size());
        }
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        List<String> unchangedToast = new ArrayList<>(0);
        for (int i = 0; i < columns.size(); i++) {
            ColumnSchema column = columns.get(i);
            if (keysOnly && !column.key()) {
                continue;
            }
            switch (tuple.get(i)) {
                case TupleValue.Null ignored -> values.put(column.name(), ColumnValue.NULL);
                case TupleValue.UnchangedToast ignored -> unchangedToast.add(column.name());
                case TupleValue.Text text -> values.put(column.name(), convert(schema, column, text.value()));
                // Only sent with the `binary` option, which WalStream never asks for.
                case TupleValue.Binary ignored -> throw new IllegalStateException("Column " + schema.table() + "."
                        + column.name() + " arrived in binary format, which WalStream does not request");
            }
        }
        return new Row(values, unchangedToast);
    }

    /**
     * Converts a row read as text, such as one of the initial snapshot: every column has a value.
     *
     * @param values one per column, {@code null} for SQL {@code NULL}
     * @throws IllegalStateException if there is not one value per column
     * @throws IllegalArgumentException if a value does not match its type's output format
     */
    Row convertText(TableSchema schema, List<String> values) {
        List<ColumnSchema> columns = schema.columns();
        if (values.size() != columns.size()) {
            throw new IllegalStateException("Row of " + schema.table() + " has " + values.size()
                    + " columns but its schema has " + columns.size());
        }
        SequencedMap<String, ColumnValue> converted = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            ColumnSchema column = columns.get(i);
            String text = values.get(i);
            converted.put(column.name(), text == null ? ColumnValue.NULL : convert(schema, column, text));
        }
        return Row.of(converted);
    }

    /**
     * {@code after} with each unchanged TOAST column that {@code before} has a value for filled in
     * from there; the others stay listed as unchanged. The same row if there is nothing to fill.
     */
    static Row withUnchangedFrom(TableSchema schema, Row after, Row before) {
        if (after.unchangedToast().stream().noneMatch(before.values()::containsKey)) {
            return after;
        }
        SequencedMap<String, ColumnValue> filled = new LinkedHashMap<>();
        List<String> stillUnchanged = new ArrayList<>(0);
        for (ColumnSchema column : schema.columns()) {
            ColumnValue value = after.values().get(column.name());
            if (value == null) {
                value = before.values().get(column.name());
            }
            if (value != null) {
                filled.put(column.name(), value);
            } else if (after.unchangedToast().contains(column.name())) {
                stillUnchanged.add(column.name());
            }
        }
        return new Row(filled, stillUnchanged);
    }

    /**
     * The key columns that have a value in {@code primary}, or else in {@code fallback}; a key
     * column whose large value was not sent in either is left out.
     */
    static SequencedMap<String, ColumnValue> key(TableSchema schema, Row primary, Optional<Row> fallback) {
        SequencedMap<String, ColumnValue> key = new LinkedHashMap<>();
        for (ColumnSchema column : schema.columns()) {
            if (!column.key()) {
                continue;
            }
            ColumnValue value = primary.values().get(column.name());
            if (value == null) {
                value = fallback.map(row -> row.values().get(column.name())).orElse(null);
            }
            if (value != null) {
                key.put(column.name(), value);
            }
        }
        return key;
    }

    /** Whether {@code key}, made by {@link #key}, holds every key column of {@code schema}. */
    static boolean keyComplete(TableSchema schema, SequencedMap<String, ColumnValue> key) {
        return schema.columns().stream().filter(ColumnSchema::key).count() == key.size();
    }

    // Every column is a key column: REPLICA IDENTITY FULL, or a primary key over every column.
    static boolean keyIsWholeRow(TableSchema schema) {
        return !schema.columns().isEmpty() && schema.columns().stream().allMatch(ColumnSchema::key);
    }

    private ColumnValue convert(TableSchema schema, ColumnSchema column, String text) {
        try {
            return types.convert(column.typeOid(), text);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Column " + schema.table() + "." + column.name() + " (type OID "
                    + column.typeOid() + "): " + e.getMessage(), e);
        }
    }
}
