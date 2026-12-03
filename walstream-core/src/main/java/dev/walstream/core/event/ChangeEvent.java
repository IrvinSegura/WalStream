package dev.walstream.core.event;

import dev.walstream.core.schema.ColumnSchema;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedMap;

/**
 * One change to one table: the envelope every sink receives.
 *
 * <p>Which rows are present depends on the operation:
 *
 * <ul>
 *   <li>{@code INSERT} and {@code READ}: {@code after}, never {@code before}.
 *   <li>{@code UPDATE}: {@code after}, and {@code before} only when PostgreSQL sent the old row:
 *       with the default replica identity, only when a key column changed, and then holding only
 *       the key columns; with {@code REPLICA IDENTITY FULL}, always and whole.
 *   <li>{@code DELETE}: {@code before}, holding the key columns or, with {@code FULL}, the whole
 *       row.
 *   <li>{@code TRUNCATE}: neither, and an empty key.
 *   <li>{@code SCHEMA}: neither, an empty key, and the table's new {@code columns}.
 * </ul>
 *
 * @param id deterministic and unique; a consumer drops a duplicate by its id
 * @param operation what happened
 * @param source where and when it happened
 * @param key the replica identity columns that have a known value: taken from {@code after}, or
 *     from {@code before} for a delete. Every column, with {@code REPLICA IDENTITY FULL}
 * @param before the row before the change, when there is one (see above)
 * @param after the row after the change, when there is one (see above)
 * @param schemaVersion the version of the table's columns that the rows follow; it goes up each
 *     time the columns change while streaming
 * @param keyComplete false when a replica identity column has no known value: its large value did
 *     not change, so PostgreSQL did not send it, and no old row brought it either. {@code key} then
 *     lacks that column, so it does not identify the row the way the row's other changes do
 * @param columns for a {@code SCHEMA} event, the table's columns from then on, in row order, at
 *     {@code schemaVersion}; empty for any other
 * @param keyIsWholeRow true when every column of the table is a replica identity column, as with
 *     {@code REPLICA IDENTITY FULL}: {@code key} then changes with any column, so it tells one
 *     version of a row from another rather than one row from another. Not part of the JSON format
 */
public record ChangeEvent(EventId id, Operation operation, SourceInfo source, SequencedMap<String, ColumnValue> key,
        Optional<Row> before, Optional<Row> after, int schemaVersion, boolean keyComplete,
        List<ColumnSchema> columns, boolean keyIsWholeRow) {

    /** An event whose key holds every replica identity column. */
    public ChangeEvent(EventId id, Operation operation, SourceInfo source, SequencedMap<String, ColumnValue> key,
            Optional<Row> before, Optional<Row> after, int schemaVersion) {
        this(id, operation, source, key, before, after, schemaVersion, true);
    }

    /** A change to rows, or a {@code TRUNCATE}: anything but a {@code SCHEMA} event. */
    public ChangeEvent(EventId id, Operation operation, SourceInfo source, SequencedMap<String, ColumnValue> key,
            Optional<Row> before, Optional<Row> after, int schemaVersion, boolean keyComplete) {
        this(id, operation, source, key, before, after, schemaVersion, keyComplete, List.of());
    }

    /** An event whose key is not the whole row. */
    public ChangeEvent(EventId id, Operation operation, SourceInfo source, SequencedMap<String, ColumnValue> key,
            Optional<Row> before, Optional<Row> after, int schemaVersion, boolean keyComplete,
            List<ColumnSchema> columns) {
        this(id, operation, source, key, before, after, schemaVersion, keyComplete, columns, false);
    }

    /** A {@code SCHEMA} event: the table's columns are {@code columns} from version {@code schemaVersion}. */
    public static ChangeEvent schemaChange(EventId id, SourceInfo source, int schemaVersion,
            List<ColumnSchema> columns) {
        return new ChangeEvent(id, Operation.SCHEMA, source, new LinkedHashMap<>(), Optional.empty(), Optional.empty(),
                schemaVersion, true, columns);
    }

    public ChangeEvent {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(source, "source");
        key = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(key));
        Objects.requireNonNull(before, "before");
        Objects.requireNonNull(after, "after");
        if (schemaVersion < 1) {
            throw new IllegalArgumentException("Schema versions start at 1, got " + schemaVersion);
        }
        columns = List.copyOf(columns);
        requireRows(operation, before, after, key);
        if ((operation == Operation.SCHEMA) == columns.isEmpty()) {
            throw new IllegalArgumentException(operation == Operation.SCHEMA
                    ? "A SCHEMA event needs the table's columns"
                    : "Only a SCHEMA event carries columns");
        }
    }

    /**
     * The columns of {@code after} whose large value did not change and was not sent; empty when
     * there is no {@code after}.
     */
    public List<String> unchangedToast() {
        return after.map(Row::unchangedToast).orElse(List.of());
    }

    private static void requireRows(Operation operation, Optional<Row> before, Optional<Row> after,
            SequencedMap<String, ColumnValue> key) {
        boolean valid = switch (operation) {
            case INSERT, READ -> before.isEmpty() && after.isPresent();
            case UPDATE -> after.isPresent();
            case DELETE -> before.isPresent() && after.isEmpty();
            case TRUNCATE, SCHEMA -> before.isEmpty() && after.isEmpty() && key.isEmpty();
        };
        if (!valid) {
            String expected = switch (operation) {
                case INSERT, READ -> "an after and no before";
                case UPDATE -> "an after";
                case DELETE -> "a before and no after";
                case TRUNCATE, SCHEMA -> "no before, no after and no key";
            };
            throw new IllegalArgumentException("A " + operation + " event needs " + expected);
        }
    }
}
