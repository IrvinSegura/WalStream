package dev.walstream.core.event;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.SequencedMap;

/**
 * One version of a row: the {@code before} or {@code after} of a {@link ChangeEvent}.
 *
 * @param values the columns that carry a value, in table order; SQL {@code NULL} is
 *     {@link ColumnValue#NULL}
 * @param unchangedToast the columns whose large (TOASTed) value did not change and was therefore
 *     not sent; they are not {@code NULL}, they keep their previous value
 */
public record Row(SequencedMap<String, ColumnValue> values, List<String> unchangedToast) {

    public Row {
        values = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(values));
        unchangedToast = List.copyOf(unchangedToast);
        for (String column : unchangedToast) {
            if (values.containsKey(column)) {
                throw new IllegalArgumentException("Column " + column + " has a value and is listed as unchanged TOAST");
            }
        }
        values.forEach((column, value) -> {
            if (value == null) {
                throw new NullPointerException("Column " + column + " has no value; SQL NULL is ColumnValue.NULL");
            }
        });
    }

    /** A row where every column was sent. */
    public static Row of(SequencedMap<String, ColumnValue> values) {
        return new Row(values, List.of());
    }
}
