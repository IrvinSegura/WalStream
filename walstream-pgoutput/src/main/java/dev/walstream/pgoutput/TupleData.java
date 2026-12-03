package dev.walstream.pgoutput;

import java.util.List;

/**
 * A row: one value per column, in the order of the table's {@code Relation} message.
 *
 * @param values the columns; never contains {@code null} (SQL NULL is {@link TupleValue#NULL})
 */
public record TupleData(List<TupleValue> values) {

    public TupleData {
        values = List.copyOf(values);
    }

    public static TupleData of(TupleValue... values) {
        return new TupleData(List.of(values));
    }

    public int size() {
        return values.size();
    }

    public TupleValue get(int column) {
        return values.get(column);
    }
}
