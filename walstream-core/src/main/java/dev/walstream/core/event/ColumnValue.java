package dev.walstream.core.event;

import java.util.List;
import java.util.Objects;

/**
 * A column's value, typed the way it is written as JSON.
 *
 * <p>The type comes from the column's PostgreSQL type: {@code int4} becomes an
 * {@link IntegerValue}, {@code jsonb} a {@link JsonValue}, and anything without a closer match
 * (such as {@code numeric}, which must not lose precision) a {@link TextValue}.
 */
public sealed interface ColumnValue {

    /** SQL {@code NULL}. */
    ColumnValue NULL = new NullValue();

    /** Use {@link ColumnValue#NULL}. */
    record NullValue() implements ColumnValue {}

    /** A {@code bool}. */
    record BooleanValue(boolean value) implements ColumnValue {}

    /** An integer type: {@code int2}, {@code int4}, {@code int8} or {@code oid}. */
    record IntegerValue(long value) implements ColumnValue {}

    /**
     * A finite {@code float4} or {@code float8}. {@code NaN} and the infinities, which JSON
     * numbers cannot hold, are {@link TextValue}s.
     */
    record FloatValue(double value) implements ColumnValue {

        public FloatValue {
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("A float value must be finite, got " + value);
            }
        }
    }

    /** Text, or any type written as a JSON string: {@code numeric}, {@code uuid}, dates, enums... */
    record TextValue(String value) implements ColumnValue {

        public TextValue {
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * A {@code json} or {@code jsonb} document, embedded as JSON rather than as a string.
     *
     * @param json the document's text, as PostgreSQL sent it
     */
    record JsonValue(String json) implements ColumnValue {

        public JsonValue {
            Objects.requireNonNull(json, "json");
        }
    }

    /**
     * An array; a multidimensional array holds one {@code ArrayValue} per sub-array.
     *
     * @param elements the elements, in order; SQL {@code NULL} elements are {@link #NULL}
     */
    record ArrayValue(List<ColumnValue> elements) implements ColumnValue {

        public ArrayValue {
            elements = List.copyOf(elements);
        }
    }
}
