package dev.walstream.pipeline;

import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.BooleanValue;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import java.io.ByteArrayOutputStream;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Turns a column's text, as {@code pgoutput} sends it, into a typed value by the column's type
 * OID.
 *
 * <table>
 *   <caption>Mapping</caption>
 *   <tr><th>PostgreSQL</th><th>Value</th></tr>
 *   <tr><td>{@code bool}</td><td>boolean</td></tr>
 *   <tr><td>{@code int2}, {@code int4}, {@code int8}, {@code oid}</td><td>integer</td></tr>
 *   <tr><td>{@code float4}, {@code float8}</td><td>float; {@code NaN} and {@code Infinity} as text</td></tr>
 *   <tr><td>{@code numeric}</td><td>text, so no precision is lost</td></tr>
 *   <tr><td>{@code date}</td><td>text, {@code 2026-11-24}</td></tr>
 *   <tr><td>{@code timestamp}</td><td>text, {@code 2026-11-24T13:06:27.341039}</td></tr>
 *   <tr><td>{@code timestamptz}</td><td>text in UTC, {@code 2026-11-24T19:06:27.341039Z}</td></tr>
 *   <tr><td>{@code json}, {@code jsonb}</td><td>embedded JSON</td></tr>
 *   <tr><td>{@code bytea}</td><td>text, base64</td></tr>
 *   <tr><td>arrays of the types above and of text types</td><td>array</td></tr>
 *   <tr><td>anything else ({@code text}, {@code uuid}, enums, ...)</td><td>text, as sent</td></tr>
 * </table>
 *
 * <p>The infinite dates and timestamps stay {@code infinity} and {@code -infinity}. Text that does
 * not match its type's output format is an error rather than a silent fallback to text, which
 * would change a column's JSON type without warning; the message never includes the value.
 *
 * <p>With {@link #int8AsString()}, {@code int8} values (and the elements of {@code int8} arrays)
 * are strings of their digits instead: JavaScript reads every JSON number as a double, which holds
 * integers exactly only up to 2<sup>53</sup>, and silently rounds an id beyond that.
 *
 * <p>Immutable and thread-safe.
 */
public final class TypeConverter {

    private final boolean int8AsString;

    /** With {@code int8} values as numbers. */
    public TypeConverter() {
        this(false);
    }

    /** @param int8AsString whether {@code int8} values become strings rather than numbers */
    public TypeConverter(boolean int8AsString) {
        this.int8AsString = int8AsString;
    }

    /** Whether {@code int8} values become strings rather than numbers. */
    public boolean int8AsString() {
        return int8AsString;
    }

    private static final Set<String> NON_FINITE_FLOATS = Set.of("NaN", "Infinity", "-Infinity");
    private static final Set<String> INFINITE_DATES = Set.of("infinity", "-infinity");
    private static final String BYTEA_HEX_PREFIX = "\\x";
    private static final int OCTAL_DIGITS = 3;

    private static final Map<Long, Function<String, ColumnValue>> SCALARS = Map.ofEntries(
            Map.entry(PgTypeOids.BOOL, TypeConverter::bool),
            Map.entry(PgTypeOids.INT2, TypeConverter::integer),
            Map.entry(PgTypeOids.INT4, TypeConverter::integer),
            Map.entry(PgTypeOids.INT8, TypeConverter::integer),
            Map.entry(PgTypeOids.OID, TypeConverter::integer),
            Map.entry(PgTypeOids.FLOAT4, TypeConverter::floatingPoint),
            Map.entry(PgTypeOids.FLOAT8, TypeConverter::floatingPoint),
            Map.entry(PgTypeOids.JSON, JsonValue::new),
            Map.entry(PgTypeOids.JSONB, JsonValue::new),
            Map.entry(PgTypeOids.BYTEA, TypeConverter::bytea),
            Map.entry(PgTypeOids.DATE, text -> temporal(text, PgDateTime::date)),
            Map.entry(PgTypeOids.TIMESTAMP, text -> temporal(text, PgDateTime::timestamp)),
            Map.entry(PgTypeOids.TIMESTAMPTZ, text -> temporal(text, PgDateTime::timestampWithTimeZone)));

    /**
     * @param typeOid the column's type, from its {@code Relation} message
     * @param text the value in the type's text output format; SQL {@code NULL} never gets here
     * @throws IllegalArgumentException if {@code text} does not match the type's output format
     */
    public ColumnValue convert(long typeOid, String text) {
        Objects.requireNonNull(text, "text");
        Long elementOid = PgTypeOids.arrayElement(typeOid);
        if (elementOid != null) {
            return ArrayLiteral.parse(text, scalar(elementOid));
        }
        return scalar(typeOid).apply(text);
    }

    private Function<String, ColumnValue> scalar(long typeOid) {
        if (int8AsString && typeOid == PgTypeOids.INT8) {
            return TypeConverter::integerAsText;
        }
        return SCALARS.getOrDefault(typeOid, TextValue::new);
    }

    // Checked like any integer, so a malformed value still fails rather than passing as text.
    private static ColumnValue integerAsText(String text) {
        integer(text);
        return new TextValue(text);
    }

    private static ColumnValue bool(String text) {
        return switch (text) {
            case "t" -> new BooleanValue(true);
            case "f" -> new BooleanValue(false);
            default -> throw invalid("bool", text);
        };
    }

    private static ColumnValue integer(String text) {
        try {
            return new IntegerValue(Long.parseLong(text));
        } catch (NumberFormatException e) {
            throw invalid("integer", text);
        }
    }

    // JSON numbers cannot be NaN or infinite, so those stay text.
    private static ColumnValue floatingPoint(String text) {
        if (NON_FINITE_FLOATS.contains(text)) {
            return new TextValue(text);
        }
        try {
            double value = Double.parseDouble(text);
            if (Double.isFinite(value)) {
                return new FloatValue(value);
            }
        } catch (NumberFormatException e) {
            // Reported below, without the value.
        }
        throw invalid("float", text);
    }

    private static ColumnValue temporal(String text, Function<String, String> isoFormat) {
        return new TextValue(INFINITE_DATES.contains(text) ? text : isoFormat.apply(text));
    }

    // bytea_output is "hex" by default ("\x0aff"); "escape" writes printable bytes as themselves,
    // a backslash as "\\" and any other byte as a three-digit octal escape ("\012").
    private static ColumnValue bytea(String text) {
        byte[] bytes = text.startsWith(BYTEA_HEX_PREFIX) ? hexBytea(text) : escapedBytea(text);
        return new TextValue(Base64.getEncoder().encodeToString(bytes));
    }

    private static byte[] hexBytea(String text) {
        try {
            return HexFormat.of().parseHex(text, BYTEA_HEX_PREFIX.length(), text.length());
        } catch (IllegalArgumentException e) {
            throw invalid("bytea", text);
        }
    }

    private static byte[] escapedBytea(String text) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(text.length());
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c != '\\') {
                if (c > 0x7F) {
                    throw invalid("bytea", text);
                }
                bytes.write(c);
                i++;
            } else if (text.startsWith("\\\\", i)) {
                bytes.write('\\');
                i += 2;
            } else {
                bytes.write(octalByte(text, i + 1));
                i += 1 + OCTAL_DIGITS;
            }
        }
        return bytes.toByteArray();
    }

    private static int octalByte(String text, int start) {
        if (start + OCTAL_DIGITS > text.length()) {
            throw invalid("bytea", text);
        }
        int value = 0;
        for (int i = start; i < start + OCTAL_DIGITS; i++) {
            int digit = Character.digit(text.charAt(i), 8);
            if (digit < 0) {
                throw invalid("bytea", text);
            }
            value = value * 8 + digit;
        }
        if (value > 0xFF) {
            throw invalid("bytea", text);
        }
        return value;
    }

    // The text is row data, so the message names the type and the length but not the value.
    private static IllegalArgumentException invalid(String type, String text) {
        return new IllegalArgumentException("Unexpected " + type + " format (" + text.length() + " characters)");
    }
}
