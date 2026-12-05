package dev.walstream.pipeline;

import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.ArrayValue;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Parses the text output of a PostgreSQL array ({@code array_out}), such as {@code {1,2,NULL}},
 * {@code {{1,2},{3,4}}} or {@code {"a b","say \"hi\""}}.
 *
 * <p>An element is quoted when it is empty, is {@code NULL} as text, or holds a brace, a quote,
 * a backslash, a comma or white space; inside quotes, a backslash escapes the next character. An
 * unquoted {@code NULL} is SQL {@code NULL}. Arrays whose lower bound is not 1 start with their
 * bounds ({@code [0:1]={a,b}}), which are skipped. Only the comma delimiter is supported, which
 * every built-in type uses except {@code box}.
 */
final class ArrayLiteral {

    // PostgreSQL's limit (MAXDIM); also bounds the recursion.
    private static final int MAX_DIMENSIONS = 6;
    private static final Pattern BOUNDS = Pattern.compile("(\\[-?\\d+:-?\\d+])+=");

    private final String text;
    private final Function<String, ColumnValue> elementConverter;
    private int position;

    private ArrayLiteral(String text, Function<String, ColumnValue> elementConverter) {
        this.text = text;
        this.elementConverter = elementConverter;
    }

    /**
     * @param elementConverter types the text of each non-null element
     * @throws IllegalArgumentException if {@code text} is not an array literal
     */
    static ArrayValue parse(String text, Function<String, ColumnValue> elementConverter) {
        ArrayLiteral literal = new ArrayLiteral(text, elementConverter);
        literal.skipBounds();
        ArrayValue array = literal.array(1);
        if (literal.position != text.length()) {
            throw literal.error("text after the closing brace");
        }
        return array;
    }

    private void skipBounds() {
        if (text.startsWith("[")) {
            var bounds = BOUNDS.matcher(text);
            if (!bounds.lookingAt()) {
                throw error("malformed dimension bounds");
            }
            position = bounds.end();
        }
    }

    private ArrayValue array(int dimension) {
        if (dimension > MAX_DIMENSIONS) {
            throw error("more than " + MAX_DIMENSIONS + " dimensions");
        }
        expect('{');
        List<ColumnValue> elements = new ArrayList<>();
        if (peek() == '}') {
            position++;
            return new ArrayValue(elements);
        }
        while (true) {
            elements.add(element(dimension));
            char next = next();
            if (next == '}') {
                return new ArrayValue(elements);
            }
            if (next != ',') {
                throw error("expected ',' or '}'");
            }
        }
    }

    private ColumnValue element(int dimension) {
        return switch (peek()) {
            case '{' -> array(dimension + 1);
            case '"' -> elementConverter.apply(quoted());
            default -> unquoted();
        };
    }

    private String quoted() {
        expect('"');
        StringBuilder value = new StringBuilder();
        while (true) {
            char c = next();
            if (c == '"') {
                return value.toString();
            }
            value.append(c == '\\' ? next() : c);
        }
    }

    private ColumnValue unquoted() {
        int start = position;
        while (position < text.length() && text.charAt(position) != ',' && text.charAt(position) != '}') {
            position++;
        }
        String value = text.substring(start, position);
        if (value.isEmpty()) {
            throw error("empty element");
        }
        return value.equalsIgnoreCase("NULL") ? ColumnValue.NULL : elementConverter.apply(value);
    }

    private void expect(char expected) {
        if (next() != expected) {
            throw error("expected '" + expected + "'");
        }
    }

    private char peek() {
        if (position >= text.length()) {
            throw error("unexpected end");
        }
        return text.charAt(position);
    }

    private char next() {
        char c = peek();
        position++;
        return c;
    }

    // The text is row data, so the message gives where parsing failed but not the text itself.
    private IllegalArgumentException error(String problem) {
        return new IllegalArgumentException("Malformed array literal: " + problem + " at offset " + position
                + " of " + text.length());
    }
}
