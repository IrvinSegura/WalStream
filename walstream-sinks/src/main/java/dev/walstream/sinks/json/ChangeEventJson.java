package dev.walstream.sinks.json;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.schema.ColumnSchema;
import java.io.StringWriter;
import java.io.Writer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.TokenStreamLocation;
import tools.jackson.core.StreamWriteConstraints;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.json.JsonFactoryBuilder;

/**
 * Writes a {@link ChangeEvent} as one JSON object, the format every sink delivers.
 *
 * <pre>{@code
 * {"id":"0/1A2B3C40:0","op":"u",
 *  "source":{"database":"pricemonitor","schema":"public","table":"prices","commitLsn":"0/1A2B3C40","xid":7731,
 *            "commitTime":"2026-11-17T18:22:10.123456Z","snapshot":false},
 *  "key":{"id":991},"before":null,"after":{"id":991,"amount":"1299.00"},
 *  "unchangedToast":[],"schemaVersion":2}
 * }</pre>
 *
 * <p>{@code before} and {@code after} are {@code null} when the event has no such row. The
 * columns of {@code after} that were not sent because their large value did not change are listed
 * in {@code unchangedToast}; such columns of {@code before}, which only a {@code FULL} old row can
 * have, in {@code beforeUnchangedToast}, written only when there are some. {@code json} and
 * {@code jsonb} values are embedded as JSON, rewritten on one line.
 *
 * <p>A {@code SCHEMA} event ({@code "op":"s"}) also has {@code columns}, the table's columns from
 * then on: {@code [{"name":"id","typeOid":23,"typeModifier":-1,"key":true}, ...]}.
 *
 * <p>Thread-safe.
 */
public final class ChangeEventJson {

    // No limits: an embedded document comes from a row that PostgreSQL already accepted and that
    // is already in memory, and Jackson's defaults (500 levels, 1 000-digit numbers, 50 000-char
    // names) are below what PostgreSQL accepts. A document over a limit would stop the stream for
    // good, since it comes back on every restart. Nothing here recurses per level: copy() is a
    // loop, and numbers are copied as text, never parsed.
    private static final JsonFactory JSON = builder().build();
    // The same, writing nothing between root values: writeLines ends each one with '\n' itself.
    private static final JsonFactory LINES = builder().rootValueSeparator("").build();

    private ChangeEventJson() {}

    private static JsonFactoryBuilder builder() {
        return JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder()
                        .maxNestingDepth(Integer.MAX_VALUE)
                        .maxNumberLength(Integer.MAX_VALUE)
                        .maxNameLength(Integer.MAX_VALUE)
                        .maxStringLength(Integer.MAX_VALUE)
                        .build())
                .streamWriteConstraints(StreamWriteConstraints.builder()
                        .maxNestingDepth(Integer.MAX_VALUE)
                        .build())
                // The caller owns the writer.
                .disable(StreamWriteFeature.AUTO_CLOSE_TARGET);
    }

    /**
     * Writes {@code event} to {@code out} as one JSON object, without a line break.
     *
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON
     */
    public static void write(ChangeEvent event, Writer out) {
        try (JsonGenerator generator = JSON.createGenerator(ObjectWriteContext.empty(), out)) {
            writeEvent(event, generator);
        }
    }

    /**
     * The JSON object of an event's key columns, as the event's {@code key} field writes it, such
     * as {@code {"id":991}}: what a sink that keys its records by row, as Kafka does, needs.
     *
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON
     */
    public static String keyJson(Map<String, ColumnValue> key) {
        StringWriter out = new StringWriter();
        try (JsonGenerator generator = JSON.createGenerator(ObjectWriteContext.empty(), out)) {
            writeColumns(key, generator);
        }
        return out.toString();
    }

    /**
     * Writes each of {@code events} to {@code out} as one JSON object followed by {@code \n} (JSON
     * Lines), through a single generator rather than one per event.
     *
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; what was written
     *     before it is left in {@code out}, so the caller discards the whole output
     */
    public static void writeLines(List<ChangeEvent> events, Writer out) {
        try (JsonGenerator generator = LINES.createGenerator(ObjectWriteContext.empty(), out)) {
            for (ChangeEvent event : events) {
                writeEvent(event, generator);
                // JSON Lines ends every line with \n, also on Windows.
                generator.writeRaw('\n');
            }
        }
    }

    private static void writeEvent(ChangeEvent event, JsonGenerator generator) {
        generator.writeStartObject();
        generator.writeStringProperty("id", event.id().toString());
        generator.writeStringProperty("op", event.operation().code());
        writeSource(event.source(), generator);
        generator.writeName("key");
        writeColumns(event.key(), generator);
        writeRow("before", event.before(), generator);
        writeRow("after", event.after(), generator);
        writeNames("unchangedToast", event.unchangedToast(), generator);
        List<String> beforeUnchangedToast = event.before().map(Row::unchangedToast).orElse(List.of());
        if (!beforeUnchangedToast.isEmpty()) {
            writeNames("beforeUnchangedToast", beforeUnchangedToast, generator);
        }
        generator.writeNumberProperty("schemaVersion", event.schemaVersion());
        if (!event.columns().isEmpty()) {
            writeSchema(event.columns(), generator);
        }
        generator.writeEndObject();
    }

    private static void writeSchema(List<ColumnSchema> columns, JsonGenerator generator) {
        generator.writeArrayPropertyStart("columns");
        for (ColumnSchema column : columns) {
            generator.writeStartObject();
            generator.writeStringProperty("name", column.name());
            generator.writeNumberProperty("typeOid", column.typeOid());
            generator.writeNumberProperty("typeModifier", column.typeModifier());
            generator.writeBooleanProperty("key", column.key());
            generator.writeEndObject();
        }
        generator.writeEndArray();
    }

    private static void writeSource(SourceInfo source, JsonGenerator generator) {
        generator.writeObjectPropertyStart("source");
        generator.writeStringProperty("database", source.database());
        generator.writeStringProperty("schema", source.table().schema());
        generator.writeStringProperty("table", source.table().name());
        generator.writeStringProperty("commitLsn", source.commitLsn().toString());
        generator.writeNumberProperty("xid", source.xid());
        generator.writeStringProperty("commitTime", source.commitTime().toString());
        generator.writeBooleanProperty("snapshot", source.snapshot());
        generator.writeEndObject();
    }

    private static void writeRow(String field, Optional<Row> row, JsonGenerator generator) {
        generator.writeName(field);
        if (row.isPresent()) {
            writeColumns(row.get().values(), generator);
        } else {
            generator.writeNull();
        }
    }

    private static void writeColumns(Map<String, ColumnValue> columns, JsonGenerator generator) {
        generator.writeStartObject();
        for (Map.Entry<String, ColumnValue> column : columns.entrySet()) {
            generator.writeName(column.getKey());
            try {
                writeValue(column.getValue(), generator);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Column " + column.getKey() + ": " + e.getMessage(), e);
            }
        }
        generator.writeEndObject();
    }

    private static void writeNames(String field, List<String> names, JsonGenerator generator) {
        generator.writeArrayPropertyStart(field);
        for (String name : names) {
            generator.writeString(name);
        }
        generator.writeEndArray();
    }

    private static void writeValue(ColumnValue value, JsonGenerator generator) {
        switch (value) {
            case ColumnValue.NullValue ignored -> generator.writeNull();
            case ColumnValue.BooleanValue bool -> generator.writeBoolean(bool.value());
            case ColumnValue.IntegerValue integer -> generator.writeNumber(integer.value());
            case ColumnValue.FloatValue floating -> generator.writeNumber(floating.value());
            case ColumnValue.TextValue text -> generator.writeString(text.value());
            case ColumnValue.JsonValue document -> writeDocument(document.json(), generator);
            case ColumnValue.ArrayValue array -> {
                generator.writeStartArray();
                for (ColumnValue element : array.elements()) {
                    writeValue(element, generator);
                }
                generator.writeEndArray();
            }
        }
    }

    // Copied token by token rather than as raw text: a json value keeps the line breaks it was
    // written with, which would split a JSON Lines record.
    private static void writeDocument(String document, JsonGenerator generator) {
        try (JsonParser parser = JSON.createParser(ObjectReadContext.empty(), document)) {
            JsonToken first = parser.nextToken();
            if (first == null) {
                throw new IllegalArgumentException("A json value is empty");
            }
            copy(first, parser, generator);
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("A json value has content after its document");
            }
        } catch (JacksonException e) {
            // Jackson's message quotes the offending text, which is row data, so neither the
            // message nor the exception goes along; only where it failed, when Jackson knows.
            TokenStreamLocation location = e.getLocation();
            throw new IllegalArgumentException("A json value is not valid JSON"
                    + (location == null ? "" : " (at offset " + location.getCharOffset() + ")"));
        }
    }

    // Numbers are written with their exact text: copyCurrentStructureExact keeps their value but
    // rewrites some of them (1e400 becomes 1E+400). Iterative, so nesting cannot overflow the stack.
    private static void copy(JsonToken first, JsonParser parser, JsonGenerator generator) {
        int depth = 0;
        JsonToken token = first;
        while (true) {
            switch (token) {
                case START_OBJECT -> {
                    generator.writeStartObject();
                    depth++;
                }
                case START_ARRAY -> {
                    generator.writeStartArray();
                    depth++;
                }
                case END_OBJECT -> {
                    generator.writeEndObject();
                    depth--;
                }
                case END_ARRAY -> {
                    generator.writeEndArray();
                    depth--;
                }
                case PROPERTY_NAME -> generator.writeName(parser.currentName());
                case VALUE_STRING -> generator.writeString(parser.getString());
                case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> generator.writeNumber(parser.getString());
                case VALUE_TRUE -> generator.writeBoolean(true);
                case VALUE_FALSE -> generator.writeBoolean(false);
                case VALUE_NULL -> generator.writeNull();
                default -> throw new IllegalArgumentException("A json value holds an unexpected " + token);
            }
            if (depth == 0) {
                return;
            }
            token = parser.nextToken();
            if (token == null) {
                throw new IllegalArgumentException("A json value ends before its document does");
            }
        }
    }
}
