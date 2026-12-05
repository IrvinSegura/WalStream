package dev.walstream.sinks.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.ArrayValue;
import dev.walstream.core.event.ColumnValue.BooleanValue;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import java.io.StringWriter;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;

class ChangeEventJsonTest {

    private static final Lsn LSN = Lsn.parse("0/1A2B3C40");
    private static final SourceInfo SOURCE = new SourceInfo("pricemonitor", new TableId("public", "prices"), LSN, 7731,
            Instant.parse("2026-11-17T18:22:10.123456Z"), false);

    @Test
    void writesTheEnvelope() {
        ChangeEvent update = new ChangeEvent(new EventId(LSN, 3), Operation.UPDATE, SOURCE,
                columns("id", new IntegerValue(991)),
                Optional.of(Row.of(columns("id", new IntegerValue(991)))),
                Optional.of(Row.of(columns("id", new IntegerValue(991), "amount", new TextValue("1299.00"),
                        "note", ColumnValue.NULL))),
                2);

        assertThat(json(update)).isEqualTo("{\"id\":\"0/1A2B3C40:3\",\"op\":\"u\","
                + "\"source\":{\"database\":\"pricemonitor\",\"schema\":\"public\",\"table\":\"prices\",\"commitLsn\":\"0/1A2B3C40\","
                + "\"xid\":7731,\"commitTime\":\"2026-11-17T18:22:10.123456Z\",\"snapshot\":false},"
                + "\"key\":{\"id\":991},\"before\":{\"id\":991},"
                + "\"after\":{\"id\":991,\"amount\":\"1299.00\",\"note\":null},"
                + "\"unchangedToast\":[],\"schemaVersion\":2}");
    }

    @Test
    void writesAKeyAsTheEnvelopeDoes() {
        assertThat(ChangeEventJson.keyJson(columns("id", new IntegerValue(991), "region", new TextValue("mx"))))
                .isEqualTo("{\"id\":991,\"region\":\"mx\"}");
    }

    @Test
    void writesMissingRowsAsNull() {
        ChangeEvent truncate = new ChangeEvent(new EventId(LSN, 0), Operation.TRUNCATE, SOURCE, columns(),
                Optional.empty(), Optional.empty(), 1);

        assertThat(json(truncate)).contains("\"op\":\"t\"", "\"key\":{},\"before\":null,\"after\":null,\"unchangedToast\":[]");
    }

    @Test
    void writesTheColumnsOfASchemaChange() {
        ChangeEvent schema = ChangeEvent.schemaChange(new EventId(LSN, 1), SOURCE, 3,
                List.of(new ColumnSchema("id", 23, -1, true), new ColumnSchema("amount", 1700, 655366, false)));

        assertThat(json(schema)).contains("\"op\":\"s\"",
                "\"key\":{},\"before\":null,\"after\":null,\"unchangedToast\":[],\"schemaVersion\":3,"
                        + "\"columns\":[{\"name\":\"id\",\"typeOid\":23,\"typeModifier\":-1,\"key\":true},"
                        + "{\"name\":\"amount\",\"typeOid\":1700,\"typeModifier\":655366,\"key\":false}]}");
        assertThat(json(insert(columns("id", new IntegerValue(1))))).doesNotContain("\"columns\"");
    }

    @Test
    void listsUnchangedLargeValuesOfBothRows() {
        ChangeEvent update = new ChangeEvent(new EventId(LSN, 0), Operation.UPDATE, SOURCE,
                columns("id", new IntegerValue(1)),
                Optional.of(new Row(columns("id", new IntegerValue(1)), List.of("body"))),
                Optional.of(new Row(columns("id", new IntegerValue(1)), List.of("body"))),
                1);

        assertThat(json(update)).contains("\"unchangedToast\":[\"body\"],\"beforeUnchangedToast\":[\"body\"]");
    }

    @Test
    void writesEachTypeOfValue() {
        ChangeEvent insert = insert(columns(
                "bool", new BooleanValue(true),
                "int", new IntegerValue(Long.MIN_VALUE),
                "float", new FloatValue(1.5),
                "text", new TextValue("say \"hi\"\n✓"),
                "array", new ArrayValue(List.of(new IntegerValue(1), ColumnValue.NULL,
                        new ArrayValue(List.of(new TextValue("x")))))));

        assertThat(json(insert)).contains("\"after\":{\"bool\":true,\"int\":-9223372036854775808,\"float\":1.5,"
                + "\"text\":\"say \\\"hi\\\"\\n✓\",\"array\":[1,null,[\"x\"]]}");
    }

    @Test
    void embedsJsonOnOneLineAndKeepsNumbersExact() {
        String document = "{\"price\": 1.10,\n \"big\": 123456789012345678901234567890.000000000000000000001,"
                + "\n \"tags\": [\"a\", null, true], \"huge\": 1e400}";

        String json = json(insert(columns("doc", new JsonValue(document))));

        assertThat(json).contains("\"after\":{\"doc\":{\"price\":1.10,"
                + "\"big\":123456789012345678901234567890.000000000000000000001,"
                + "\"tags\":[\"a\",null,true],\"huge\":1e400}}");
        assertThat(json).doesNotContain("\n");
    }

    @Test
    void embedsDocumentsBeyondJacksonsDefaultLimits() {
        int depth = 1_500;
        String deep = "[".repeat(depth) + "]".repeat(depth);
        String longName = "{\"" + "k".repeat(60_000) + "\":1}";
        String longNumber = "1" + "0".repeat(300_000);

        assertThat(json(insert(columns("doc", new JsonValue(deep))))).contains("\"doc\":" + deep + "}");
        assertThat(json(insert(columns("doc", new JsonValue(longName))))).contains("\"doc\":" + longName + "}");
        assertThat(json(insert(columns("doc", new JsonValue(longNumber))))).contains("\"doc\":" + longNumber + "}");
    }

    @Test
    void refusesAnInvalidJsonValueWithoutQuotingIt() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> json(insert(columns("doc", new JsonValue("{\"secret\": nope}")))))
                .withMessageStartingWith("Column doc: ")
                .withMessageContaining("not valid JSON")
                .withMessageNotContaining("nope");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> json(insert(columns("doc", new JsonValue("1 2")))))
                .withMessageContaining("content after");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> json(insert(columns("doc", new JsonValue(" ")))))
                .withMessageContaining("empty");
    }

    @Test
    void writesEventsAsLinesWithNothingBetweenThem() {
        ChangeEvent first = insert(columns("id", new IntegerValue(1)));
        ChangeEvent second = insert(columns("id", new IntegerValue(2)));
        StringWriter out = new StringWriter();

        ChangeEventJson.writeLines(List.of(first, second), out);

        assertThat(out.toString()).isEqualTo(json(first) + "\n" + json(second) + "\n");
    }

    private static ChangeEvent insert(SequencedMap<String, ColumnValue> after) {
        return new ChangeEvent(new EventId(LSN, 0), Operation.INSERT, SOURCE, columns(), Optional.empty(),
                Optional.of(Row.of(after)), 1);
    }

    private static String json(ChangeEvent event) {
        StringWriter out = new StringWriter();
        ChangeEventJson.write(event, out);
        return out.toString();
    }

    private static SequencedMap<String, ColumnValue> columns(Object... namesAndValues) {
        SequencedMap<String, ColumnValue> columns = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            columns.put((String) namesAndValues[i], (ColumnValue) namesAndValues[i + 1]);
        }
        return columns;
    }
}
