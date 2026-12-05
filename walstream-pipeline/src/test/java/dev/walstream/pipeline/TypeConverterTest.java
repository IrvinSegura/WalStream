package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.ArrayValue;
import dev.walstream.core.event.ColumnValue.BooleanValue;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TypeConverterTest {

    private static final long INT4_ARRAY = 1007;
    private static final long TEXT_ARRAY = 1009;
    private static final long JSONB_ARRAY = 3807;
    private static final long BYTEA_ARRAY = 1001;
    private static final long TIMESTAMPTZ_ARRAY = 1185;
    private static final long ENUM = 16_390;

    private final TypeConverter converter = new TypeConverter();

    @Test
    void readsBooleans() {
        assertThat(converter.convert(PgTypeOids.BOOL, "t")).isEqualTo(new BooleanValue(true));
        assertThat(converter.convert(PgTypeOids.BOOL, "f")).isEqualTo(new BooleanValue(false));
    }

    @Test
    void readsIntegersUpToTheLimitsOfInt8() {
        assertThat(converter.convert(PgTypeOids.INT2, "-32768")).isEqualTo(new IntegerValue(-32768));
        assertThat(converter.convert(PgTypeOids.INT4, "42")).isEqualTo(new IntegerValue(42));
        assertThat(converter.convert(PgTypeOids.INT8, "9223372036854775807")).isEqualTo(new IntegerValue(Long.MAX_VALUE));
        assertThat(converter.convert(PgTypeOids.INT8, "-9223372036854775808")).isEqualTo(new IntegerValue(Long.MIN_VALUE));
        assertThat(converter.convert(PgTypeOids.OID, "4294967295")).isEqualTo(new IntegerValue(4_294_967_295L));
    }

    @Test
    void readsInt8AsTextWhenAskedSoJavaScriptKeepsEveryDigit() {
        TypeConverter asText = new TypeConverter(true);

        assertThat(asText.convert(PgTypeOids.INT8, "9007199254740993")).isEqualTo(new TextValue("9007199254740993"));
        assertThat(asText.convert(PgTypeOids.INT4, "42")).isEqualTo(new IntegerValue(42));
        assertThatIllegalArgumentException().isThrownBy(() -> asText.convert(PgTypeOids.INT8, "12a"));
        assertThat(asText.int8AsString()).isTrue();
        assertThat(converter.int8AsString()).isFalse();
    }

    @Test
    void readsFiniteFloatsAsNumbersAndTheRestAsText() {
        assertThat(converter.convert(PgTypeOids.FLOAT8, "1.5")).isEqualTo(new FloatValue(1.5));
        assertThat(converter.convert(PgTypeOids.FLOAT8, "1e+100")).isEqualTo(new FloatValue(1e100));
        assertThat(converter.convert(PgTypeOids.FLOAT4, "-0")).isEqualTo(new FloatValue(-0.0));
        assertThat(converter.convert(PgTypeOids.FLOAT8, "NaN")).isEqualTo(new TextValue("NaN"));
        assertThat(converter.convert(PgTypeOids.FLOAT8, "Infinity")).isEqualTo(new TextValue("Infinity"));
        assertThat(converter.convert(PgTypeOids.FLOAT4, "-Infinity")).isEqualTo(new TextValue("-Infinity"));
    }

    @Test
    void keepsNumericAsTextSoNoPrecisionIsLost() {
        String digits = "12345678901234567890.123456789012345678901";

        assertThat(converter.convert(PgTypeOids.NUMERIC, digits)).isEqualTo(new TextValue(digits));
        assertThat(converter.convert(PgTypeOids.NUMERIC, "NaN")).isEqualTo(new TextValue("NaN"));
    }

    @Test
    void embedsJsonDocuments() {
        assertThat(converter.convert(PgTypeOids.JSONB, "{\"a\": [1, 2]}")).isEqualTo(new JsonValue("{\"a\": [1, 2]}"));
        assertThat(converter.convert(PgTypeOids.JSON, "null")).isEqualTo(new JsonValue("null"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "2026-11-24              | 2026-11-24",
        "0044-03-15 BC           | -0043-03-15",
        "0001-02-29 BC           | 0000-02-29",
        "10000-01-01             | +10000-01-01",
        "infinity                | infinity",
        "-infinity               | -infinity",
    })
    void writesDatesAsIso8601(String text, String expected) {
        assertThat(converter.convert(PgTypeOids.DATE, text)).isEqualTo(new TextValue(expected));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "2026-11-24 13:06:27.341039  | 2026-11-24T13:06:27.341039",
        "2026-11-24 13:06:00         | 2026-11-24T13:06:00",
        "2026-11-24 13:06:27.5       | 2026-11-24T13:06:27.5",
        "0001-01-01 00:00:00 BC      | 0000-01-01T00:00:00",
        "infinity                    | infinity",
    })
    void writesTimestampsAsIso8601WithoutZone(String text, String expected) {
        assertThat(converter.convert(PgTypeOids.TIMESTAMP, text)).isEqualTo(new TextValue(expected));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "2026-11-24 13:06:27.341039-06  | 2026-11-24T19:06:27.341039Z",
        "2026-11-24 19:06:27+00         | 2026-11-24T19:06:27Z",
        "2026-11-25 00:36:27.5+05:30    | 2026-11-24T19:06:27.500Z",
        "1900-01-01 00:00:00-06:36:36   | 1900-01-01T06:36:36Z",
        "2000-01-01 00:00:00+00 BC      | -1999-01-01T00:00:00Z",
        "-infinity                      | -infinity",
    })
    void writesTimestampsWithTimeZoneInUtc(String text, String expected) {
        assertThat(converter.convert(PgTypeOids.TIMESTAMPTZ, text)).isEqualTo(new TextValue(expected));
    }

    @Test
    void writesByteaAsBase64FromEitherOutputFormat() {
        assertThat(converter.convert(PgTypeOids.BYTEA, "\\xcafe00")).isEqualTo(new TextValue("yv4A"));
        assertThat(converter.convert(PgTypeOids.BYTEA, "\\x")).isEqualTo(new TextValue(""));
        // bytea_output = escape: printable bytes as themselves, '\' doubled, others in octal.
        assertThat(converter.convert(PgTypeOids.BYTEA, "a\\\\\\000\\377")).isEqualTo(new TextValue("YVwA/w=="));
    }

    @Test
    void leavesOtherTypesAsSent() {
        assertThat(converter.convert(PgTypeOids.TEXT, "")).isEqualTo(new TextValue(""));
        assertThat(converter.convert(PgTypeOids.UUID, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"))
                .isEqualTo(new TextValue("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"));
        assertThat(converter.convert(PgTypeOids.INTERVAL, "1 day 02:00:00")).isEqualTo(new TextValue("1 day 02:00:00"));
        assertThat(converter.convert(ENUM, "happy")).isEqualTo(new TextValue("happy"));
    }

    @Test
    void typesTheElementsOfArrays() {
        assertThat(converter.convert(INT4_ARRAY, "{1,NULL,3}")).isEqualTo(array(
                new IntegerValue(1), ColumnValue.NULL, new IntegerValue(3)));
        assertThat(converter.convert(INT4_ARRAY, "{{1,2},{3,4}}")).isEqualTo(array(
                array(new IntegerValue(1), new IntegerValue(2)),
                array(new IntegerValue(3), new IntegerValue(4))));
        assertThat(converter.convert(INT4_ARRAY, "{}")).isEqualTo(array());
        assertThat(converter.convert(INT4_ARRAY, "[0:1]={7,8}")).isEqualTo(array(new IntegerValue(7), new IntegerValue(8)));
        assertThat(converter.convert(TIMESTAMPTZ_ARRAY, "{\"2026-11-24 13:06:27-06\"}"))
                .isEqualTo(array(new TextValue("2026-11-24T19:06:27Z")));
    }

    @Test
    void unquotesArrayElements() {
        assertThat(converter.convert(TEXT_ARRAY, "{plain,\"with space\",\"say \\\"hi\\\"\",\"back\\\\slash\",\"\",\"NULL\",NULL}"))
                .isEqualTo(array(new TextValue("plain"), new TextValue("with space"), new TextValue("say \"hi\""),
                        new TextValue("back\\slash"), new TextValue(""), new TextValue("NULL"), ColumnValue.NULL));
        assertThat(converter.convert(JSONB_ARRAY, "{\"{\\\"a\\\": 1}\"}")).isEqualTo(array(new JsonValue("{\"a\": 1}")));
        assertThat(converter.convert(BYTEA_ARRAY, "{\"\\\\xcafe\"}")).isEqualTo(array(new TextValue("yv4=")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{", "{1,2", "{1,,2}", "1,2}", "{1}x", "{\"open}", "[1:2={1,2}", "{{{{{{{1}}}}}}}"})
    void rejectsMalformedArrays(String text) {
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(INT4_ARRAY, text))
                .withMessageStartingWith("Malformed array literal");
    }

    @Test
    void rejectsTextThatDoesNotMatchItsTypeWithoutQuotingIt() {
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BOOL, "secret"))
                .withMessageNotContaining("secret");
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.INT4, "secret"))
                .withMessageNotContaining("secret");
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.INT8, "9223372036854775808"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.FLOAT8, "secret"))
                .withMessageNotContaining("secret");
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.TIMESTAMPTZ, "24/11/2026"))
                .withMessageContaining("DateStyle")
                .withMessageNotContaining("2026");
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.DATE, "2026-02-30"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.TIMESTAMP, "2026-11-24 25:00:00"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.TIMESTAMP, "2026-11-24 13:00:00+00"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BYTEA, "\\xabc"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BYTEA, "\\9"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BYTEA, "\\400"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BYTEA, "\\08a"));
        assertThatIllegalArgumentException().isThrownBy(() -> converter.convert(PgTypeOids.BYTEA, "café"));
    }

    private static ArrayValue array(ColumnValue... elements) {
        return new ArrayValue(List.of(elements));
    }
}
