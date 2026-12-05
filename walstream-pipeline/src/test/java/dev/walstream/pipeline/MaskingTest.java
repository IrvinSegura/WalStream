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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/**
 * Masked values are a contract: consumers join and key on them, so the same value under the same
 * key must mask to the same text in every version. These vectors pin it.
 */
class MaskingTest {

    private static final byte[] KEY = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    private static final Masking HASH = Masking.hmacSha256(KEY);

    @Test
    void hashesTheTextOfEachKindOfValue() {
        // Computed independently: HMAC-SHA256 of "ana@example.com" under KEY. Other kinds hash their text.
        assertThat(masked(new TextValue("ana@example.com")))
                .isEqualTo("0e9166fe256f8cdc412827b7c18d7aea62940e8e6e34abc49621bca671190ebe");
        assertThat(masked(new IntegerValue(7))).isEqualTo(masked(new TextValue("7")));
        assertThat(masked(new BooleanValue(true))).isEqualTo(masked(new TextValue("true")));
        assertThat(masked(new FloatValue(1.5))).isEqualTo(masked(new TextValue("1.5")));
        assertThat(masked(new JsonValue("{\"a\":1}"))).isEqualTo(masked(new TextValue("{\"a\":1}")));
        assertThat(masked(new ArrayValue(List.of(new TextValue("a,b"), new IntegerValue(3)))))
                .isEqualTo(masked(new TextValue("[\"a,b\",3]")));
    }

    @Test
    void keepsNullAndRedactsToNull() {
        assertThat(HASH.mask(ColumnValue.NULL)).isEqualTo(ColumnValue.NULL);
        assertThat(Masking.redact().mask(new TextValue("ana@example.com"))).isEqualTo(ColumnValue.NULL);
    }

    @Test
    void anotherKeyMasksDifferently() {
        Masking other = Masking.hmacSha256("fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.US_ASCII));

        assertThat(other.mask(new TextValue("ana@example.com"))).isNotEqualTo(HASH.mask(new TextValue("ana@example.com")));
    }

    @Test
    void masksTheSameWayFromManyThreads() throws Exception {
        String expected = masked(new TextValue("ana@example.com"));
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < 64; i++) {
                results.add(executor.submit(() -> masked(new TextValue("ana@example.com"))));
            }
            for (Future<String> result : results) {
                assertThat(result.get()).isEqualTo(expected);
            }
        }
    }

    @Test
    void refusesAShortKeyAndNeverPrintsIt() {
        assertThatIllegalArgumentException().isThrownBy(() -> Masking.hmacSha256(new byte[15]));
        assertThat(HASH.toString()).isEqualTo("hmac-sha256");
    }

    private static String masked(ColumnValue value) {
        return ((TextValue) HASH.mask(value)).value();
    }

    @Test
    void findsAStrategyByItsNameAndMakesTheHashOnlyWhenNamed() {
        assertThat(Masking.byName("redact", () -> {
            throw new AssertionError("the hash is not needed");
        })).isSameAs(Masking.redact());
        assertThat(Masking.byName(Masking.HASH, () -> HASH)).isSameAs(HASH);
        assertThatIllegalArgumentException().isThrownBy(() -> Masking.byName("shuffle", () -> HASH))
                .withMessageContaining("'shuffle'");
    }
}
