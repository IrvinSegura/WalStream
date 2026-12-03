package dev.walstream.core.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableIdTest {

    @Test
    void parsesSchemaAndName() {
        assertThat(TableId.parse("sales.orders")).isEqualTo(new TableId("sales", "orders"));
    }

    @Test
    void bareNameIsInThePublicSchema() {
        assertThat(TableId.parse(" products ")).isEqualTo(new TableId("public", "products"));
    }

    @Test
    void namesKeepTheirCase() {
        assertThat(TableId.parse("Public.Products")).hasToString("Public.Products");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ".", "a.", ".b", "a.b.c", "  "})
    void rejectsMalformedNames(String text) {
        assertThatIllegalArgumentException().isThrownBy(() -> TableId.parse(text));
    }
}
