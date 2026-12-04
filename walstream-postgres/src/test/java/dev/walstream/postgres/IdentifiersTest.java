package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;

class IdentifiersTest {

    private static String quoted(String name) {
        return Identifiers.appendQuoted(new StringBuilder(), name).toString();
    }

    @Test
    void wrapsTheNameAndKeepsItsCase() {
        assertThat(quoted("Products")).isEqualTo("\"Products\"");
    }

    @Test
    void doublesEmbeddedQuotesSoTheNameCannotEndEarly() {
        assertThat(quoted("x\"; DROP TABLE products; --")).isEqualTo("\"x\"\"; DROP TABLE products; --\"");
    }

    @Test
    void rejectsANulCharacter() {
        assertThatIllegalArgumentException().isThrownBy(() -> quoted("bad\0name"));
    }
}
