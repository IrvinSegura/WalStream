package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SourceConfigTest {

    private static final String URL = "jdbc:postgresql://localhost:5433/pricemonitor";

    private static SourceConfig config(String jdbcUrl, String slot, String publication) {
        return new SourceConfig(jdbcUrl, "walstream", "secret", slot, publication);
    }

    @Test
    void acceptsTheDefaults() {
        SourceConfig config = config(URL, "walstream_slot", "walstream_pub");

        assertThat(config.slot()).isEqualTo("walstream_slot");
        assertThat(config.publication()).isEqualTo("walstream_pub");
    }

    @Test
    void neverPrintsThePassword() {
        assertThat(config(URL, "walstream_slot", "walstream_pub").toString())
                .contains("walstream_slot")
                .doesNotContain("secret");
    }

    @Test
    void checksTheUrlWithTheRulesEveryUrlFollows() {
        // PostgresUrlTest covers the rules; this only shows the constructor applies them.
        assertThatIllegalArgumentException()
                .isThrownBy(() -> config(URL + "?password=secret", "walstream_slot", "walstream_pub"))
                .withMessageContaining("password")
                .withMessageNotContaining("secret");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Slot", "my-slot", "slot name", "a1234567890123456789012345678901234567890123456789012345678901234"})
    void rejectsInvalidSlotNames(String slot) {
        assertThatIllegalArgumentException().isThrownBy(() -> config(URL, slot, "walstream_pub"))
                .withMessageContaining("slot name");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Pub", "1pub", "my-pub", "pub\"x"})
    void rejectsPublicationNamesThatPgoutputCouldNotRead(String publication) {
        assertThatIllegalArgumentException().isThrownBy(() -> config(URL, "walstream_slot", publication))
                .withMessageContaining("publication name");
    }

    @Test
    void readsTheDatabaseFromTheUrlOrDefaultsToTheUser() {
        assertThat(config(URL, "walstream_slot", "walstream_pub").database()).isEqualTo("pricemonitor");
        // Without a database in the URL, PostgreSQL connects to the one named like the user.
        assertThat(config("jdbc:postgresql://localhost:5433/", "walstream_slot", "walstream_pub").database())
                .isEqualTo("walstream");
    }

    @Test
    void verifiesTheServerAsEveryUrlDoes() {
        assertThat(config("jdbc:postgresql://db.example.com/shop?sslmode=verify-full", "walstream_slot",
                "walstream_pub").verifiesServer()).isTrue();
        assertThat(config(URL, "walstream_slot", "walstream_pub").verifiesServer()).isFalse();
    }

    @Test
    void acceptsTheLongestNames() {
        String longest = "a".repeat(63);

        assertThat(config(URL, longest, longest).slot()).hasSize(63);
    }
}
