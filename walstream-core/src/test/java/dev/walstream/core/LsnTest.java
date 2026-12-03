package dev.walstream.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LsnTest {

    @Test
    void parsesBothHalves() {
        assertThat(Lsn.parse("16/B374D848").value()).isEqualTo(0x16_B374_D848L);
        assertThat(Lsn.parse("0/0")).isEqualTo(Lsn.ZERO);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0/0", "0/1", "16/B374D848", "7FFFFFFF/FFFFFFFF", "FFFFFFFF/FFFFFFFF"})
    void textFormRoundTrips(String text) {
        assertThat(Lsn.parse(text)).hasToString(text);
    }

    @Test
    void lowercaseInputIsAccepted() {
        assertThat(Lsn.parse("a/b")).hasToString("A/B");
    }

    @Test
    void comparesAsUnsigned() {
        Lsn belowSignBit = Lsn.parse("7FFFFFFF/FFFFFFFF");
        Lsn aboveSignBit = Lsn.parse("80000000/0");

        assertThat(aboveSignBit.value()).isNegative();
        assertThat(aboveSignBit).isGreaterThan(belowSignBit);
        assertThat(Lsn.parse("FFFFFFFF/FFFFFFFF")).isGreaterThan(aboveSignBit);
    }

    @Test
    void zeroIsTheOnlyInvalidPosition() {
        assertThat(Lsn.ZERO.isValid()).isFalse();
        assertThat(new Lsn(1).isValid()).isTrue();
        assertThat(new Lsn(-1).isValid()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "/", "16", "16/", "/16", "1/2/3", "G/0", "0/123456789", "-1/0", "+1/0", " 1/0",
        "٠/0" // an Arabic-Indic zero: a digit for Character.digit, not for PostgreSQL
    })
    void rejectsMalformedText(String text) {
        assertThatIllegalArgumentException().isThrownBy(() -> Lsn.parse(text)).withMessageContaining(text);
    }
}
