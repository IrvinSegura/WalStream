package dev.walstream.pgwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

class ScramSha256Test {

    // RFC 7677, section 3.
    private static final String CLIENT_NONCE = "rOprNGfwEbeRWgbNEkqO";
    private static final String SERVER_FIRST = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
            + "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
    private static final String CLIENT_FINAL = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
            + "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
    private static final String SERVER_FINAL = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    @Test
    void matchesTheRfcExample() throws SQLException {
        ScramSha256 scram = new ScramSha256("pencil", "user", CLIENT_NONCE);

        assertThat(text(scram.clientFirstMessage())).isEqualTo("n,,n=user,r=" + CLIENT_NONCE);
        assertThat(text(scram.clientFinalMessage(bytes(SERVER_FIRST)))).isEqualTo(CLIENT_FINAL);
        scram.verifyServerFinal(bytes(SERVER_FINAL));
    }

    @Test
    void refusesAServerThatDoesNotKnowThePassword() throws SQLException {
        ScramSha256 scram = new ScramSha256("pencil", "user", CLIENT_NONCE);
        scram.clientFinalMessage(bytes(SERVER_FIRST));

        assertThatThrownBy(() -> scram.verifyServerFinal(bytes("v=" + "A".repeat(43) + "=")))
                .isInstanceOf(SQLException.class).hasMessageContaining("signature is wrong");
        assertThatThrownBy(() -> scram.verifyServerFinal(bytes("e=invalid-proof")))
                .hasMessageContaining("invalid-proof");
    }

    @Test
    void refusesAServerFinalBeforeTheProof() {
        assertThatThrownBy(() -> new ScramSha256("pencil", "user", CLIENT_NONCE).verifyServerFinal(bytes(SERVER_FINAL)))
                .hasMessageContaining("before the client sent its proof");
    }

    @Test
    void refusesANonceTheServerDidNotExtend() {
        ScramSha256 scram = new ScramSha256("pencil", "user", CLIENT_NONCE);

        assertThatThrownBy(() -> scram.clientFinalMessage(bytes("r=someoneElse,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")))
                .hasMessageContaining("nonce");
        assertThatThrownBy(() -> scram.clientFinalMessage(bytes("r=" + CLIENT_NONCE + ",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")))
                .hasMessageContaining("nonce");
    }

    @Test
    void refusesAnIterationCountMeantToKeepTheClientBusy() {
        ScramSha256 scram = new ScramSha256("pencil", "user", CLIENT_NONCE);

        assertThatThrownBy(() -> scram.clientFinalMessage(bytes(SERVER_FIRST.replace("i=4096", "i=2000000000"))))
                .hasMessageContaining("iterations");
        assertThatThrownBy(() -> scram.clientFinalMessage(bytes(SERVER_FIRST.replace("i=4096", "i=0"))))
                .hasMessageContaining("iterations");
    }

    @Test
    void preparesPasswordsAsRfc4013Says() {
        assertThat(ScramSha256.SaslPrep.prepare("I­X")).isEqualTo("IX");
        assertThat(ScramSha256.SaslPrep.prepare("user")).isEqualTo("user");
        assertThat(ScramSha256.SaslPrep.prepare("ª")).isEqualTo("a");
        assertThat(ScramSha256.SaslPrep.prepare("Ⅸ")).isEqualTo("IX");
        assertThat(ScramSha256.SaslPrep.prepare("a b")).isEqualTo("a b");
        // A prohibited character: PostgreSQL then uses the password as it is.
        assertThat(ScramSha256.SaslPrep.prepare("\u0007­")).isEqualTo("\u0007­");
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
