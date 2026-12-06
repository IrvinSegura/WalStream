package dev.walstream.sinks.webhook;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

class HmacSignerTest {

    private static final byte[] SECRET = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] BODY = "{\"events\":[]}".getBytes(StandardCharsets.UTF_8);
    private static final Instant SENT = Instant.ofEpochSecond(1_795_892_595);
    private static final Duration TOLERANCE = Duration.ofMinutes(5);

    private final HmacSigner signer = new HmacSigner(SECRET);

    @Test
    void signsTheTimestampAndTheBody() {
        // Computed independently: HMAC-SHA256(secret, "1795892595." + body).
        assertThat(signer.sign(SENT, BODY))
                .isEqualTo("t=1795892595,v1=78a55d0bcbc2235c22a26e978d664cd5c3c8e651e1a58c29301d7c78c7465043");
    }

    @Test
    void verifiesItsOwnSignatureWithinTheTolerance() {
        String header = signer.sign(SENT, BODY);

        assertThat(signer.verify(header, BODY, SENT.plusSeconds(60), TOLERANCE)).isTrue();
        assertThat(signer.verify(header, BODY, SENT.plus(TOLERANCE).plusSeconds(1), TOLERANCE)).isFalse();
    }

    @Test
    void rejectsAnotherBodyAnotherSecretOrAMalformedHeader() {
        String header = signer.sign(SENT, BODY);
        byte[] otherBody = "{\"events\":[1]}".getBytes(StandardCharsets.UTF_8);
        HmacSigner otherSigner = new HmacSigner("another secret of 32 characters!".getBytes(StandardCharsets.US_ASCII));

        assertThat(signer.verify(header, otherBody, SENT, TOLERANCE)).isFalse();
        assertThat(otherSigner.verify(header, BODY, SENT, TOLERANCE)).isFalse();
        assertThat(signer.verify(null, BODY, SENT, TOLERANCE)).isFalse();
        assertThat(signer.verify("v1=00", BODY, SENT, TOLERANCE)).isFalse();
        assertThat(signer.verify("t=abc,v1=00", BODY, SENT, TOLERANCE)).isFalse();
        assertThat(signer.verify("t=1795892595,v1=zz", BODY, SENT, TOLERANCE)).isFalse();
        // A signature with the timestamp changed no longer matches.
        assertThat(signer.verify(header.replace("t=1795892595", "t=1795892600"), BODY, SENT, TOLERANCE)).isFalse();
    }

    @Test
    void rejectsATimestampFarEnoughToOverflowTheDifference() throws Exception {
        // now - timestamp == Long.MIN_VALUE, whose absolute value is still negative.
        long timestamp = SENT.getEpochSecond() + Long.MIN_VALUE;
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(SECRET, "HmacSHA256"));
        mac.update((timestamp + ".").getBytes(StandardCharsets.US_ASCII));
        String header = "t=" + timestamp + ",v1=" + HexFormat.of().formatHex(mac.doFinal(BODY));

        assertThat(signer.verify(header, BODY, SENT, TOLERANCE)).isFalse();
        assertThat(signer.verify("t=" + Long.MAX_VALUE + ",v1=00", BODY, Instant.ofEpochSecond(-1), TOLERANCE))
                .isFalse();
    }

    @Test
    void rejectsAShortSecret() {
        assertThatIllegalArgumentException().isThrownBy(() -> new HmacSigner(new byte[15]))
                .withMessageContaining("at least 16 bytes");
    }
}
