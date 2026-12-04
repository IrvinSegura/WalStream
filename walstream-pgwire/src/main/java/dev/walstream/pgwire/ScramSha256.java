package dev.walstream.pgwire;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.text.Normalizer;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The client side of SCRAM-SHA-256 (RFC 5802 and RFC 7677), as PostgreSQL uses it: without
 * channel binding, and with an empty user name, since the server takes the role from the startup
 * message.
 *
 * <p>The server proves it knows the password too: {@link #verifyServerFinal} must pass before the
 * authentication counts, or a server posing as the real one could skip it.
 *
 * <p>One exchange per instance.
 */
final class ScramSha256 {

    static final String MECHANISM = "SCRAM-SHA-256";
    // "n,," base64-encoded: no channel binding, no authorization identity.
    private static final String GS2_HEADER = "n,,";
    private static final String CHANNEL_BINDING = Base64.getEncoder()
            .encodeToString(GS2_HEADER.getBytes(StandardCharsets.US_ASCII));
    private static final int NONCE_BYTES = 18;
    // PostgreSQL uses 4096. A server asking for far more would only keep the client busy.
    private static final int MAX_ITERATIONS = 10_000_000;

    private final byte[] password;
    private final String clientFirstBare;
    private final String clientNonce;
    private String authMessage;
    private byte[] saltedPassword;

    /** For PostgreSQL: an empty user name and a random nonce. */
    ScramSha256(String password) {
        this(password, "", randomNonce());
    }

    // With a given user name and nonce, for the RFC's test vectors.
    ScramSha256(String password, String user, String clientNonce) {
        this.password = SaslPrep.prepare(Objects.requireNonNull(password, "password"))
                .getBytes(StandardCharsets.UTF_8);
        this.clientNonce = Objects.requireNonNull(clientNonce, "clientNonce");
        this.clientFirstBare = "n=" + user.replace("=", "=3D").replace(",", "=2C") + ",r=" + clientNonce;
    }

    /** The client's first message, with its nonce. */
    byte[] clientFirstMessage() {
        return (GS2_HEADER + clientFirstBare).getBytes(StandardCharsets.UTF_8);
    }

    /** The client's final message, with its proof, from the server's first one (nonce, salt, iterations). */
    byte[] clientFinalMessage(byte[] serverFirstMessage) throws SQLException {
        String serverFirst = new String(serverFirstMessage, StandardCharsets.UTF_8);
        Map<Character, String> attributes = attributes(serverFirst);
        String nonce = attributes.get('r');
        String salt = attributes.get('s');
        String iterationText = attributes.get('i');
        if (nonce == null || salt == null || iterationText == null) {
            throw Failures.authentication("The server's SCRAM message lacks its nonce, salt or iteration count");
        }
        // The server extends the client's nonce; anything else is a replay or a mix-up.
        if (!nonce.startsWith(clientNonce) || nonce.length() == clientNonce.length()) {
            throw Failures.authentication("The server's SCRAM nonce does not extend the client's");
        }
        int iterations;
        try {
            iterations = Integer.parseInt(iterationText);
        } catch (NumberFormatException e) {
            throw Failures.authentication("The server's SCRAM iteration count is not a number");
        }
        if (iterations < 1 || iterations > MAX_ITERATIONS) {
            throw Failures.authentication("The server asks for " + iterations + " SCRAM iterations; refusing");
        }
        byte[] saltBytes;
        try {
            saltBytes = Base64.getDecoder().decode(salt);
        } catch (IllegalArgumentException e) {
            throw Failures.authentication("The server's SCRAM salt is not base64");
        }
        saltedPassword = hi(password, saltBytes, iterations);
        byte[] clientKey = hmac(saltedPassword, "Client Key");
        byte[] storedKey = sha256(clientKey);
        String clientFinalWithoutProof = "c=" + CHANNEL_BINDING + ",r=" + nonce;
        authMessage = clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof;
        byte[] proof = hmac(storedKey, authMessage);
        for (int i = 0; i < proof.length; i++) {
            proof[i] ^= clientKey[i];
        }
        return (clientFinalWithoutProof + ",p=" + Base64.getEncoder().encodeToString(proof))
                .getBytes(StandardCharsets.UTF_8);
    }

    /** Checks the server's signature, which only a server that knows the password can make. */
    void verifyServerFinal(byte[] serverFinalMessage) throws SQLException {
        if (authMessage == null) {
            throw Failures.authentication("The server ended SCRAM before the client sent its proof");
        }
        Map<Character, String> attributes = attributes(new String(serverFinalMessage, StandardCharsets.UTF_8));
        if (attributes.containsKey('e')) {
            throw Failures.authentication("SCRAM authentication failed: " + attributes.get('e'));
        }
        String verifier = attributes.get('v');
        byte[] signature;
        try {
            signature = verifier == null ? new byte[0] : Base64.getDecoder().decode(verifier);
        } catch (IllegalArgumentException e) {
            throw Failures.authentication("The server's SCRAM signature is not base64");
        }
        byte[] expected = hmac(hmac(saltedPassword, "Server Key"), authMessage);
        if (!MessageDigest.isEqual(expected, signature)) {
            throw Failures.authentication("The server's SCRAM signature is wrong: it does not know the password,"
                    + " so it may not be the server it claims to be");
        }
    }

    // RFC 5802's Hi(): PBKDF2 with HMAC-SHA-256, one block.
    private static byte[] hi(byte[] password, byte[] salt, int iterations) {
        Mac mac = mac(password);
        mac.update(salt);
        mac.update(new byte[] {0, 0, 0, 1});
        byte[] previous = mac.doFinal();
        byte[] result = previous.clone();
        for (int i = 1; i < iterations; i++) {
            previous = mac.doFinal(previous);
            for (int j = 0; j < result.length; j++) {
                result[j] ^= previous[j];
            }
        }
        return result;
    }

    private static byte[] hmac(byte[] key, String message) {
        return mac(key).doFinal(message.getBytes(StandardCharsets.UTF_8));
    }

    private static Mac mac(byte[] key) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            // An empty key is valid HMAC, but SecretKeySpec refuses it: one zero byte is the same key.
            mac.init(new SecretKeySpec(key.length == 0 ? new byte[1] : key, "HmacSHA256"));
            return mac;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 is part of every JDK", e);
        }
    }

    private static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 is part of every JDK", e);
        }
    }

    // The comma-separated a=value attributes of a SCRAM message.
    private static Map<Character, String> attributes(String message) {
        Map<Character, String> attributes = new HashMap<>();
        for (String attribute : message.split(",")) {
            if (attribute.length() >= 2 && attribute.charAt(1) == '=') {
                attributes.putIfAbsent(attribute.charAt(0), attribute.substring(2));
            }
        }
        return attributes;
    }

    private static String randomNonce() {
        byte[] nonce = new byte[NONCE_BYTES];
        new SecureRandom().nextBytes(nonce);
        return Base64.getEncoder().encodeToString(nonce);
    }

    /**
     * SASLprep (RFC 4013) as PostgreSQL applies it to passwords: spaces mapped to ASCII space,
     * characters mapped to nothing removed, then NFKC. Like the server, it keeps the password as it
     * is when the result would hold a prohibited character.
     */
    static final class SaslPrep {

        private SaslPrep() {}

        static String prepare(String password) {
            StringBuilder mapped = new StringBuilder(password.length());
            for (int i = 0; i < password.length(); ) {
                int c = password.codePointAt(i);
                i += Character.charCount(c);
                if (mappedToNothing(c)) {
                    continue;
                }
                mapped.appendCodePoint(Character.isSpaceChar(c) && c != ' ' ? ' ' : c);
            }
            String normalized = Normalizer.normalize(mapped, Normalizer.Form.NFKC);
            return normalized.codePoints().anyMatch(SaslPrep::prohibited) ? password : normalized;
        }

        // RFC 3454 table B.1.
        private static boolean mappedToNothing(int c) {
            return c == 0x00AD || c == 0x034F || c == 0x1806 || (c >= 0x180B && c <= 0x180D)
                    || (c >= 0x200B && c <= 0x200D) || c == 0x2060 || (c >= 0xFE00 && c <= 0xFE0F) || c == 0xFEFF;
        }

        // The prohibited tables of RFC 4013 that matter in practice: controls, private use,
        // surrogates and non-characters.
        private static boolean prohibited(int c) {
            int type = Character.getType(c);
            return type == Character.CONTROL || type == Character.PRIVATE_USE || type == Character.SURROGATE
                    || type == Character.UNASSIGNED && (c & 0xFFFE) == 0xFFFE;
        }
    }
}
