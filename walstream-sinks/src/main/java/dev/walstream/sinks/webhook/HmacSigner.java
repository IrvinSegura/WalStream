package dev.walstream.sinks.webhook;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs webhook requests so that a receiver can tell they come from WalStream, unchanged and
 * recently.
 *
 * <p>The signature header is {@code t=<unix seconds>,v1=<hex HMAC-SHA256>}, computed over
 * {@code <t>.<body>} with a secret shared with the receiver. Signing the timestamp lets the
 * receiver reject a captured request replayed later: {@link #verify} accepts a signature only
 * within a tolerance of its own clock.
 *
 * <p>Thread-safe.
 */
public final class HmacSigner {

    /** The shortest secret accepted, in bytes. 32 random bytes are recommended. */
    public static final int MIN_SECRET_BYTES = 16;

    private static final String ALGORITHM = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();

    private final SecretKeySpec key;

    /**
     * @param secret shared with the receiver; at least {@value #MIN_SECRET_BYTES} bytes
     * @throws IllegalArgumentException if it is shorter
     */
    public HmacSigner(byte[] secret) {
        Objects.requireNonNull(secret, "secret");
        if (secret.length < MIN_SECRET_BYTES) {
            throw new IllegalArgumentException("A webhook secret needs at least " + MIN_SECRET_BYTES
                    + " bytes, got " + secret.length);
        }
        this.key = new SecretKeySpec(secret, ALGORITHM);
    }

    /** The signature header's value for {@code body}, sent at {@code time}. */
    public String sign(Instant time, byte[] body) {
        long timestamp = time.getEpochSecond();
        return "t=" + timestamp + ",v1=" + HEX.formatHex(mac(timestamp, body));
    }

    /**
     * Whether {@code header} is a valid signature of {@code body}, made no further than
     * {@code tolerance} from {@code now}. The comparison takes the same time whatever the bytes.
     */
    public boolean verify(String header, byte[] body, Instant now, Duration tolerance) {
        if (header == null) {
            return false;
        }
        Long timestamp = null;
        byte[] signature = null;
        for (String part : header.split(",", -1)) {
            String[] pair = part.strip().split("=", 2);
            if (pair.length != 2) {
                return false;
            }
            try {
                switch (pair[0]) {
                    case "t" -> timestamp = Long.parseLong(pair[1]);
                    case "v1" -> signature = HEX.parseHex(pair[1]);
                    default -> {
                        // An unknown scheme, maybe a future one: ignored.
                    }
                }
            } catch (IllegalArgumentException malformed) {
                return false;
            }
        }
        if (timestamp == null || signature == null) {
            return false;
        }
        if (!withinTolerance(timestamp, now.getEpochSecond(), tolerance.toSeconds())) {
            return false;
        }
        return MessageDigest.isEqual(signature, mac(timestamp, body));
    }

    // Without overflow: a plain abs(now - timestamp) wraps to a negative number for a timestamp
    // near now + Long.MIN_VALUE, which would pass any tolerance.
    private static boolean withinTolerance(long timestamp, long now, long tolerance) {
        try {
            return Math.absExact(Math.subtractExact(now, timestamp)) <= tolerance;
        } catch (ArithmeticException farOff) {
            return false;
        }
    }

    private byte[] mac(long timestamp, byte[] body) {
        try {
            // A Mac is not thread-safe, and creating one is cheap next to an HTTP request.
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(key);
            mac.update((timestamp + ".").getBytes(StandardCharsets.US_ASCII));
            return mac.doFinal(body);
        } catch (GeneralSecurityException e) {
            // Every Java platform has HmacSHA256, and the key was accepted when built.
            throw new IllegalStateException("HMAC-SHA256 is not available", e);
        }
    }
}
