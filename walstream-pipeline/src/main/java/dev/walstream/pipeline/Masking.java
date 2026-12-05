package dev.walstream.pipeline;

import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.ArrayValue;
import dev.walstream.core.event.ColumnValue.BooleanValue;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.ColumnValue.NullValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Supplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * How a masked column's value is replaced before it reaches any sink. SQL {@code NULL} stays
 * {@code NULL} with every strategy.
 */
public sealed interface Masking {

    /** The name of {@link #hmacSha256}, the default strategy, in the CLI and the configuration. */
    String HASH = "hash";
    /** The name of {@link #redact()} in the CLI and the configuration. */
    String REDACT = "redact";
    /** The environment variable the hash strategy's key is read from, unless configured. */
    String DEFAULT_KEY_ENV = "WALSTREAM_MASK_KEY";

    /**
     * The strategy named {@code name}: {@value #HASH} or {@value #REDACT}.
     *
     * @param hash makes the hash strategy, which needs a key, only when named
     * @throws IllegalArgumentException if no strategy has that name
     */
    static Masking byName(String name, Supplier<Masking> hash) {
        return switch (Objects.requireNonNull(name, "name")) {
            case HASH -> hash.get();
            case REDACT -> redact();
            default -> throw new IllegalArgumentException(
                    "Unknown masking strategy '" + name + "'; use " + HASH + " or " + REDACT);
        };
    }

    /** Replaces the value by {@code NULL}: nothing of it is left. */
    static Masking redact() {
        return Redact.INSTANCE;
    }

    /**
     * Replaces the value by the hex HMAC-SHA256 of its text, under a secret key. The same value
     * always gives the same text, so masked columns can still be compared, joined and used as
     * keys; without the key, guessing values (every phone number, a list of emails) and hashing
     * them does not reveal which one it was, as a plain hash would.
     *
     * @param key at least {@value Hash#MIN_KEY_BYTES} bytes; 32 random bytes are recommended
     * @throws IllegalArgumentException if it is shorter
     */
    static Masking hmacSha256(byte[] key) {
        return new Hash(key);
    }

    /** The masked form of {@code value}. */
    ColumnValue mask(ColumnValue value);

    /** See {@link Masking#redact()}. */
    final class Redact implements Masking {

        private static final Redact INSTANCE = new Redact();

        private Redact() {}

        @Override
        public ColumnValue mask(ColumnValue value) {
            return ColumnValue.NULL;
        }

        @Override
        public String toString() {
            return "redact";
        }
    }

    /** See {@link Masking#hmacSha256(byte[])}. Thread-safe. */
    final class Hash implements Masking {

        /** The shortest key accepted, in bytes. */
        public static final int MIN_KEY_BYTES = 16;

        private static final String ALGORITHM = "HmacSHA256";
        private static final HexFormat HEX = HexFormat.of();

        private final SecretKeySpec key;
        // Initialized once and never used itself: each value is hashed by a copy, as a Mac is not
        // thread-safe, which skips looking the algorithm up and deriving the key's pads every time.
        private final Mac prototype;

        private Hash(byte[] key) {
            Objects.requireNonNull(key, "key");
            if (key.length < MIN_KEY_BYTES) {
                throw new IllegalArgumentException("A masking key needs at least " + MIN_KEY_BYTES
                        + " bytes, got " + key.length);
            }
            this.key = new SecretKeySpec(key, ALGORITHM);
            this.prototype = newMac();
        }

        @Override
        public ColumnValue mask(ColumnValue value) {
            if (value instanceof NullValue) {
                return value;
            }
            return new TextValue(HEX.formatHex(copy().doFinal(text(value).getBytes(StandardCharsets.UTF_8))));
        }

        private Mac copy() {
            try {
                return (Mac) prototype.clone();
            } catch (CloneNotSupportedException e) {
                return newMac(); // a provider that cannot copy its state
            }
        }

        private Mac newMac() {
            try {
                Mac mac = Mac.getInstance(ALGORITHM);
                mac.init(key);
                return mac;
            } catch (GeneralSecurityException e) {
                // Every Java platform has HmacSHA256, and the key was accepted when built.
                throw new IllegalStateException("HMAC-SHA256 is not available", e);
            }
        }

        // Never prints the key.
        @Override
        public String toString() {
            return "hmac-sha256";
        }

        /** The text hashed for {@code value}: the same for equal values, whatever the column. */
        static String text(ColumnValue value) {
            StringBuilder text = new StringBuilder();
            append(text, value);
            return text.toString();
        }

        private static void append(StringBuilder text, ColumnValue value) {
            switch (value) {
                case NullValue ignored -> text.append("null");
                case BooleanValue bool -> text.append(bool.value());
                case IntegerValue integer -> text.append(integer.value());
                case FloatValue number -> text.append(number.value());
                case TextValue string -> text.append(string.value());
                case JsonValue json -> text.append(json.json());
                case ArrayValue array -> {
                    // Elements are quoted, so {"a,b"} and {a,b} differ.
                    text.append('[');
                    for (int i = 0; i < array.elements().size(); i++) {
                        if (i > 0) {
                            text.append(',');
                        }
                        ColumnValue element = array.elements().get(i);
                        if (element instanceof TextValue string) {
                            text.append('"').append(string.value().replace("\\", "\\\\").replace("\"", "\\\""))
                                    .append('"');
                        } else {
                            append(text, element);
                        }
                    }
                    text.append(']');
                }
            }
        }
    }
}
