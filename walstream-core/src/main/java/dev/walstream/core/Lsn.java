package dev.walstream.core;

import java.util.HexFormat;

/**
 * A position in the PostgreSQL write-ahead log: an unsigned 64-bit byte offset, written as two
 * hexadecimal halves ({@code 16/B374D848}).
 *
 * <p>Ordering is unsigned, so positions past {@code 7FFFFFFF/FFFFFFFF} still compare correctly.
 *
 * @param value the raw 64-bit position, read as unsigned
 */
public record Lsn(long value) implements Comparable<Lsn> {

    /** The invalid position {@code 0/0}; as a start position it means "where the slot is". */
    public static final Lsn ZERO = new Lsn(0);

    private static final long HALF_MASK = 0xFFFF_FFFFL;
    private static final int MAX_HALF_DIGITS = 8;

    /**
     * Parses the text form used by PostgreSQL, such as {@code 0/16B3748}.
     *
     * @throws IllegalArgumentException if {@code text} is not two hexadecimal halves of at most
     *     eight digits separated by {@code /}
     */
    public static Lsn parse(String text) {
        int slash = text.indexOf('/');
        if (slash < 0 || slash != text.lastIndexOf('/')) {
            throw new IllegalArgumentException("Invalid LSN '" + text + "': expected XXX/XXX");
        }
        long high = parseHalf(text, text.substring(0, slash));
        long low = parseHalf(text, text.substring(slash + 1));
        return new Lsn((high << 32) | low);
    }

    private static long parseHalf(String text, String half) {
        if (half.isEmpty() || half.length() > MAX_HALF_DIGITS) {
            throw new IllegalArgumentException(
                    "Invalid LSN '" + text + "': each half needs 1 to 8 hex digits");
        }
        // Checked first: Long.parseLong also accepts a sign and non-ASCII digits.
        for (int i = 0; i < half.length(); i++) {
            if (!HexFormat.isHexDigit(half.charAt(i))) {
                throw new IllegalArgumentException("Invalid LSN '" + text + "': not hexadecimal");
            }
        }
        return Long.parseLong(half, 16);
    }

    /** True for any position other than {@link #ZERO}. */
    public boolean isValid() {
        return value != 0;
    }

    @Override
    public int compareTo(Lsn other) {
        return Long.compareUnsigned(value, other.value);
    }

    /** The PostgreSQL text form, such as {@code 16/B374D848}. */
    @Override
    public String toString() {
        return Long.toHexString(value >>> 32).toUpperCase()
                + "/"
                + Long.toHexString(value & HALF_MASK).toUpperCase();
    }
}
