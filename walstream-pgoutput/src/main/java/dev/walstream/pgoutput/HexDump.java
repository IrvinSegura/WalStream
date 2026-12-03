package dev.walstream.pgoutput;

/** Formats bytes like {@code hexdump -C}: offset, 16 bytes in hex, then the printable ASCII. */
public final class HexDump {

    private static final int BYTES_PER_LINE = 16;
    private static final int GROUP = 8;
    private static final int OFFSET_DIGITS = 8;
    // One formatted line: offset, hex columns and the ASCII column.
    private static final int LINE_CHARS = 80;
    private static final int MAX_INITIAL_CAPACITY = 1 << 20;
    private static final char[] DIGITS = "0123456789abcdef".toCharArray();

    private HexDump() {}

    public static String format(byte[] bytes) {
        return format(bytes, bytes.length);
    }

    /** Formats at most the first {@code maxBytes}, then a line saying how many were left out. */
    public static String format(byte[] bytes, int maxBytes) {
        int length = Math.min(bytes.length, maxBytes);
        // Computed as a long: lines * LINE_CHARS overflows an int for messages over ~400 MB.
        long lines = (length + BYTES_PER_LINE - 1L) / BYTES_PER_LINE;
        StringBuilder out = new StringBuilder((int) Math.min(lines * LINE_CHARS, MAX_INITIAL_CAPACITY));
        for (int start = 0; start < length; start += BYTES_PER_LINE) {
            int end = Math.min(start + BYTES_PER_LINE, length);
            for (int shift = (OFFSET_DIGITS - 1) * 4; shift >= 0; shift -= 4) {
                out.append(DIGITS[(start >>> shift) & 0x0F]);
            }
            out.append("  ");
            for (int i = start; i < start + BYTES_PER_LINE; i++) {
                if (i < end) {
                    int value = bytes[i] & 0xFF;
                    out.append(DIGITS[value >>> 4]).append(DIGITS[value & 0x0F]).append(' ');
                } else {
                    out.append("   ");
                }
                if (i - start == GROUP - 1) {
                    out.append(' ');
                }
            }
            out.append(" |");
            for (int i = start; i < end; i++) {
                int value = bytes[i] & 0xFF;
                out.append(value >= 0x20 && value < 0x7F ? (char) value : '.');
            }
            out.append("|\n");
        }
        if (bytes.length > length) {
            out.append("... (").append(bytes.length - length).append(" more bytes)\n");
        }
        return out.toString();
    }
}
