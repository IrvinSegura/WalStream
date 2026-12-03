package dev.walstream.pgoutput;

import java.util.Arrays;
import java.util.Base64;
import java.util.Objects;

/** One column of a row as {@code pgoutput} sends it. */
public sealed interface TupleValue {

    /** SQL {@code NULL} (marker {@code n}). */
    TupleValue NULL = new Null();

    /**
     * A large (TOASTed) value that did not change and that the server did not send (marker
     * {@code u}). It is not {@code NULL}: the column keeps its previous value, which only the
     * consumer may know.
     */
    TupleValue UNCHANGED_TOAST = new UnchangedToast();

    /** Use {@link TupleValue#NULL}. */
    record Null() implements TupleValue {}

    /** Use {@link TupleValue#UNCHANGED_TOAST}. */
    record UnchangedToast() implements TupleValue {}

    /**
     * The column in PostgreSQL's text output format (marker {@code t}), such as {@code 12.50} or
     * {@code 2026-11-24 10:00:00+00}.
     *
     * @param value the text, never {@code null}
     */
    record Text(String value) implements TupleValue {

        public Text {
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * The column in the type's binary send format (marker {@code b}). Only sent with protocol 2+
     * and the {@code binary} option, which WalStream does not request; decoded for completeness.
     */
    final class Binary implements TupleValue {

        private final byte[] value;

        private Binary(byte[] value) {
            this.value = value;
        }

        /** Copies {@code value}. */
        public static Binary of(byte[] value) {
            return new Binary(Objects.requireNonNull(value, "value").clone());
        }

        // The decoder hands over a fresh array, so the copy is skipped.
        static Binary owning(byte[] value) {
            return new Binary(value);
        }

        /** A copy of the bytes. */
        public byte[] value() {
            return value.clone();
        }

        public int length() {
            return value.length;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Binary binary && Arrays.equals(value, binary.value);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(value);
        }

        @Override
        public String toString() {
            return "Binary[" + Base64.getEncoder().encodeToString(value) + "]";
        }
    }
}
