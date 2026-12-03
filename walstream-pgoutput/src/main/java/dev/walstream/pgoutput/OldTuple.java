package dev.walstream.pgoutput;

import java.util.Objects;

/**
 * The previous version of a row, sent with an {@code Update} or a {@code Delete}.
 *
 * @param kind whether it holds only the replica identity columns or the whole row
 * @param values one value per column of the table
 */
public record OldTuple(Kind kind, TupleData values) {

    public OldTuple {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(values, "values");
    }

    /** What the old tuple holds, decided by the table's replica identity. */
    public enum Kind {
        /**
         * Marker {@code K}: only the replica identity (key) columns carry values; the server sends
         * every other column as {@code NULL}, which does not mean the old value was {@code NULL}.
         */
        KEY('K'),
        /** Marker {@code O}: the whole old row ({@code REPLICA IDENTITY FULL}). */
        FULL('O');

        private final char marker;

        Kind(char marker) {
            this.marker = marker;
        }

        public char marker() {
            return marker;
        }
    }
}
