package dev.walstream.core.event;

/** What a {@link ChangeEvent} did to its table. */
public enum Operation {
    /** A row was inserted ({@code c}, for create). */
    INSERT("c"),
    /** A row was updated ({@code u}). */
    UPDATE("u"),
    /** A row was deleted ({@code d}). */
    DELETE("d"),
    /** The table was emptied with {@code TRUNCATE} ({@code t}). */
    TRUNCATE("t"),
    /** A row was read by the initial snapshot ({@code r}). */
    READ("r"),
    /**
     * The table's columns changed ({@code s}): added, dropped, renamed, retyped or a change of
     * replica identity. The rows after it follow the new columns.
     */
    SCHEMA("s");

    private final String code;

    Operation(String code) {
        this.code = code;
    }

    /** The one-letter code events carry in their {@code op} field. */
    public String code() {
        return code;
    }
}
