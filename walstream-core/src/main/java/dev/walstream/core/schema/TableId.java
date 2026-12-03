package dev.walstream.core.schema;

import java.util.Objects;

/**
 * A table by schema and name, exactly as stored in the catalog (case-sensitive, unquoted).
 *
 * @param schema the schema, such as {@code public}
 * @param name the table name
 */
public record TableId(String schema, String name) {

    private static final String DEFAULT_SCHEMA = "public";

    public TableId {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(name, "name");
        if (schema.isBlank() || name.isBlank()) {
            throw new IllegalArgumentException("Schema and table name must not be blank");
        }
    }

    /**
     * Parses {@code schema.table}, or {@code table} in the {@code public} schema.
     *
     * <p>Names are taken literally: {@code Products} and {@code products} are different tables.
     * Names that contain a dot cannot be written in this form.
     *
     * @throws IllegalArgumentException if {@code text} has more than one dot or an empty part
     */
    public static TableId parse(String text) {
        String[] parts = text.strip().split("\\.", -1);
        return switch (parts.length) {
            case 1 -> new TableId(DEFAULT_SCHEMA, parts[0]);
            case 2 -> new TableId(parts[0], parts[1]);
            default -> throw new IllegalArgumentException(
                    "Invalid table '" + text + "': expected schema.table");
        };
    }

    /** The form used in configuration and logs: {@code schema.table}. */
    @Override
    public String toString() {
        return schema + "." + name;
    }
}
