package dev.walstream.postgres;

import dev.walstream.core.schema.TableId;

/** SQL identifier quoting, for the few statements that cannot take bind parameters. */
final class Identifiers {

    private Identifiers() {}

    /**
     * Appends {@code name} as a quoted identifier: wrapped in double quotes, with embedded double
     * quotes doubled. Case is kept, and no value can end the identifier early.
     *
     * @throws IllegalArgumentException if {@code name} contains a NUL character, which
     *     PostgreSQL never accepts
     */
    static StringBuilder appendQuoted(StringBuilder sql, String name) {
        if (name.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Identifier contains a NUL character");
        }
        return sql.append('"').append(name.replace("\"", "\"\"")).append('"');
    }

    /** Appends {@code table} as {@code "schema"."name"}, each part quoted. */
    static StringBuilder appendTable(StringBuilder sql, TableId table) {
        appendQuoted(sql, table.schema()).append('.');
        return appendQuoted(sql, table.name());
    }
}
