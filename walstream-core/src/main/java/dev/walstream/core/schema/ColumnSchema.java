package dev.walstream.core.schema;

import java.util.Objects;

/**
 * One column of a {@link TableSchema}.
 *
 * @param name the column name
 * @param typeOid the OID of its PostgreSQL type, such as 23 for {@code int4}
 * @param typeModifier its type modifier ({@code atttypmod}), -1 when there is none
 * @param key part of the replica identity (every column, with {@code REPLICA IDENTITY FULL})
 */
public record ColumnSchema(String name, long typeOid, int typeModifier, boolean key) {

    public ColumnSchema {
        Objects.requireNonNull(name, "name");
    }
}
