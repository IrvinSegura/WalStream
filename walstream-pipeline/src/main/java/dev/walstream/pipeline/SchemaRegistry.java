package dev.walstream.pipeline;

import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The columns of every table seen in the stream, from its {@code Relation} messages, by OID.
 *
 * <p>PostgreSQL sends a table's {@code Relation} before its first change in each streaming session
 * and again whenever its columns change, so the latest one always describes the rows that follow.
 * Each table's schema is versioned: the version goes up when a {@code Relation} lists different
 * columns (names, types, type modifiers or key flags) than the table's previous one, and stays
 * the same when the server merely repeats it. A table dropped and created again under the same
 * name gets a new OID but continues the name's versions.
 *
 * <p>Versions live in memory: they start again at 1 when the process restarts.
 *
 * <p>Not thread-safe: one instance follows one stream.
 */
public final class SchemaRegistry {

    private final Map<Long, TableSchema> byOid = new HashMap<>();
    private final Map<TableId, TableSchema> latestByTable = new HashMap<>();

    /** Records {@code relation} as the current schema of its table and returns that schema. */
    public TableSchema register(Relation relation) {
        TableId table = relation.tableId();
        List<ColumnSchema> columns = relation.columns().stream()
                .map(column -> new ColumnSchema(column.name(), column.typeOid(), column.typeModifier(), column.key()))
                .toList();
        TableSchema latest = latestByTable.get(table);
        TableSchema schema = latest != null && latest.columns().equals(columns)
                ? latest
                : new TableSchema(table, latest == null ? 1 : latest.version() + 1, columns);
        latestByTable.put(table, schema);
        byOid.put(relation.oid(), schema);
        return schema;
    }

    /** The latest schema of {@code table}; empty if no {@code Relation} named it yet. */
    public Optional<TableSchema> latest(TableId table) {
        return Optional.ofNullable(latestByTable.get(table));
    }

    /**
     * The current schema of the table with OID {@code relationOid}.
     *
     * @throws IllegalStateException if no {@code Relation} announced that OID; a conforming server
     *     always sends it before the table's first change
     */
    public TableSchema schema(long relationOid) {
        TableSchema schema = byOid.get(relationOid);
        if (schema == null) {
            throw new IllegalStateException("Change for relation " + relationOid + " before its Relation message");
        }
        return schema;
    }
}
