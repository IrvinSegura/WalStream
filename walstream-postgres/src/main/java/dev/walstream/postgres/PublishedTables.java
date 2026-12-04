package dev.walstream.postgres;

import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * What the snapshots read about a publication from the catalog: its tables, their column lists,
 * and each table's columns as {@code pgoutput} would describe them.
 */
final class PublishedTables {

    // Publication column lists and row filters exist since PostgreSQL 15, as does the new syntax of
    // CREATE_REPLICATION_SLOT.
    static final int FILTERS_MIN_VERSION = 15;
    // publish_generated_columns exists since PostgreSQL 18.
    static final int GENERATED_COLUMNS_MIN_VERSION = 18;

    private static final String PUBLICATION_EXISTS = "SELECT false FROM pg_publication WHERE pubname = ?";
    private static final String PUBLICATION_WITH_GENERATED =
            "SELECT pubgencols = 's' FROM pg_publication WHERE pubname = ?";
    static final String TABLES = """
            SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = ? ORDER BY 1, 2
            """;
    private static final String TABLES_WITH_FILTERS = """
            SELECT schemaname, tablename, attnames, rowfilter
            FROM pg_publication_tables WHERE pubname = ? ORDER BY 1, 2
            """;
    // Read in the snapshot, pg_class shows the table's storage as of the snapshot, while
    // pg_relation_filenode() shows the current one: they differ if a TRUNCATE or a rewriting
    // ALTER TABLE committed since, which the snapshot cannot see through.
    private static final String TABLE = """
            SELECT c.relkind = 'p', c.relfilenode IS DISTINCT FROM coalesce(pg_relation_filenode(c.oid), 0)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ? AND c.relname = ?
            """;
    // The columns pgoutput sends, in its order, flagged as it flags them: every column with
    // REPLICA IDENTITY FULL, the primary key's with DEFAULT, the chosen index's with USING INDEX.
    private static final String COLUMNS = """
            SELECT a.attname, a.atttypid, a.atttypmod, a.attgenerated::text,
                   c.relreplident = 'f' OR coalesce(a.attnum = ANY (i.indkey), false)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid
            LEFT JOIN pg_index i ON i.indrelid = c.oid
                 AND ((c.relreplident = 'd' AND i.indisprimary) OR (c.relreplident = 'i' AND i.indisreplident))
            WHERE n.nspname = ? AND c.relname = ? AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY a.attnum
            """;

    /**
     * A published table.
     *
     * @param columns its column list, if the publication has one for it
     * @param rowFilter its row filter, a SQL expression of its columns, if the publication has one
     *     for it: the snapshots read only the rows it accepts, as the stream sends only those
     * @param generatedColumns whether the publication sends stored generated columns
     *     ({@code publish_generated_columns = stored}, PostgreSQL 18)
     */
    record Table(TableId id, Optional<Set<String>> columns, Optional<String> rowFilter, boolean generatedColumns) {}

    /**
     * A table ready to be read.
     *
     * @param partitioned whether it is a partitioned table, whose rows live in its partitions
     * @param rowFilter the condition its rows must meet, if the publication filters them
     */
    record Readable(TableSchema schema, boolean partitioned, Optional<String> rowFilter) {}

    private PublishedTables() {}

    static boolean filtersSupported(Connection connection) throws SQLException {
        return connection.getMetaData().getDatabaseMajorVersion() >= FILTERS_MIN_VERSION;
    }

    /**
     * The tables {@code publication} publishes.
     *
     * @throws ReplicationSetupException if it does not exist
     */
    static List<Table> list(Connection connection, String publication) throws SQLException {
        return list(connection, publication, table -> true);
    }

    /**
     * {@code table}, if {@code publication} publishes it.
     *
     * @throws ReplicationSetupException if the publication does not exist
     */
    static Optional<Table> find(Connection connection, String publication, TableId table) throws SQLException {
        return list(connection, publication, table::equals).stream().findFirst();
    }

    // The published tables that `wanted` accepts.
    private static List<Table> list(Connection connection, String publication, Predicate<TableId> wanted)
            throws SQLException {
        boolean generatedColumns;
        boolean generatedSupported =
                connection.getMetaData().getDatabaseMajorVersion() >= GENERATED_COLUMNS_MIN_VERSION;
        try (PreparedStatement statement = connection.prepareStatement(
                generatedSupported ? PUBLICATION_WITH_GENERATED : PUBLICATION_EXISTS)) {
            statement.setString(1, publication);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new ReplicationSetupException("Publication " + publication
                            + " does not exist; run `walstream init` first");
                }
                generatedColumns = result.getBoolean(1);
            }
        }
        boolean filters = filtersSupported(connection);
        List<Table> tables = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(filters ? TABLES_WITH_FILTERS : TABLES)) {
            statement.setString(1, publication);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    TableId table = new TableId(result.getString(1), result.getString(2));
                    if (!wanted.test(table)) {
                        continue;
                    }
                    // pg_get_expr's text. PostgreSQL allows only columns and built-in immutable
                    // functions and operators in a row filter, so reading it runs nobody's code.
                    Optional<String> rowFilter = filters ? Optional.ofNullable(result.getString(4)) : Optional.empty();
                    tables.add(new Table(table, filters ? columnList(result.getArray(3)) : Optional.empty(), rowFilter,
                            generatedColumns));
                }
            }
        }
        return tables;
    }

    /**
     * The table's columns as pgoutput's {@code Relation} message would list them. Call it in the
     * snapshot, once the table is locked.
     *
     * @throws ReplicationSetupException if the table was emptied or rewritten after the snapshot was
     *     taken, or has no column to read
     */
    static Readable describe(Connection snapshot, Table table) throws SQLException {
        boolean partitioned;
        try (PreparedStatement statement = snapshot.prepareStatement(TABLE)) {
            statement.setString(1, table.id().schema());
            statement.setString(2, table.id().name());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new ReplicationSetupException("Table " + table.id() + " disappeared during the snapshot");
                }
                partitioned = result.getBoolean(1);
                if (result.getBoolean(2)) {
                    throw new ReplicationSetupException("Table " + table.id() + " was truncated or rewritten"
                            + " while the initial snapshot was starting, so the snapshot cannot see its rows;"
                            + " run again");
                }
            }
        }
        List<ColumnSchema> columns = new ArrayList<>();
        try (PreparedStatement statement = snapshot.prepareStatement(COLUMNS)) {
            statement.setString(1, table.id().schema());
            statement.setString(2, table.id().name());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String name = result.getString(1);
                    if (sent(table, name, result.getString(4))) {
                        columns.add(new ColumnSchema(name, result.getLong(2), result.getInt(3), result.getBoolean(5)));
                    }
                }
            }
        }
        if (columns.isEmpty()) {
            throw new ReplicationSetupException("Table " + table.id() + " has no column to snapshot");
        }
        return new Readable(new TableSchema(table.id(), 1, columns), partitioned, table.rowFilter());
    }

    // As pgoutput decides: a column list sends what it lists, stored generated columns included
    // (PostgreSQL 18); without one, every column that is not generated, and the stored generated
    // ones if the publication says so. Virtual generated columns are never sent.
    static boolean sent(Table table, String column, String generated) {
        boolean virtual = "v".equals(generated);
        boolean stored = "s".equals(generated);
        if (table.columns().isPresent()) {
            return !virtual && table.columns().get().contains(column);
        }
        return !virtual && (!stored || table.generatedColumns());
    }

    private static Optional<Set<String>> columnList(Array names) throws SQLException {
        if (names == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(new HashSet<>(Arrays.asList((String[]) names.getArray())));
        } finally {
            names.free();
        }
    }
}
