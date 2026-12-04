package dev.walstream.postgres;

import dev.walstream.core.schema.TableId;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Reads and creates publications, and checks that tables can be published. */
public final class PublicationManager {

    // relreplident: d = primary key (default), i = chosen index, f = full row, n = nothing.
    private static final String TABLE_REPLICA_IDENTITY = """
            SELECT c.relreplident::text,
                   EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary),
                   EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ? AND c.relname = ? AND c.relkind IN ('r', 'p')
            """;

    private final Connection connection;

    public PublicationManager(Connection connection) {
        this.connection = Objects.requireNonNull(connection, "connection");
    }

    /** The publication named {@code publication}, if it exists in this database. */
    public Optional<PublicationInfo> findPublication(String publication) throws SQLException {
        boolean allTables;
        try (PreparedStatement statement =
                connection.prepareStatement("SELECT puballtables FROM pg_publication WHERE pubname = ?")) {
            statement.setString(1, publication);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                allTables = rows.getBoolean(1);
            }
        }
        Set<TableId> tables = new HashSet<>();
        try (PreparedStatement statement = connection.prepareStatement(
                PublishedTables.TABLES)) {
            statement.setString(1, publication);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    tables.add(new TableId(rows.getString(1), rows.getString(2)));
                }
            }
        }
        return Optional.of(new PublicationInfo(publication, allTables, tables));
    }

    /**
     * Creates a publication for {@code tables}. Needs to own the tables (or be a superuser).
     *
     * <p>Check the tables with {@link #checkTables} first: a table without a replica identity
     * makes PostgreSQL reject its updates and deletes once it is published.
     */
    public void createPublication(String publication, List<TableId> tables) throws SQLException {
        if (tables.isEmpty()) {
            throw new IllegalArgumentException("A publication needs at least one table");
        }
        // DDL takes no bind parameters, so every name is quoted.
        StringBuilder sql = new StringBuilder("CREATE PUBLICATION ");
        Identifiers.appendQuoted(sql, publication).append(" FOR TABLE ");
        for (int i = 0; i < tables.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            Identifiers.appendQuoted(sql, tables.get(i).schema()).append('.');
            Identifiers.appendQuoted(sql, tables.get(i).name());
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql.toString());
        }
    }

    /** Whether each table exists and has a replica identity that lets it be published. */
    public Map<TableId, TableStatus> checkTables(List<TableId> tables) throws SQLException {
        Map<TableId, TableStatus> statuses = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(TABLE_REPLICA_IDENTITY)) {
            for (TableId table : tables) {
                statement.setString(1, table.schema());
                statement.setString(2, table.name());
                try (ResultSet rows = statement.executeQuery()) {
                    statuses.put(table, rows.next() ? replicaIdentityStatus(rows) : TableStatus.NOT_FOUND);
                }
            }
        }
        return statuses;
    }

    private static TableStatus replicaIdentityStatus(ResultSet row) throws SQLException {
        boolean usable = switch (row.getString(1)) {
            case "f" -> true;
            case "d" -> row.getBoolean(2);
            case "i" -> row.getBoolean(3);
            case null, default -> false;
        };
        return usable ? TableStatus.READY : TableStatus.NO_REPLICA_IDENTITY;
    }
}
