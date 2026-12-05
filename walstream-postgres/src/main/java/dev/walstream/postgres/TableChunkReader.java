package dev.walstream.postgres;

import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

/**
 * The database side of an on-demand snapshot of one table (ADR-0011): writes the watermarks that
 * place each chunk in the stream, and reads the table in primary-key chunks while the stream goes
 * on.
 *
 * <p>Each chunk is read in its own {@code REPEATABLE READ} transaction that locks the table
 * against schema changes ({@code ACCESS SHARE}, waiting at most 10 s), describes it and reads the
 * next rows by key, as text, with row security off and only {@code pg_catalog} on the search path,
 * like {@link InitialSnapshot}. The snapshot it was read in comes with it.
 *
 * <p>One connection, opened by {@link #open}, whose queries time out after a minute. Not
 * thread-safe, except {@link #abort()}.
 */
public final class TableChunkReader implements AutoCloseable {

    /** The prefix of every watermark message. */
    public static final String WATERMARK_PREFIX = "walstream.snapshot";

    // pgoutput streams logical messages, the watermarks, since PostgreSQL 14.
    private static final int MESSAGES_MIN_VERSION = 14;
    // Well above the lock timeout and one chunk's read; a dead network fails the snapshot.
    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(60);
    // The snapshot is taken as the statement starts, before the message is written.
    private static final String EMIT = "SELECT pg_current_snapshot()::text, pg_logical_emit_message(true, ?, ?)";
    // Must be the first statement after the lock: it takes the transaction's snapshot.
    private static final String CURRENT_SNAPSHOT = "SELECT pg_current_snapshot()::text";
    // The replica identity, and the primary key's columns in key order with the operator class
    // that orders each (no row for a table without one): whether it is in pg_catalog, whether an
    // extension installed it, its btree operators less (1), equal (3) and greater (5), and the type they compare, with its kind ('p' for a pseudotype such as anyenum).
    private static final String KEY = """
            SELECT c.relreplident, a.attname, oc.opcname, oc.opcnamespace = 'pg_catalog'::regnamespace,
                   EXISTS (SELECT FROM pg_depend d WHERE d.classid = 'pg_opclass'::regclass
                           AND d.objid = oc.oid AND d.deptype = 'e'),
                   operators.schemas, operators.names, tn.nspname, t.typname, t.typtype
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
            LEFT JOIN LATERAL generate_series(0, i.indnkeyatts - 1) AS k(position) ON true
            LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[k.position]
            LEFT JOIN pg_opclass oc ON oc.oid = i.indclass[k.position]
            LEFT JOIN pg_type t ON t.oid = oc.opcintype
            LEFT JOIN pg_namespace tn ON tn.oid = t.typnamespace
            LEFT JOIN LATERAL (
                SELECT array_agg(opn.nspname ORDER BY ao.amopstrategy), array_agg(o.oprname ORDER BY ao.amopstrategy)
                FROM pg_amop ao
                JOIN pg_operator o ON o.oid = ao.amopopr
                JOIN pg_namespace opn ON opn.oid = o.oprnamespace
                WHERE ao.amopfamily = oc.opcfamily AND ao.amoplefttype = oc.opcintype
                  AND ao.amoprighttype = oc.opcintype AND ao.amopstrategy IN (1, 3, 5)
            ) AS operators(schemas, names) ON true
            WHERE n.nspname = ? AND c.relname = ?
            ORDER BY k.position
            """;
    // A partition of the table whose changes may not carry the primary key.
    private static final String PARTITION_IDENTITY = """
            SELECT t.relid::regclass::text, c.relreplident
            FROM pg_class root
            JOIN pg_namespace n ON n.oid = root.relnamespace
            CROSS JOIN LATERAL pg_partition_tree(root.oid) AS t
            JOIN pg_class c ON c.oid = t.relid
            WHERE n.nspname = ? AND root.relname = ? AND c.relreplident NOT IN ('d', 'f')
            LIMIT 1
            """;

    private final SourceConfig config;
    private final Connection connection;
    private final PublishedTables.Table table;
    private final Key key;

    /**
     * The primary key, and how the chunk queries compare and order it.
     *
     * @param columns its columns, in key order
     * @param operators empty when every column's operator class is in {@code pg_catalog}: the
     *     queries then compare the key as a row, by operators resolved by name with only
     *     {@code pg_catalog} on the search path. Otherwise, one per column, the operators of its
     *     class, written schema-qualified, with the type an extension's class ({@code citext})
     *     compares, which both sides are cast to
     */
    record Key(List<String> columns, List<KeyOperators> operators) {

        Key {
            columns = List.copyOf(columns);
            operators = List.copyOf(operators);
            if (!operators.isEmpty() && operators.size() != columns.size()) {
                throw new IllegalArgumentException("One set of operators per key column");
            }
        }

        static Key byName(List<String> columns) {
            return new Key(columns, List.of());
        }

        /**
         * The queries that together read the rows after a key, in the order they run, each named by
         * the column it compares with "greater than", all before it being equal. A key compared as
         * a row needs one, by its last column. One compared column by column needs one per column,
         * deepest first: a single query with an OR of them could only start its index scan at the
         * first column's value, and would read again every row of that value already read.
         */
        List<Integer> branches() {
            int last = columns.size() - 1;
            if (operators.isEmpty()) {
                return List.of(last);
            }
            return IntStream.rangeClosed(0, last).mapToObj(i -> last - i).toList();
        }
    }

    /**
     * A key column's btree operators, each as {@code OPERATOR(schema.name)}, and for an
     * extension's class the type they compare, as {@code schema.name}.
     *
     * <p>Both sides of an extension's comparison are cast to that type, so PostgreSQL resolves each
     * operator by an exact match of both argument types in its schema, which only the operator
     * class's own operator has: an operator of the same name someone else creates there, for a
     * domain or for {@code text}, say, is never chosen, even by the owner of the schema. A class in
     * {@code pg_catalog} needs no cast, as only a superuser can add operators there, and could not
     * take one: its type may be a pseudotype ({@code anyenum}, {@code anyarray}) that no value is.
     *
     * @param less strategy 1
     * @param equal strategy 3
     * @param greater strategy 5
     * @param type the type the operators compare on both sides; empty for a class in
     *     {@code pg_catalog}
     */
    record KeyOperators(String less, String equal, String greater, Optional<String> type) {

        // The characters PostgreSQL allows in an operator's name.
        private static final Pattern NAME = Pattern.compile("[-+*/<>=~!@#%^&|`?]{1,63}");

        KeyOperators {
            Objects.requireNonNull(type, "type");
        }

        /** The operators of an extension's class, both sides cast to {@code typeSchema.typeName}. */
        static KeyOperators of(List<String> schemas, List<String> names, String typeSchema, String typeName) {
            Objects.requireNonNull(typeSchema, "typeSchema");
            Objects.requireNonNull(typeName, "typeName");
            StringBuilder type = Identifiers.appendQuoted(new StringBuilder(), typeSchema).append('.');
            return of(schemas, names, Optional.of(Identifiers.appendQuoted(type, typeName).toString()));
        }

        /** The operators of a class in {@code pg_catalog}, used without a cast. */
        static KeyOperators inCatalog(List<String> schemas, List<String> names) {
            return of(schemas, names, Optional.empty());
        }

        private static KeyOperators of(List<String> schemas, List<String> names, Optional<String> type) {
            if (schemas.size() != 3 || names.size() != 3) {
                throw new IllegalArgumentException("Three btree operators (<, =, >) expected, got " + names);
            }
            return new KeyOperators(operator(schemas.get(0), names.get(0)), operator(schemas.get(1), names.get(1)),
                    operator(schemas.get(2), names.get(2)), type);
        }

        private static String operator(String schema, String name) {
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("Not an operator name: " + name);
            }
            StringBuilder sql = new StringBuilder("OPERATOR(");
            return Identifiers.appendQuoted(sql, schema).append('.').append(name).append(')').toString();
        }
    }

    /**
     * The rows of one chunk.
     *
     * @param schema the table's columns as described in the chunk's snapshot
     * @param snapshot that snapshot, as {@code pg_current_snapshot()} writes it
     * @param rows the rows, in key order, one text value per column ({@code null} for SQL
     *     {@code NULL})
     * @param lastKey the key of the last row, as text, to read the next chunk after; empty when
     *     there are no rows
     */
    public record Chunk(TableSchema schema, String snapshot, List<List<String>> rows, Optional<List<String>> lastKey) {

        public Chunk {
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(snapshot, "snapshot");
            rows = List.copyOf(rows);
            Objects.requireNonNull(lastKey, "lastKey");
        }
    }

    private TableChunkReader(SourceConfig config, Connection connection, PublishedTables.Table table,
            Key key) {
        this.config = config;
        this.connection = connection;
        this.table = table;
        this.key = key;
    }

    /**
     * Connects and checks that {@code table} can be read in chunks: PostgreSQL 14 or later, a
     * table the publication publishes (only the rows its row filter accepts are read), a primary
     * key whose columns it sends and whose order is defined in {@code pg_catalog} or by an
     * extension ({@code citext}), and replica identity {@code DEFAULT} or {@code FULL} on it and
     * every partition, so that every change carries the key.
     *
     * @throws ReplicationSetupException if any of that does not hold
     */
    public static TableChunkReader open(SourceConfig config, TableId table) throws SQLException {
        Objects.requireNonNull(table, "table");
        Connection connection = PgjdbcConnectionFactory.openTextOnly(config, QUERY_TIMEOUT);
        try {
            if (connection.getMetaData().getDatabaseMajorVersion() < MESSAGES_MIN_VERSION) {
                throw new ReplicationSetupException("Snapshotting a table while streaming needs PostgreSQL "
                        + MESSAGES_MIN_VERSION + " or later, whose stream carries the watermarks");
            }
            connection.setAutoCommit(false);
            PublishedTables.Table published = PublishedTables.find(connection, config.publication(), table)
                    .orElseThrow(() -> new ReplicationSetupException("Publication " + config.publication()
                            + " does not publish table " + table));
            Key key = primaryKey(connection, table);
            requireKeyInEveryPartition(connection, table);
            List<String> sent = PublishedTables.describe(connection, published).schema().columns().stream()
                    .map(ColumnSchema::name).toList();
            connection.commit();
            if (!sent.containsAll(key.columns())) {
                throw new ReplicationSetupException("Publication " + config.publication() + " leaves out primary key"
                        + " columns of table " + table + ", so its chunks cannot be matched with the stream");
            }
            return new TableChunkReader(config, connection, published, key);
        } catch (SQLException | RuntimeException e) {
            closeAfter(connection, e);
            throw e;
        }
    }

    /** The table's primary-key columns, in key order. */
    public List<String> keyColumns() {
        return key.columns();
    }

    /**
     * Writes a watermark to the WAL in a transaction of its own: a transactional logical message
     * with prefix {@value #WATERMARK_PREFIX}, so it reaches the stream as one transaction.
     *
     * @return the snapshot the watermark's transaction ran in, as {@code pg_current_snapshot()}
     *     writes it: any snapshot taken later sees at least what it saw
     */
    public String writeWatermark(String content) throws SQLException {
        Objects.requireNonNull(content, "content");
        // Commits as it runs: one round trip. Nothing is open between chunks to commit with it.
        connection.setAutoCommit(true);
        try (PreparedStatement statement = connection.prepareStatement(EMIT)) {
            statement.setString(1, WATERMARK_PREFIX);
            statement.setString(2, content);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getString(1);
            }
        } finally {
            connection.setAutoCommit(false);
        }
    }

    /**
     * Reads the next chunk: at most {@code limit} rows whose key comes after {@code afterKey}, in
     * key order.
     *
     * @param afterKey the last key of the previous chunk, as text; empty for the first chunk
     * @throws ReplicationSetupException if the primary key changed since {@link #open}, a schema
     *     change held the table for more than 10 s, or it was truncated or rewritten meanwhile
     */
    public Chunk read(Optional<List<String>> afterKey, int limit) throws SQLException {
        if (limit < 1) {
            throw new IllegalArgumentException("A chunk holds at least 1 row, got " + limit);
        }
        afterKey.ifPresent(key -> {
            if (key.size() != this.key.columns().size()) {
                throw new IllegalArgumentException("The key has " + this.key.columns().size() + " columns, got "
                        + key.size());
            }
        });
        try {
            beginChunk();
            String snapshot = currentSnapshot();
            if (!primaryKey(connection, table.id()).equals(key)) {
                throw new ReplicationSetupException("The primary key of table " + table.id()
                        + " changed during its snapshot; request it again");
            }
            PublishedTables.Readable readable = PublishedTables.describe(connection, table);
            List<List<String>> rows = select(readable, afterKey, limit);
            connection.commit();
            return new Chunk(readable.schema(), snapshot, rows, lastKey(readable.schema(), rows));
        } catch (SQLException | RuntimeException e) {
            rollbackAfter(e);
            throw e;
        }
    }

    /** Ends the connection now, from any thread: a call in progress fails. */
    public void abort() throws SQLException {
        connection.abort(Runnable::run);
    }

    /** Closes the connection. */
    @Override
    public void close() throws SQLException {
        connection.close();
    }

    /**
     * The query of one chunk: the columns as text (no cast, each type's output function, as
     * pgoutput sends them), only this table's rows unless it is partitioned, after the previous
     * chunk's key if there is one, in key order. Its parameters are the key's values, if any, then
     * the limit.
     */
    static String chunkQuery(TableId table, List<String> columns, List<String> keyColumns, boolean partitioned,
            boolean afterKey) {
        return chunkQuery(table, columns, Key.byName(keyColumns), partitioned,
                afterKey ? Optional.of(keyColumns.size() - 1) : Optional.empty(), Optional.empty());
    }

    /**
     * As {@link #chunkQuery(TableId, List, List, boolean, boolean)}, comparing and ordering the
     * key as {@code key} says, and reading only the rows that {@code rowFilter}, the publication's
     * filter for the table, accepts.
     *
     * @param branch empty for the first chunk; otherwise one of {@link Key#branches()}: the query
     *     then reads the rows whose key columns before it equal the previous key's, and whose
     *     column {@code branch} is greater. Its parameters are the previous key's first
     *     {@code branch + 1} values, then the limit
     */
    static String chunkQuery(TableId table, List<String> columns, Key key, boolean partitioned,
            Optional<Integer> branch, Optional<String> rowFilter) {
        StringBuilder sql = new StringBuilder("SELECT ");
        appendList(sql, columns);
        Identifiers.appendTable(sql.append(partitioned ? " FROM " : " FROM ONLY "), table);
        rowFilter.ifPresent(filter -> sql.append(" WHERE (").append(filter).append(')'));
        if (branch.isPresent()) {
            if (!key.branches().contains(branch.get())) {
                throw new IllegalArgumentException("Not a branch of this key: " + branch.get());
            }
            sql.append(rowFilter.isPresent() ? " AND " : " WHERE ");
            appendAfter(sql, key, branch.get());
        }
        sql.append(" ORDER BY ");
        for (int i = 0; i < key.columns().size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            appendColumn(sql, key, i);
            if (!key.operators().isEmpty()) {
                sql.append(" USING ").append(key.operators().get(i).less());
            }
        }
        return sql.append(" LIMIT ?").toString();
    }

    // The rows after the previous chunk's key in one branch (see Key.branches): a row comparison,
    // or spelled out column by column with each column's own operators, which a row comparison
    // cannot take. Either way the index scan starts right after the previous key.
    private static void appendAfter(StringBuilder sql, Key key, int branch) {
        List<String> columns = key.columns();
        if (key.operators().isEmpty()) {
            appendList(sql.append('('), columns);
            sql.append(") > (");
            for (int i = 0; i < columns.size(); i++) {
                sql.append(i > 0 ? ", ?" : "?");
            }
            sql.append(')');
            return;
        }
        for (int i = 0; i < branch; i++) {
            appendComparison(sql, key, i, key.operators().get(i).equal());
            sql.append(" AND ");
        }
        appendComparison(sql, key, branch, key.operators().get(branch).greater());
    }

    // "column OPERATOR(schema.op) ?", both sides cast to the operators' type if they have one
    // (see KeyOperators).
    private static void appendComparison(StringBuilder sql, Key key, int column, String operator) {
        appendColumn(sql, key, column);
        sql.append(' ').append(operator).append(" ?");
        key.operators().get(column).type().ifPresent(type -> sql.append("::").append(type));
    }

    // A key column, cast to its operators' type when it has one. A cast to the column's own type
    // adds nothing to the query, and one from a domain to its base type still uses the index.
    private static void appendColumn(StringBuilder sql, Key key, int column) {
        Identifiers.appendQuoted(sql, key.columns().get(column));
        if (!key.operators().isEmpty()) {
            key.operators().get(column).type().ifPresent(type -> sql.append("::").append(type));
        }
    }

    // Isolation and lock for this chunk's transaction in one round trip; none of it takes a
    // snapshot. The connection already runs with row security off and pg_catalog alone on the
    // search path; repeated here so this transaction never depends on it.
    private void beginChunk() throws SQLException {
        String sql = """
                SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
                SET LOCAL row_security = off;
                SET LOCAL search_path = pg_catalog, pg_temp;
                """ + SnapshotLocks.setLockTimeout() + ";\n" + SnapshotLocks.lockStatement(List.of(table.id()));
        SnapshotLocks.execute(connection, sql, "table " + table.id(), "so its snapshot stopped; request it again");
    }

    private String currentSnapshot() throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(CURRENT_SNAPSHOT)) {
            result.next();
            return result.getString(1);
        }
    }

    // The branches run in the chunk's snapshot, each reading rows after all of the previous one's,
    // until the chunk is full.
    private List<List<String>> select(PublishedTables.Readable readable, Optional<List<String>> afterKey, int limit)
            throws SQLException {
        List<String> columns = readable.schema().columns().stream().map(ColumnSchema::name).toList();
        if (afterKey.isEmpty()) {
            return select(readable, columns, Optional.empty(), List.of(), limit);
        }
        List<List<String>> rows = new ArrayList<>();
        for (int branch : key.branches()) {
            rows.addAll(select(readable, columns, Optional.of(branch), afterKey.get().subList(0, branch + 1),
                    limit - rows.size()));
            if (rows.size() == limit) {
                break;
            }
        }
        return rows;
    }

    private List<List<String>> select(PublishedTables.Readable readable, List<String> columns,
            Optional<Integer> branch, List<String> keyValues, int limit) throws SQLException {
        String sql = chunkQuery(table.id(), columns, key, readable.partitioned(), branch, readable.rowFilter());
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            int parameter = 1;
            for (String keyValue : keyValues) {
                // Of no declared type, so the server parses it as the key column's type, or as the
                // type it is cast to.
                statement.setObject(parameter++, keyValue, Types.OTHER);
            }
            statement.setInt(parameter, limit);
            List<List<String>> rows = new ArrayList<>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String[] values = new String[columns.size()];
                    for (int i = 0; i < values.length; i++) {
                        values[i] = result.getString(i + 1);
                    }
                    rows.add(Arrays.asList(values));
                }
            }
            return rows;
        }
    }

    private Optional<List<String>> lastKey(TableSchema schema, List<List<String>> rows) {
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        List<String> names = schema.columns().stream().map(ColumnSchema::name).toList();
        List<String> last = rows.getLast();
        List<String> key = new ArrayList<>(this.key.columns().size());
        for (String column : this.key.columns()) {
            int index = names.indexOf(column);
            if (index < 0) {
                throw new ReplicationSetupException("Publication " + config.publication()
                        + " no longer sends primary key column " + column + " of table " + table.id());
            }
            key.add(last.get(index));
        }
        return Optional.of(key);
    }

    private static StringBuilder appendList(StringBuilder sql, List<String> names) {
        for (int i = 0; i < names.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            Identifiers.appendQuoted(sql, names.get(i));
        }
        return sql;
    }

    // Refuses a table whose changes may not carry its primary key, that has none, or whose key the
    // chunk queries cannot follow in order.
    private static Key primaryKey(Connection connection, TableId table) throws SQLException {
        String identity = null;
        List<String> key = new ArrayList<>();
        List<KeyOperators> operators = new ArrayList<>();
        boolean byName = true;
        try (PreparedStatement statement = connection.prepareStatement(KEY)) {
            statement.setString(1, table.schema());
            statement.setString(2, table.name());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    identity = result.getString(1);
                    String column = result.getString(2);
                    if (column == null) {
                        continue;
                    }
                    // With only pg_catalog on the search path, "(key) > (...)" would compare with
                    // another type's operator than the one the index orders by, and skip rows: an
                    // extension's class is compared by its own operators. Any other class's
                    // operators could run code anyone wrote, with WalStream's privileges.
                    boolean inCatalog = result.getBoolean(4);
                    if (!inCatalog && !result.getBoolean(5)) {
                        throw new ReplicationSetupException("Primary key column " + column + " of table " + table
                                + " is ordered by operator class " + result.getString(3)
                                + ", which is neither in pg_catalog nor installed by an extension, so its"
                                + " operators are not trusted to read it in key order");
                    }
                    byName &= inCatalog;
                    operators.add(keyOperators(table, column, inCatalog, result.getArray(6), result.getArray(7),
                            result.getString(8), result.getString(9), result.getString(10)));
                    key.add(column);
                }
            }
        }
        if (identity == null) {
            throw new ReplicationSetupException("Table " + table + " does not exist");
        }
        if (key.isEmpty()) {
            throw new ReplicationSetupException("Table " + table + " has no primary key to read it in chunks by");
        }
        if (!identity.equals("d") && !identity.equals("f")) {
            throw new ReplicationSetupException("Table " + table + " has " + replicaIdentity(identity)
                    + ", so its deletes may not carry the primary key; use DEFAULT or FULL");
        }
        return byName ? Key.byName(key) : new Key(key, operators);
    }

    private static KeyOperators keyOperators(TableId table, String column, boolean inCatalog, Array schemas,
            Array names, String typeSchema, String typeName, String typeKind) throws SQLException {
        if (schemas == null || names == null || typeSchema == null || typeName == null) {
            throw new ReplicationSetupException("Primary key column " + column + " of table " + table
                    + " has an operator class without btree operators to order it by");
        }
        try {
            List<String> schemaList = Arrays.asList((String[]) schemas.getArray());
            List<String> nameList = Arrays.asList((String[]) names.getArray());
            if (inCatalog) {
                return KeyOperators.inCatalog(schemaList, nameList);
            }
            if ("p".equals(typeKind)) {
                // No value can be cast to a pseudotype, and without the cast its operators would
                // not be the only candidates (see KeyOperators).
                throw new ReplicationSetupException("Primary key column " + column + " of table " + table
                        + " is ordered by an extension's operator class for any type (" + typeName
                        + "), whose operators cannot be told apart from others of the same name");
            }
            return KeyOperators.of(schemaList, nameList, typeSchema, typeName);
        } catch (IllegalArgumentException e) {
            throw new ReplicationSetupException("Primary key column " + column + " of table " + table
                    + " cannot be ordered by its operator class: " + e.getMessage(), e);
        } finally {
            schemas.free();
            names.free();
        }
    }

    // A partition's own replica identity decides what its changes carry, even published through
    // the root.
    private static void requireKeyInEveryPartition(Connection connection, TableId table) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PARTITION_IDENTITY)) {
            statement.setString(1, table.schema());
            statement.setString(2, table.name());
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    throw new ReplicationSetupException("Partition " + result.getString(1) + " of table " + table
                            + " has " + replicaIdentity(result.getString(2))
                            + ", so its deletes may not carry the primary key; use DEFAULT or FULL");
                }
            }
        }
    }

    private static String replicaIdentity(String code) {
        return "REPLICA IDENTITY " + (code.equals("n") ? "NOTHING" : "USING INDEX");
    }

    private void rollbackAfter(Exception failure) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
    }

    private static void closeAfter(Connection connection, Exception failure) {
        try {
            connection.close();
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
    }
}
