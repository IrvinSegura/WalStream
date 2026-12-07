package dev.walstream.it;

import dev.walstream.core.Lsn;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.testkit.LogicalPostgresContainer;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import org.testcontainers.containers.Network;

/** One container for the whole test run; each test uses its own tables, slot and publication. */
final class PostgresFixture {

    /**
     * The environment variable that holds the container's password. The CLI reads passwords only
     * from the environment, and a test cannot set one, so the Gradle test task does.
     */
    static final String PASSWORD_ENV = "WALSTREAM_IT_PASSWORD";

    /** The Docker network other containers (Toxiproxy) reach PostgreSQL on, as {@link #NETWORK_ALIAS}. */
    static final Network NETWORK = Network.newNetwork();
    static final String NETWORK_ALIAS = "postgres";
    static final int CONTAINER_PORT = 5432;

    static final LogicalPostgresContainer POSTGRES = new LogicalPostgresContainer();

    static {
        String password = System.getenv(PASSWORD_ENV);
        if (password == null || password.isEmpty()) {
            throw new IllegalStateException(PASSWORD_ENV + " is not set; run the tests through Gradle");
        }
        POSTGRES.withPassword(password).withNetwork(NETWORK).withNetworkAliases(NETWORK_ALIAS);
        POSTGRES.start();
    }

    private PostgresFixture() {}

    static Connection connect() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    static void execute(String... statements) throws SQLException {
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    static SourceConfig config(String slot, String publication) {
        return new SourceConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword(), slot, publication);
    }

    /**
     * Like {@link #config(String, String)}, with server settings for the session, such as
     * {@code -c wal_sender_timeout=2s}.
     */
    static SourceConfig config(String slot, String publication, String serverOptions) {
        return new SourceConfig(jdbcUrl(serverOptions), POSTGRES.getUsername(), POSTGRES.getPassword(), slot,
                publication);
    }

    /** The container's JDBC URL with server settings for the session. */
    static String jdbcUrl(String serverOptions) {
        String url = POSTGRES.getJdbcUrl();
        return url + (url.contains("?") ? "&" : "?") + "options="
                + URLEncoder.encode(serverOptions, StandardCharsets.UTF_8);
    }

    /**
     * Creates {@code table} with {@code columns}, a publication of it and a slot, which starts
     * after everything done so far.
     */
    static void publishedTable(String table, String columns, String publication, String slot) throws SQLException {
        execute("CREATE TABLE " + table + " (" + columns + ")",
                "CREATE PUBLICATION " + publication + " FOR TABLE " + table);
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot(slot);
        }
    }

    /** The slot's {@code confirmed_flush_lsn}: where the next run resumes. */
    static Lsn confirmedFlush(String slot) throws SQLException {
        try (Connection connection = connect()) {
            return new SlotManager(connection).findSlot(slot).orElseThrow().confirmedFlushLsn();
        }
    }

    /** Whether a connection is streaming from the slot right now. */
    static boolean slotActive(String slot) throws SQLException {
        try (Connection connection = connect()) {
            return new SlotManager(connection).findSlot(slot).orElseThrow().active();
        }
    }
}
