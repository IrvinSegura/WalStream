package dev.walstream.postgres;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Properties;
import org.postgresql.PGProperty;

/**
 * Opens the connections WalStream makes through pgjdbc:
 *
 * <ul>
 *   <li>{@link #openRegular}: pinned, for catalog, slot and publication queries;
 *   <li>{@link #openPeriodic}: pinned, with timeouts, for short periodic queries;
 *   <li>{@link #openTextOnly}: pinned, row security off, text results, for the snapshots' reads;
 *   <li>{@link #openReplication}: the replication protocol, to stream from a slot.
 * </ul>
 *
 * <p>The pin is a {@code SET} sent right after connecting, before any other query: it names no
 * function or operator, so it runs the same on any search path, and as a session setting it wins
 * over whatever the JDBC URL asks for ({@code options}, {@code currentSchema}), which a startup
 * option would not.
 *
 * <p>TLS follows the JDBC URL ({@code sslmode=verify-full} for a remote server).
 */
public final class PgjdbcConnectionFactory {

    private static final String APPLICATION_NAME = "walstream";
    // wal_status and max_slot_wal_keep_size, used by SlotManager, exist since PostgreSQL 13.
    private static final String MIN_SERVER_VERSION = "13";

    private static final int PERIODIC_TIMEOUT_SECONDS = 30;
    // Pins name resolution to pg_catalog, so an operator or function another user planted on the
    // search path cannot run as WalStream's role (CVE-2018-1058).
    private static final String PIN_SEARCH_PATH = "SET search_path = pg_catalog, pg_temp";
    // The snapshots read tables without running their owners' row security policies.
    private static final String ROW_SECURITY_OFF = "SET row_security = off";

    private PgjdbcConnectionFactory() {}

    /**
     * A regular connection whose search path is only {@code pg_catalog}, from its first query: for
     * catalog, slot and publication queries. The user's tables must be named with their schema,
     * as {@link Identifiers} quotes them.
     */
    public static Connection openRegular(SourceConfig config) throws SQLException {
        return pinned(DriverManager.getConnection(config.jdbcUrl(), baseProperties(config)), PIN_SEARCH_PATH);
    }

    /**
     * A regular connection for short periodic queries (heartbeats, the slot's lag, the liveness
     * probe), with only {@code pg_catalog} on the search path: connecting and every query time out
     * after {@value #PERIODIC_TIMEOUT_SECONDS} seconds, so a dead network fails a call rather than
     * blocking it until the operating system gives up. Not for the snapshot, whose queries may
     * rightly take longer.
     */
    static Connection openPeriodic(SourceConfig config) throws SQLException {
        return openPeriodic(config, Duration.ofSeconds(PERIODIC_TIMEOUT_SECONDS));
    }

    /** Like {@link #openPeriodic(SourceConfig)}, with this timeout, rounded up to whole seconds. */
    static Connection openPeriodic(SourceConfig config, Duration timeout) throws SQLException {
        return pinned(DriverManager.getConnection(config.jdbcUrl(), withTimeouts(baseProperties(config), timeout)),
                PIN_SEARCH_PATH);
    }

    /**
     * A regular connection for the snapshots to read tables on. Its results always come as text,
     * the output of each type's output function: the same text {@code pgoutput} sends, so rows can
     * be read without casting them. From its first query it runs with only {@code pg_catalog} on
     * the search path and row security off, so no query on it, catalog queries included, runs
     * anything the tables' owners or other users wrote.
     */
    static Connection openTextOnly(SourceConfig config) throws SQLException {
        return pinned(DriverManager.getConnection(config.jdbcUrl(), textOnlyProperties(config)), PIN_SEARCH_PATH,
                ROW_SECURITY_OFF);
    }

    /**
     * Like {@link #openTextOnly(SourceConfig)}, but connecting and every query time out after
     * {@code timeout}, rounded up to whole seconds, so a dead network fails a call rather than
     * blocking it. For the chunks of a table snapshot, whose queries are short.
     */
    static Connection openTextOnly(SourceConfig config, Duration timeout) throws SQLException {
        return pinned(DriverManager.getConnection(config.jdbcUrl(), withTimeouts(textOnlyProperties(config), timeout)),
                PIN_SEARCH_PATH, ROW_SECURITY_OFF);
    }

    /**
     * A logical replication connection ({@code replication=database}), which speaks the
     * replication protocol and can stream from a slot.
     */
    public static Connection openReplication(SourceConfig config) throws SQLException {
        Properties properties = baseProperties(config);
        PGProperty.REPLICATION.set(properties, "database");
        // The replication protocol only supports the simple query protocol.
        PGProperty.PREFER_QUERY_MODE.set(properties, "simple");
        // Lets the operating system notice a dead peer that would otherwise look like an idle stream.
        PGProperty.TCP_KEEP_ALIVE.set(properties, true);
        return DriverManager.getConnection(config.jdbcUrl(), properties);
    }

    // Runs the settings on a fresh connection before anything else, or closes it.
    private static Connection pinned(Connection connection, String... settings) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String setting : settings) {
                statement.execute(setting);
            }
            return connection;
        } catch (SQLException | RuntimeException e) {
            try {
                connection.close();
            } catch (SQLException closing) {
                e.addSuppressed(closing);
            }
            throw e;
        }
    }

    private static Properties textOnlyProperties(SourceConfig config) {
        Properties properties = baseProperties(config);
        PGProperty.BINARY_TRANSFER.set(properties, false);
        return properties;
    }

    private static Properties withTimeouts(Properties properties, Duration timeout) {
        int seconds = Math.clamp(Math.ceilDiv(timeout.toMillis(), 1_000L), 1, Integer.MAX_VALUE);
        PGProperty.CONNECT_TIMEOUT.set(properties, seconds);
        PGProperty.SOCKET_TIMEOUT.set(properties, seconds);
        PGProperty.TCP_KEEP_ALIVE.set(properties, true);
        return properties;
    }

    private static Properties baseProperties(SourceConfig config) {
        Properties properties = new Properties();
        PGProperty.USER.set(properties, config.user());
        PGProperty.PASSWORD.set(properties, config.password());
        PGProperty.APPLICATION_NAME.set(properties, APPLICATION_NAME);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(properties, MIN_SERVER_VERSION);
        return properties;
    }
}
