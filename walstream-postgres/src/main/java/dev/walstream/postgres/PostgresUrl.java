package dev.walstream.postgres;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import org.postgresql.Driver;
import org.postgresql.PGProperty;
import org.postgresql.jdbc.SslMode;
import org.postgresql.util.PSQLException;

/**
 * The rules every PostgreSQL JDBC URL WalStream connects to must follow, the source's and a
 * {@code jdbc} sink's alike, so the two cannot drift apart.
 */
public final class PostgresUrl {

    // pgjdbc's own factory, which checks what sslmode asks for.
    static final String LIBPQ_FACTORY = "org.postgresql.ssl.LibPQFactory";

    private PostgresUrl() {}

    /**
     * Checks that {@code jdbcUrl} is a PostgreSQL URL that pgjdbc can parse, without a password.
     *
     * @throws IllegalArgumentException if it is not; the message never echoes the URL
     */
    public static void requireUsable(String jdbcUrl) {
        parse(jdbcUrl);
    }

    /** The hosts {@code jdbcUrl} names, in order: pgjdbc tries the next one when one is down. */
    public static List<String> hosts(String jdbcUrl) {
        return List.of(PGProperty.PG_HOST.getOrDefault(parse(jdbcUrl)).split(","));
    }

    /** The database {@code jdbcUrl} names, if it names one. */
    public static String database(String jdbcUrl) {
        String name = PGProperty.PG_DBNAME.getOrDefault(parse(jdbcUrl));
        return name == null ? "" : name;
    }

    /** The database the connection opens: the one the URL names, or else the user's own, as PostgreSQL does. */
    static String databaseOrUser(String jdbcUrl, String user) {
        String name = database(jdbcUrl);
        return name.isEmpty() ? user : name;
    }

    /**
     * Whether the connection is encrypted and the server proven to be the one named
     * ({@code sslmode=verify-full}): with any weaker mode, someone on the network path can read
     * what crosses it, and the password, or pose as the server. Not with an {@code sslfactory}
     * other than pgjdbc's own, nor any {@code sslhostnameverifier}: either can skip the checks
     * that {@code verify-full} asks for ({@code NonValidatingFactory} accepts any certificate).
     * The mode is read as pgjdbc reads it, so {@code ssl=true} without {@code sslmode} counts, as
     * the driver treats it as {@code verify-full}.
     */
    public static boolean verifiesServer(String jdbcUrl) {
        Properties properties = parse(jdbcUrl);
        String hostnameVerifier = PGProperty.SSL_HOSTNAME_VERIFIER.getOrDefault(properties);
        return verifyFull(properties) && !customTlsFactory(properties)
                && (hostnameVerifier == null || hostnameVerifier.isEmpty());
    }

    /** Whether the URL sets an {@code sslfactory} other than pgjdbc's own, which may skip its checks. */
    static boolean customTlsFactory(Properties properties) {
        String factory = PGProperty.SSL_FACTORY.getOrDefault(properties);
        return factory != null && !factory.isEmpty() && !factory.equals(LIBPQ_FACTORY);
    }

    private static boolean verifyFull(Properties properties) {
        try {
            return SslMode.of(properties) == SslMode.VERIFY_FULL;
        } catch (PSQLException e) {
            // An sslmode pgjdbc does not know: the connection fails, and verifies nothing.
            return false;
        }
    }

    /** The URL's settings as pgjdbc reads them, so the hand-written client reads them the same way. */
    static Properties properties(String jdbcUrl) {
        return parse(jdbcUrl);
    }

    private static Properties parse(String jdbcUrl) {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        if (!jdbcUrl.startsWith("jdbc:postgresql:")) {
            throw new IllegalArgumentException("The JDBC URL must start with jdbc:postgresql:");
        }
        // A password in the URL would show up in the process list and in error messages.
        if (jdbcUrl.toLowerCase(Locale.ROOT).contains("password=")) {
            throw new IllegalArgumentException(
                    "Do not put the password in the JDBC URL; pass it through the environment");
        }
        Properties properties = Driver.parseURL(jdbcUrl, null);
        if (properties == null) {
            throw new IllegalArgumentException("Invalid JDBC URL; expected jdbc:postgresql://host:port/database");
        }
        return properties;
    }
}
