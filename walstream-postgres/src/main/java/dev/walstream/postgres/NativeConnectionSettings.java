package dev.walstream.postgres;

import dev.walstream.pgwire.AuthenticationMethod;
import dev.walstream.pgwire.ConnectionSettings;
import dev.walstream.pgwire.TlsMode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import org.postgresql.PGProperty;
import org.postgresql.core.AuthMethod;
import org.postgresql.jdbc.SslMode;
import org.postgresql.util.PSQLException;

/**
 * Reads a source's JDBC URL into the settings of WalStream's own replication client, with pgjdbc's
 * own parser and defaults, so both clients connect where the URL says and check what it asks.
 * Settings the client cannot honor are refused rather than ignored: see ADR-0017.
 */
final class NativeConnectionSettings {

    private static final String APPLICATION_NAME = "walstream";
    // pgjdbc's connectTimeout of 0 means none; the native client wants one, so it gets a long one.
    private static final Duration CONNECT_TIMEOUT_FOR_NONE = Duration.ofMinutes(10);

    private NativeConnectionSettings() {}

    /**
     * @throws IllegalArgumentException naming a URL setting the native client does not support
     */
    static ConnectionSettings of(SourceConfig config) {
        return of(config.jdbcUrl(), config.user(), config.password());
    }

    /** From a source's parts, for {@link SourceConfig}'s constructor, before the record exists. */
    static ConnectionSettings of(String jdbcUrl, String user, String password) {
        return of(jdbcUrl, user, password, defaultRootCertificate(System.getProperty("os.name", ""),
                System.getProperty("user.home"), System.getenv("APPDATA")));
    }

    // With pgjdbc's default root certificate passed in, so tests do not depend on the machine.
    static ConnectionSettings of(String jdbcUrl, String user, String password, Path defaultRootCertificate) {
        Properties properties = PostgresUrl.properties(jdbcUrl);
        requireSupported(properties);
        TlsMode tlsMode = tlsMode(properties);
        return new ConnectionSettings(endpoints(properties), PostgresUrl.databaseOrUser(jdbcUrl, user), user,
                password, APPLICATION_NAME, tlsMode, rootCertificate(properties, tlsMode, defaultRootCertificate),
                connectTimeout(properties), allowedMethods(properties));
    }

    /**
     * The methods {@code requireAuth} allows, read with pgjdbc's own parser, so the native client
     * refuses what pgjdbc's connections to the same URL refuse: every method when it is not set.
     */
    private static EnumSet<AuthenticationMethod> allowedMethods(Properties properties) {
        EnumSet<AuthMethod> allowed;
        try {
            allowed = AuthMethod.parseRequireAuth(PGProperty.REQUIRE_AUTH.getOrDefault(properties));
        } catch (PSQLException e) {
            throw new IllegalArgumentException("The JDBC URL's requireAuth is invalid: " + e.getMessage());
        }
        if (allowed == null) {
            return EnumSet.allOf(AuthenticationMethod.class);
        }
        EnumSet<AuthenticationMethod> methods = EnumSet.noneOf(AuthenticationMethod.class);
        for (AuthMethod method : allowed) {
            switch (method) {
                case NONE -> methods.add(AuthenticationMethod.NONE);
                case PASSWORD -> methods.add(AuthenticationMethod.PASSWORD);
                case MD5 -> methods.add(AuthenticationMethod.MD5);
                case SCRAM_SHA_256 -> methods.add(AuthenticationMethod.SCRAM_SHA_256);
                // Kerberos and SSPI: the native client refuses them anyway.
                case GSS, SSPI -> { }
            }
        }
        if (methods.isEmpty()) {
            throw new IllegalArgumentException("The JDBC URL's requireAuth allows none of the methods WalStream's"
                    + " own replication client supports (none, password, md5, scram-sha-256); use"
                    + " replicationClient: pgjdbc");
        }
        return methods;
    }

    /**
     * Where pgjdbc looks for the root certificate when {@code sslrootcert} is not given:
     * {@code root.crt} in the user's PostgreSQL directory, under {@code APPDATA} on Windows.
     */
    static Path defaultRootCertificate(String osName, String userHome, String appData) {
        boolean windows = osName.toLowerCase(Locale.ROOT).contains("windows");
        if (windows && appData != null && !appData.isEmpty()) {
            return Path.of(appData, "postgresql", "root.crt");
        }
        // Without APPDATA, pgjdbc would look in a directory named "null": the home directory is likelier.
        return Path.of(userHome, ".postgresql", "root.crt");
    }

    private static void requireSupported(Properties properties) {
        refuseIfSet(properties, PGProperty.SSL_CERT, "client certificates");
        refuseIfSet(properties, PGProperty.SSL_KEY, "client certificates");
        refuseIfSet(properties, PGProperty.SSL_PASSWORD, "client certificates");
        refuseIfSet(properties, PGProperty.SSL_HOSTNAME_VERIFIER, "custom hostname verifiers");
        refuseIfSet(properties, PGProperty.AUTHENTICATION_PLUGIN_CLASS_NAME, "authentication plugins");
        if (PostgresUrl.customTlsFactory(properties)) {
            throw unsupported(PGProperty.SSL_FACTORY, "custom TLS factories");
        }
        refuseUnless(properties, PGProperty.GSS_ENC_MODE, "GSS encryption", "disable", "allow", "prefer");
        refuseUnless(properties, PGProperty.SSL_NEGOTIATION, "direct TLS negotiation", "postgres");
        refuseUnless(properties, PGProperty.CHANNEL_BINDING, "channel binding", "disable", "prefer");
        refuseUnless(properties, PGProperty.TARGET_SERVER_TYPE, "choosing a server by type", "any");
    }

    private static List<ConnectionSettings.Endpoint> endpoints(Properties properties) {
        String[] hosts = PGProperty.PG_HOST.getOrDefault(properties).split(",");
        String[] ports = PGProperty.PG_PORT.getOrDefault(properties).split(",");
        List<ConnectionSettings.Endpoint> endpoints = new ArrayList<>(hosts.length);
        for (int i = 0; i < hosts.length; i++) {
            String host = hosts[i].startsWith("[") && hosts[i].endsWith("]")
                    ? hosts[i].substring(1, hosts[i].length() - 1) : hosts[i];
            String port = ports[Math.min(i, ports.length - 1)];
            try {
                endpoints.add(new ConnectionSettings.Endpoint(host, Integer.parseInt(port.trim())));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("The JDBC URL's port '" + port + "' is not a number");
            }
        }
        return endpoints;
    }

    private static TlsMode tlsMode(Properties properties) {
        try {
            return switch (SslMode.of(properties)) {
                case DISABLE -> TlsMode.DISABLE;
                // Both accept either, unchecked; trying without TLS first gains nothing here.
                case ALLOW, PREFER -> TlsMode.PREFER;
                case REQUIRE -> TlsMode.REQUIRE;
                case VERIFY_CA -> TlsMode.VERIFY_CA;
                case VERIFY_FULL -> TlsMode.VERIFY_FULL;
            };
        } catch (PSQLException e) {
            throw new IllegalArgumentException("The JDBC URL's sslmode is not one pgjdbc knows");
        }
    }

    // Only the modes that check the server's certificate need one.
    private static Optional<Path> rootCertificate(Properties properties, TlsMode tlsMode, Path defaultRootCertificate) {
        if (!tlsMode.verifiesCertificate()) {
            return Optional.empty();
        }
        String configured = PGProperty.SSL_ROOT_CERT.getOrDefault(properties);
        return Optional.of(configured != null && !configured.isEmpty() ? Path.of(configured) : defaultRootCertificate);
    }

    private static Duration connectTimeout(Properties properties) {
        try {
            int seconds = PGProperty.CONNECT_TIMEOUT.getInt(properties);
            return seconds <= 0 ? CONNECT_TIMEOUT_FOR_NONE : Duration.ofSeconds(seconds);
        } catch (PSQLException e) {
            throw new IllegalArgumentException("The JDBC URL's connectTimeout is not a number");
        }
    }

    private static void refuseIfSet(Properties properties, PGProperty property, String what) {
        String value = property.getOrDefault(properties);
        if (value != null && !value.isEmpty()) {
            throw unsupported(property, what);
        }
    }

    private static void refuseUnless(Properties properties, PGProperty property, String what, String... allowed) {
        String value = property.getOrDefault(properties);
        if (value != null && !value.isEmpty() && !List.of(allowed).contains(value.toLowerCase(Locale.ROOT))) {
            throw unsupported(property, what);
        }
    }

    private static IllegalArgumentException unsupported(PGProperty property, String what) {
        return new IllegalArgumentException("The JDBC URL sets " + property.getName() + ", but WalStream's own"
                + " replication client does not support " + what + "; drop it, or use replicationClient: pgjdbc");
    }
}
