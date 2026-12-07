package dev.walstream.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.pgwire.AuthenticationMethod;
import dev.walstream.pgwire.ConnectionSettings;
import dev.walstream.pgwire.ReplicationConnection;
import dev.walstream.pgwire.SystemIdentity;
import dev.walstream.pgwire.TlsMode;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.testkit.LogicalPostgresContainer;
import dev.walstream.testkit.RecordingSink;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.MountableFile;

/**
 * WalStream's own replication client against a PostgreSQL that speaks TLS and asks for each kind
 * of password, which the shared container does not: TLS certificate checks, SCRAM, MD5 and clear
 * text, and a whole capture over TLS. {@link ReplicationSourceIT} and {@link NetworkChaosIT} run
 * the client through the rest.
 *
 * <p>The server's certificate is self-signed and names {@code localhost} only, so the tests can
 * reach the same server under a name it does not carry ({@code 127.0.0.1}). Every connection but
 * the MD5 and clear-text roles' must use TLS.
 */
@Timeout(120)
class ReplicationConnectionIT {

    private static final String KEYSTORE_PASSWORD = "walstream-it";
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final String MD5_USER = "md5_user";
    private static final String CLEAR_TEXT_USER = "clear_user";
    private static final String MD5_PASSWORD = UUID.randomUUID().toString();
    private static final String CLEAR_TEXT_PASSWORD = UUID.randomUUID().toString();

    private static LogicalPostgresContainer server;
    private static Path rootCertificate;
    private static Path unrelatedCertificate;

    @BeforeAll
    static void startServer(@TempDir Path directory) throws Exception {
        Path serverKeys = generateKeyPair(directory, "server");
        rootCertificate = directory.resolve("root.crt");
        Path serverKey = directory.resolve("server.key");
        writePem(serverKeys, rootCertificate, serverKey);
        unrelatedCertificate = directory.resolve("unrelated.crt");
        writePem(generateKeyPair(directory, "unrelated"), unrelatedCertificate, directory.resolve("unrelated.key"));

        server = new LogicalPostgresContainer();
        server.withPassword(System.getenv(PostgresFixture.PASSWORD_ENV))
                .withCopyToContainer(MountableFile.forHostPath(rootCertificate, 0644), "/tmp/tls/server.crt")
                .withCopyToContainer(MountableFile.forHostPath(serverKey, 0644), "/tmp/tls/server.key")
                .withCopyToContainer(Transferable.of(initScript(), 0755), "/docker-entrypoint-initdb.d/tls.sh");
        server.start();
    }

    @AfterAll
    static void stopServer() {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void streamsAWholeCaptureOverTlsAndConfirmsWhatItDelivered() throws Exception {
        String table = "native_capture";
        publishedTable(table);
        Lsn confirmedBefore = confirmedFlush(table + "_slot");
        SourceConfig config = new SourceConfig(jdbcUrl("localhost", "verify-full"), server.getUsername(),
                server.getPassword(), table + "_slot", table + "_pub").withReplicationClient(ReplicationClient.NATIVE);
        RecordingSink recorder = new RecordingSink("recorder");
        EngineRunner runner = EngineRunner.start(new CaptureEngine(config, List.of(SinkConfig.of(recorder)),
                CaptureOptions.of(Lsn.ZERO, true, 0)));
        try {
            execute(IntStream.rangeClosed(1, 20)
                    .mapToObj(id -> "INSERT INTO " + table + " VALUES (" + id + ", 'row-" + id + "')")
                    .toArray(String[]::new));

            await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && ids(recorder).size() == 20);
            // The standby status updates reached the server: the slot moved on.
            await().atMost(AWAIT_TIMEOUT).until(() -> !confirmedFlush(table + "_slot").equals(confirmedBefore));
        } finally {
            runner.stop();
        }
        assertThat(ids(recorder)).containsExactlyElementsOf(IntStream.rangeClosed(1, 20).boxed().toList());
    }

    @Test
    void verifiesTheHostNameOnlyWhenAskedTo() throws Exception {
        // The certificate names localhost, not 127.0.0.1: the same server under a name it does not carry.
        assertThatThrownBy(() -> identify(settings("127.0.0.1", server.getUsername(), server.getPassword(),
                TlsMode.VERIFY_FULL, rootCertificate)))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("TLS")
                .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("08001");

        SystemIdentity identity = identify(settings("127.0.0.1", server.getUsername(), server.getPassword(),
                TlsMode.VERIFY_CA, rootCertificate));

        assertThat(identity.database()).contains(server.getDatabaseName());
    }

    @Test
    void refusesACertificateItsRootDidNotSign() {
        assertThatThrownBy(() -> identify(settings("localhost", server.getUsername(), server.getPassword(),
                TlsMode.VERIFY_CA, unrelatedCertificate)))
                .isInstanceOf(SQLException.class)
                .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("08001");
    }

    @Test
    void theServerTurnsAwayTheMainRoleWithoutTls() {
        // What makes the other tests' connections TLS ones: without it, pg_hba.conf rejects them.
        assertThatThrownBy(() -> identify(settings("localhost", server.getUsername(), server.getPassword(),
                TlsMode.DISABLE, null)))
                .isInstanceOf(SQLException.class)
                .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("28000");
    }

    @Test
    void reportsAWrongPasswordWithTheServersCode() {
        assertThatThrownBy(() -> identify(settings("localhost", server.getUsername(), "not-the-password",
                TlsMode.VERIFY_FULL, rootCertificate)))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("password authentication failed")
                .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("28P01");
    }

    @Test
    void refusesAMethodTheUrlsRequireAuthLeavesOut() {
        ConnectionSettings md5 = settings("localhost", MD5_USER, MD5_PASSWORD, TlsMode.DISABLE, null);
        ConnectionSettings scramOnly = new ConnectionSettings(md5.endpoints(), md5.database(), md5.user(),
                md5.password(), md5.applicationName(), md5.tlsMode(), md5.rootCertificate(), md5.connectTimeout(),
                Set.of(AuthenticationMethod.SCRAM_SHA_256));

        assertThatThrownBy(() -> identify(scramOnly))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("requireAuth")
                .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("28000");
    }

    @Test
    void answersAnMd5PasswordRequest() throws Exception {
        SystemIdentity identity = identify(settings("localhost", MD5_USER, MD5_PASSWORD, TlsMode.DISABLE, null));

        assertThat(identity.database()).contains(server.getDatabaseName());
    }

    @Test
    void sendsAPasswordInClearTextOnlyOverTlsThatVerifiedTheServer() throws Exception {
        // Without TLS anyone on the path reads it; over TLS that checks nothing, a man in the middle does.
        for (TlsMode unverified : List.of(TlsMode.DISABLE, TlsMode.REQUIRE)) {
            assertThatThrownBy(() -> identify(settings("localhost", CLEAR_TEXT_USER, CLEAR_TEXT_PASSWORD,
                    unverified, null)))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("clear text")
                    .extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("28000");
        }

        SystemIdentity identity = identify(settings("localhost", CLEAR_TEXT_USER, CLEAR_TEXT_PASSWORD,
                TlsMode.VERIFY_FULL, rootCertificate));

        assertThat(identity.database()).contains(server.getDatabaseName());
    }

    private static SystemIdentity identify(ConnectionSettings settings) throws Exception {
        try (ReplicationConnection connection = ReplicationConnection.open(settings)) {
            return connection.identifySystem();
        }
    }

    private static ConnectionSettings settings(String host, String user, String password, TlsMode tlsMode,
            Path root) {
        return new ConnectionSettings(List.of(new ConnectionSettings.Endpoint(host, server.getFirstMappedPort())),
                server.getDatabaseName(), user, password, "walstream-it", tlsMode, Optional.ofNullable(root),
                CONNECT_TIMEOUT);
    }

    private static String jdbcUrl(String host, String sslMode) {
        return "jdbc:postgresql://" + host + ":" + server.getFirstMappedPort() + "/" + server.getDatabaseName()
                + "?sslmode=" + sslMode
                + "&sslrootcert=" + URLEncoder.encode(rootCertificate.toString(), StandardCharsets.UTF_8);
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(jdbcUrl("localhost", "verify-full"), server.getUsername(),
                server.getPassword());
    }

    private static void execute(String... statements) throws SQLException {
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    private static void publishedTable(String table) throws SQLException {
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY, name text)",
                "CREATE PUBLICATION " + table + "_pub FOR TABLE " + table);
        try (Connection connection = connect()) {
            new SlotManager(connection).ensureSlot(table + "_slot");
        }
    }

    private static Lsn confirmedFlush(String slot) throws SQLException {
        try (Connection connection = connect()) {
            return new SlotManager(connection).findSlot(slot).orElseThrow().confirmedFlushLsn();
        }
    }

    private static List<Integer> ids(RecordingSink sink) {
        return sink.transactions().stream().map(TransactionBatch::events).flatMap(List::stream)
                .map(ReplicationConnectionIT::id).toList();
    }

    private static int id(ChangeEvent event) {
        return (int) ((IntegerValue) event.key().get("id")).value();
    }

    // Turns on TLS with the copied certificate, and adds the MD5 and clear-text roles, each with
    // the method its name says, ahead of the image's own rules. Runs as postgres, once, on initdb.
    private static String initScript() {
        return """
                #!/bin/sh
                set -e
                cp /tmp/tls/server.crt /tmp/tls/server.key "$PGDATA"/
                chmod 600 "$PGDATA/server.key"
                echo "ssl = on" >> "$PGDATA/postgresql.conf"
                {
                  echo "host all %1$s all password"
                  echo "host all %2$s all md5"
                  echo "hostnossl all all all reject"
                  cat "$PGDATA/pg_hba.conf"
                } > "$PGDATA/pg_hba.conf.new"
                mv "$PGDATA/pg_hba.conf.new" "$PGDATA/pg_hba.conf"
                psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
                CREATE ROLE %1$s LOGIN REPLICATION PASSWORD '%3$s';
                SET password_encryption = 'md5';
                CREATE ROLE %2$s LOGIN REPLICATION PASSWORD '%4$s';
                SQL
                """.formatted(CLEAR_TEXT_USER, MD5_USER, CLEAR_TEXT_PASSWORD, MD5_PASSWORD);
    }

    // A self-signed certificate for localhost and its key, in a PKCS#12 keystore, made with the JDK's keytool.
    private static Path generateKeyPair(Path directory, String alias) throws IOException, InterruptedException {
        Path keystore = directory.resolve(alias + ".p12");
        boolean windows = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");
        Path keytool = Path.of(System.getProperty("java.home"), "bin", windows ? "keytool.exe" : "keytool");
        Process process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", alias,
                "-keyalg", "RSA", "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost",
                "-ext", "SAN=dns:localhost", "-storetype", "PKCS12", "-keystore", keystore.toString(),
                "-storepass", KEYSTORE_PASSWORD, "-keypass", KEYSTORE_PASSWORD)
                .redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (process.waitFor() != 0) {
            throw new IllegalStateException("keytool failed: " + output);
        }
        return keystore;
    }

    // The keystore's certificate, and its key unencrypted as PKCS#8, both PEM, as PostgreSQL reads them.
    private static void writePem(Path keystore, Path certificateFile, Path keyFile)
            throws IOException, GeneralSecurityException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keystore)) {
            store.load(in, KEYSTORE_PASSWORD.toCharArray());
        }
        String alias = store.aliases().nextElement();
        Certificate certificate = store.getCertificate(alias);
        byte[] key = store.getKey(alias, KEYSTORE_PASSWORD.toCharArray()).getEncoded();
        Files.writeString(certificateFile, pem("CERTIFICATE", certificate.getEncoded()), StandardCharsets.US_ASCII);
        Files.writeString(keyFile, pem("PRIVATE KEY", key), StandardCharsets.US_ASCII);
    }

    private static String pem(String type, byte[] der) {
        Base64.Encoder encoder = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
        return "-----BEGIN " + type + "-----\n" + encoder.encodeToString(der) + "\n-----END " + type + "-----\n";
    }
}
