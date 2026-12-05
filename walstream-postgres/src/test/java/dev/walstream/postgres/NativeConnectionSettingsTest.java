package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.pgwire.AuthenticationMethod;
import dev.walstream.pgwire.ConnectionSettings;
import dev.walstream.pgwire.ConnectionSettings.Endpoint;
import dev.walstream.pgwire.TlsMode;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class NativeConnectionSettingsTest {

    private static final Path DEFAULT_ROOT = Path.of("home", ".postgresql", "root.crt");

    @Test
    void readsTheServerDatabaseAndTimeoutFromTheUrl() {
        ConnectionSettings settings = settings("jdbc:postgresql://db.internal:5433/orders?connectTimeout=7");

        assertThat(settings.endpoints()).containsExactly(new Endpoint("db.internal", 5433));
        assertThat(settings.database()).isEqualTo("orders");
        assertThat(settings.user()).isEqualTo("walstream");
        assertThat(settings.connectTimeout()).isEqualTo(Duration.ofSeconds(7));
    }

    @Test
    void readsSeveralServersAsPgjdbcDoes() {
        assertThat(settings("jdbc:postgresql://a:5432,b:5433,[::1]:5434/orders").endpoints())
                .containsExactly(new Endpoint("a", 5432), new Endpoint("b", 5433), new Endpoint("::1", 5434));
        // A server without a port gets pgjdbc's default.
        assertThat(settings("jdbc:postgresql://a,b:5433/orders").endpoints())
                .containsExactly(new Endpoint("a", 5432), new Endpoint("b", 5433));
    }

    @Test
    void withoutADatabaseConnectsToTheUsersOwn() {
        assertThat(settings("jdbc:postgresql://db/").database()).isEqualTo("walstream");
    }

    @Test
    void waitsLongInsteadOfForeverWithoutAConnectTimeout() {
        assertThat(settings("jdbc:postgresql://db/orders?connectTimeout=0").connectTimeout())
                .isEqualTo(Duration.ofMinutes(10));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> settings("jdbc:postgresql://db/orders?connectTimeout=soon"))
                .withMessageContaining("connectTimeout");
    }

    @ParameterizedTest
    @CsvSource({
            "sslmode=disable, DISABLE",
            "sslmode=allow, PREFER",
            "sslmode=prefer, PREFER",
            "sslmode=require, REQUIRE",
            "sslmode=verify-ca, VERIFY_CA",
            "sslmode=verify-full, VERIFY_FULL",
            // pgjdbc reads ssl=true without sslmode as verify-full.
            "ssl=true, VERIFY_FULL",
            // And no setting at all as prefer.
            "connectTimeout=10, PREFER"})
    void readsTheTlsModeAsPgjdbcDoes(String setting, TlsMode expected) {
        assertThat(settings("jdbc:postgresql://db/orders?" + setting).tlsMode()).isEqualTo(expected);
    }

    @Test
    void trustsTheGivenRootCertificateOrPgjdbcsDefaultOnlyWhenCheckingTheServer() {
        assertThat(settings("jdbc:postgresql://db/orders?sslmode=verify-full&sslrootcert=/etc/ca.pem")
                .rootCertificate()).contains(Path.of("/etc/ca.pem"));
        assertThat(settings("jdbc:postgresql://db/orders?sslmode=verify-ca").rootCertificate()).contains(DEFAULT_ROOT);
        assertThat(settings("jdbc:postgresql://db/orders?sslmode=require").rootCertificate()).isEmpty();
    }

    @Test
    void findsPgjdbcsDefaultRootCertificateOnEachSystem() {
        assertThat(NativeConnectionSettings.defaultRootCertificate("Windows 11", "C:\\Users\\a", "C:\\Users\\a\\AppData"))
                .isEqualTo(Path.of("C:\\Users\\a\\AppData", "postgresql", "root.crt"));
        assertThat(NativeConnectionSettings.defaultRootCertificate("Linux", "/home/a", null))
                .isEqualTo(Path.of("/home/a", ".postgresql", "root.crt"));
        // Windows without APPDATA: not a directory named "null".
        assertThat(NativeConnectionSettings.defaultRootCertificate("Windows 11", "C:\\Users\\a", null))
                .isEqualTo(Path.of("C:\\Users\\a", ".postgresql", "root.crt"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "sslcert=client.crt",
            "sslkey=client.key",
            "sslfactory=org.postgresql.ssl.NonValidatingFactory",
            "sslhostnameverifier=com.example.AnyName",
            "authenticationPluginClassName=com.example.Plugin",
            "gssEncMode=require",
            "sslNegotiation=direct",
            "channelBinding=require",
            "targetServerType=primary"})
    void refusesWhatItCannotHonorAndNamesIt(String setting) {
        // sslpassword is not listed: every URL with a password in it is refused before this.
        String name = setting.substring(0, setting.indexOf('='));

        assertThatIllegalArgumentException()
                .isThrownBy(() -> settings("jdbc:postgresql://db/orders?" + setting))
                .withMessageContaining("sets " + name)
                .withMessageContaining("replicationClient: pgjdbc");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "sslfactory=org.postgresql.ssl.LibPQFactory",
            "gssEncMode=disable",
            "sslNegotiation=postgres",
            "channelBinding=prefer",
            "targetServerType=any"})
    void acceptsTheSettingsThatAskForWhatItDoes(String setting) {
        assertThat(settings("jdbc:postgresql://db/orders?" + setting).endpoints()).hasSize(1);
    }

    @Test
    void allowsWhatRequireAuthAllowsAsPgjdbcReadsIt() {
        assertThat(settings("jdbc:postgresql://db/orders").allowedMethods())
                .containsExactlyInAnyOrder(AuthenticationMethod.values());
        assertThat(settings("jdbc:postgresql://db/orders?requireAuth=scram-sha-256").allowedMethods())
                .containsExactly(AuthenticationMethod.SCRAM_SHA_256);
        assertThat(settings("jdbc:postgresql://db/orders?requireAuth=!password,!none").allowedMethods())
                .containsExactlyInAnyOrder(AuthenticationMethod.MD5, AuthenticationMethod.SCRAM_SHA_256);
        // Kerberos is pgjdbc's alone: the native client keeps what it supports.
        assertThat(settings("jdbc:postgresql://db/orders?requireAuth=gss,md5").allowedMethods())
                .containsExactly(AuthenticationMethod.MD5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"requireAuth=scram", "requireAuth=md5,!password", "requireAuth=gss"})
    void refusesARequireAuthItCannotHonor(String setting) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> settings("jdbc:postgresql://db/orders?" + setting))
                .withMessageContaining("requireAuth");
    }

    @Test
    void neverShowsThePassword() {
        assertThat(settings("jdbc:postgresql://db/orders").toString()).doesNotContain("secret");
    }

    private static ConnectionSettings settings(String jdbcUrl) {
        return NativeConnectionSettings.of(jdbcUrl, "walstream", "secret", DEFAULT_ROOT);
    }
}
