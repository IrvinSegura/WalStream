package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The URL rules the source and a jdbc sink share. */
class PostgresUrlTest {

    private static final String VERIFIED = "jdbc:postgresql://db.example.com/shop?sslmode=verify-full";

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:mysql://localhost/db", "postgresql://localhost/db", ""})
    void rejectsAUrlForAnotherDriver(String url) {
        assertThatIllegalArgumentException().isThrownBy(() -> PostgresUrl.requireUsable(url))
                .withMessageContaining("jdbc:postgresql:");
    }

    @ParameterizedTest
    @ValueSource(strings = {"?password=secret", "?user=x&Password=secret", "?PASSWORD=secret"})
    void rejectsAPasswordWithoutEchoingIt(String query) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> PostgresUrl.requireUsable("jdbc:postgresql://localhost/db" + query))
                .withMessageContaining("password")
                .withMessageNotContaining("secret");
    }

    @Test
    void rejectsAUrlThatPgjdbcCannotParse() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> PostgresUrl.hosts("jdbc:postgresql://localhost:notaport/db"))
                .withMessageContaining("Invalid JDBC URL");
    }

    @ParameterizedTest
    @CsvSource({
        "jdbc:postgresql://localhost:5432/shop, localhost, shop",
        "'jdbc:postgresql://db1:5432,db2:5433/shop', 'db1,db2', shop",
        "jdbc:postgresql://localhost/, localhost, ''",
        "jdbc:postgresql:shop, localhost, shop",
    })
    void readsTheHostsAndTheDatabase(String url, String hosts, String database) {
        assertThat(String.join(",", PostgresUrl.hosts(url))).isEqualTo(hosts);
        assertThat(PostgresUrl.database(url)).isEqualTo(database);
    }

    @ParameterizedTest
    @CsvSource({
        "'', true",
        "&sslfactory=org.postgresql.ssl.LibPQFactory, true",
        "&sslfactory=org.postgresql.ssl.NonValidatingFactory, false",
        "&sslhostnameverifier=com.example.AnyHost, false",
    })
    void verifiesTheServerOnlyWithVerifyFullAndNothingThatSkipsItsChecks(String extra, boolean verifies) {
        assertThat(PostgresUrl.verifiesServer(VERIFIED + extra)).isEqualTo(verifies);
    }

    @ParameterizedTest
    @CsvSource({
        "?ssl=true, true",
        "?ssl, true",
        "?sslmode=VERIFY-FULL, true",
        "?ssl=true&sslmode=require, false",
        "?ssl=false, false",
        "?sslmode=bogus, false",
    })
    void readsTheModeAsPgjdbcDoes(String query, boolean verifies) {
        assertThat(PostgresUrl.verifiesServer("jdbc:postgresql://db.example.com/shop" + query)).isEqualTo(verifies);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "?sslmode=require", "?sslmode=verify-ca", "?sslmode=prefer"})
    void anyWeakerModeDoesNotVerify(String query) {
        assertThat(PostgresUrl.verifiesServer("jdbc:postgresql://db.example.com/shop" + query)).isFalse();
    }
}
