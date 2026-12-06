package dev.walstream.sinks.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.schema.TableId;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** What the sink decides without a database; JdbcSinkIT covers the rest. */
class JdbcSinkTest {

    private static final String URL = "jdbc:postgresql://localhost:5432/shop";
    private static final Duration TIMEOUT = Duration.ofSeconds(1);

    // PostgresUrlTest covers the rules every URL follows; these show the sink applies them, and
    // its own rule on top.
    @ParameterizedTest
    @CsvSource({
            "jdbc:mysql://localhost/shop, jdbc:postgresql:",
            "jdbc:postgresql://localhost:5432/shop?user=app&password=secret, password",
            // It would put row data back into error messages.
            "jdbc:postgresql://localhost:5432/shop?logServerErrorDetail=true, logServerErrorDetail",
            "jdbc:postgresql://localhost:5432/shop?LOGSERVERERRORDETAIL=false, logServerErrorDetail",
    })
    void rejectsUnusableUrls(String url, String reason) {
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.requireUsableUrl(url))
                .withMessageContaining(reason)
                .withMessageNotContaining("secret");
    }

    @Test
    void checksTheUrlBeforeConnecting() {
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.open("j", URL + "?password=secret", null, null,
                JdbcSink.DEFAULT_EVENTS_TABLE, JdbcSink.DEFAULT_OFFSETS_TABLE, TIMEOUT));
    }

    @ParameterizedTest
    @CsvSource({
            "08006, CONNECTION_LOST", "08001, CONNECTION_LOST", "57P01, CONNECTION_LOST", "25006, CONNECTION_LOST",
            "40001, TRANSIENT", "40P01, TRANSIENT", "53300, TRANSIENT", "55P03, TRANSIENT", "57014, TRANSIENT",
            "22P02, BATCH", "23505, BATCH", "23514, BATCH",
            "42P01, DESTINATION", "42501, DESTINATION", "28P01, DESTINATION", "3D000, DESTINATION",
    })
    void sortsFailuresBySqlState(String state, JdbcSink.FailureKind kind) {
        assertThat(JdbcSink.failureKind(new SQLException("failed", state))).isEqualTo(kind);
    }

    @Test
    void aFailureWithoutSqlStateStopsTheStream() {
        assertThat(JdbcSink.failureKind(new SQLException("failed"))).isEqualTo(JdbcSink.FailureKind.DESTINATION);
        assertThat(JdbcSink.failureKind(new SQLTransientConnectionException("failed"))).isEqualTo(JdbcSink.FailureKind.TRANSIENT);
    }

    @Test
    void rejectsTablesAndTimeoutsItCannotUse() {
        TableId same = new TableId("public", "same");
        TableId control = new TableId("public", "bad\nname");
        TableId tooLong = new TableId("public", "x".repeat(64));

        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.open("j", URL, null, null, same, same, TIMEOUT))
                .withMessageContaining("must differ");
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.open("j", URL, null, null, control,
                JdbcSink.DEFAULT_OFFSETS_TABLE, TIMEOUT));
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.open("j", URL, null, null,
                JdbcSink.DEFAULT_EVENTS_TABLE, tooLong, TIMEOUT));
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcSink.open("j", URL, null, null,
                JdbcSink.DEFAULT_EVENTS_TABLE, JdbcSink.DEFAULT_OFFSETS_TABLE, Duration.ZERO));
    }

    @Test
    void quotesTableNamesSoAnyNameIsOneIdentifier() {
        assertThat(JdbcSink.quoted(new TableId("public", "walstream_events"))).isEqualTo("\"public\".\"walstream_events\"");
        assertThat(JdbcSink.quoted(new TableId("my schema", "a\"b; DROP TABLE x")))
                .isEqualTo("\"my schema\".\"a\"\"b; DROP TABLE x\"");
    }
}
