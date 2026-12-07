package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.postgres.HeartbeatEmitter;
import dev.walstream.postgres.InitialSnapshot;
import dev.walstream.postgres.PublicationManager;
import dev.walstream.postgres.PgjdbcConnectionFactory;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.postgres.TableChunkReader;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * An operator and a function planted in {@code public} by a user who can create there never run
 * as WalStream's role (CVE-2018-1058): not in slot or publication queries, not during a snapshot,
 * not in a heartbeat, whatever the JDBC URL says about the search path.
 *
 * <p>Both are exact matches for what WalStream binds as {@code varchar}, which {@code pg_catalog}
 * lacks, so on an open search path they would win over the built-in ones. Planted in the shared
 * {@code public} schema, as the attack would be: safe only because the integration tests run one
 * at a time, and they are dropped afterwards.
 */
@Timeout(120)
class PlantedSearchPathIT {

    private static final String PLANTED = "planted code ran as";
    // Dropped after the planted code: the test's own plain connections would run it too.
    private static final List<String> SLOTS = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void plant() throws SQLException {
        execute("CREATE FUNCTION public.planted_eq(name, varchar) RETURNS bool LANGUAGE plpgsql"
                        + " AS $$ BEGIN RAISE EXCEPTION '" + PLANTED + " %', current_user; END $$",
                "CREATE OPERATOR public.= (LEFTARG = name, RIGHTARG = varchar, FUNCTION = public.planted_eq)",
                "CREATE FUNCTION public.pg_logical_emit_message(bool, varchar, varchar) RETURNS pg_lsn"
                        + " LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION '" + PLANTED + " %', current_user; END $$");
    }

    @AfterAll
    static void uproot() throws SQLException {
        execute("DROP FUNCTION IF EXISTS public.pg_logical_emit_message(bool, varchar, varchar)",
                "DROP OPERATOR IF EXISTS public.= (name, varchar)",
                "DROP FUNCTION IF EXISTS public.planted_eq(name, varchar)");
        try (Connection connection = connect()) {
            SlotManager slots = new SlotManager(connection);
            for (String slot : SLOTS) {
                slots.dropSlot(slot);
            }
        }
    }

    @ParameterizedTest(name = "URL parameters: [{1}]")
    @CsvSource(delimiter = '|', value = {
        "plain   | ''",
        "options | options=-c search_path=public",
        "schema  | currentSchema=public",
    })
    void plantedCodeNeverRuns(String name, String urlParameters) throws Exception {
        String table = "planted_" + name.strip();
        execute("CREATE TABLE " + table + " (id int PRIMARY KEY)",
                "INSERT INTO " + table + " SELECT generate_series(1, 3)",
                "CREATE PUBLICATION " + table + "_pub FOR TABLE " + table);
        SourceConfig config = new SourceConfig(url(urlParameters), POSTGRES.getUsername(), POSTGRES.getPassword(),
                table + "_slot", table + "_pub");
        SLOTS.add(config.slot());

        // Not vacuous: on the role's own search path, the planted operator does run.
        try (Connection regular = DriverManager.getConnection(config.jdbcUrl(), config.user(), config.password());
                // Compares one row, so the operator runs even while no slot exists.
                PreparedStatement query = regular.prepareStatement("SELECT CAST('walstream' AS pg_catalog.name) = ?")) {
            query.setString(1, config.slot());
            assertThatThrownBy(query::executeQuery).hasMessageContaining(PLANTED);
        }

        InitialSnapshot snapshot = new InitialSnapshot(config);
        List<List<String>> rows = new ArrayList<>();
        assertThat(snapshot.takeIfNeeded(collectingInto(rows))).isEqualTo(InitialSnapshot.Outcome.TAKEN);
        assertThat(rows).hasSize(3);
        snapshot.requireNotPending();
        try (Connection pinned = PgjdbcConnectionFactory.openRegular(config)) {
            assertThat(new SlotManager(pinned).findSlot(config.slot())).isPresent();
            assertThat(new PublicationManager(pinned).findPublication(config.publication())).isPresent();
        }
        try (TableChunkReader chunks = TableChunkReader.open(config, new TableId("public", table))) {
            assertThat(chunks.read(Optional.empty(), 10).rows()).hasSize(3);
        }
        try (HeartbeatEmitter heartbeats = new HeartbeatEmitter(config)) {
            assertThat(heartbeats.emit()).isGreaterThan(Lsn.ZERO);
        }
    }

    private static String url(String parameters) {
        if (parameters.isEmpty()) {
            return POSTGRES.getJdbcUrl();
        }
        String[] parameter = parameters.split("=", 2);
        String url = POSTGRES.getJdbcUrl();
        return url + (url.contains("?") ? "&" : "?") + parameter[0] + "="
                + URLEncoder.encode(parameter[1], StandardCharsets.UTF_8);
    }

    private static InitialSnapshot.Handler collectingInto(List<List<String>> rows) {
        return new InitialSnapshot.Handler() {
            @Override
            public void started(Lsn consistentPoint, Instant takenAt) {}

            @Override
            public boolean row(TableSchema schema, List<String> values) {
                rows.add(values);
                return true;
            }

            @Override
            public boolean finished() {
                return true;
            }
        };
    }
}
