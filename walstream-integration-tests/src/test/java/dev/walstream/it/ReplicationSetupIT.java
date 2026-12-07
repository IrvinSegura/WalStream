package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.schema.TableId;
import dev.walstream.postgres.PublicationManager;
import dev.walstream.postgres.ReplicationSetup;
import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.SlotManager;
import java.sql.Connection;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class ReplicationSetupIT {

    private Connection connection;
    private ReplicationSetup setup;

    @BeforeEach
    void openConnection() throws Exception {
        connection = connect();
        setup = new ReplicationSetup(connection);
    }

    @AfterEach
    void closeConnection() throws Exception {
        connection.close();
    }

    @Test
    void createsWhatIsMissingThenOnlyChecks() throws Exception {
        execute("CREATE TABLE setup_items (id int PRIMARY KEY)");
        List<TableId> tables = List.of(TableId.parse("setup_items"));

        ReplicationSetup.Result first = setup.ensure("setup_pub", "setup_slot", tables);
        ReplicationSetup.Result second = setup.ensure("setup_pub", "setup_slot", tables);

        assertThat(first.publicationCreated()).isTrue();
        assertThat(first.slotCreated()).isTrue();
        assertThat(second.publicationCreated()).isFalse();
        assertThat(second.slotCreated()).isFalse();
        assertThat(second.slot().orElseThrow().confirmedFlushLsn())
                .isEqualTo(first.slot().orElseThrow().confirmedFlushLsn());
        // The test container has no WAL retention limit.
        assertThat(first.warnings()).singleElement().asString().contains("max_slot_wal_keep_size");
    }

    @Test
    void refusesTablesThatWouldBreakTheApplicationBeforeCreatingAnything() throws Exception {
        execute("CREATE TABLE setup_no_key (id int)");

        assertThatThrownBy(() -> setup.ensure("setup_refused_pub", "setup_refused_slot",
                        List.of(TableId.parse("setup_no_key"), TableId.parse("setup_missing"))))
                .isInstanceOf(ReplicationSetupException.class)
                .hasMessageContaining("public.setup_no_key has no primary key")
                .hasMessageContaining("public.setup_missing does not exist");
        assertThat(new PublicationManager(connection).findPublication("setup_refused_pub")).isEmpty();
        assertThat(new SlotManager(connection).findSlot("setup_refused_slot")).isEmpty();
    }

    @Test
    void refusesAnExistingPublicationThatMissesATable() throws Exception {
        execute("CREATE TABLE setup_in (id int PRIMARY KEY)",
                "CREATE TABLE setup_out (id int PRIMARY KEY)",
                "CREATE PUBLICATION setup_partial_pub FOR TABLE setup_in");

        assertThatThrownBy(() -> setup.ensure("setup_partial_pub", "setup_partial_slot",
                        List.of(TableId.parse("setup_in"), TableId.parse("setup_out"))))
                .isInstanceOf(ReplicationSetupException.class)
                .hasMessageContaining("does not publish [public.setup_out]");
    }
}
