package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.postgres.SlotInfo;
import dev.walstream.postgres.SlotManager;
import java.sql.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class SlotManagerIT {

    private Connection connection;
    private SlotManager slots;

    @BeforeEach
    void openConnection() throws Exception {
        connection = connect();
        slots = new SlotManager(connection);
    }

    @AfterEach
    void closeConnection() throws Exception {
        connection.close();
    }

    @Test
    void createsTheSlotOnceAndReusesIt() throws Exception {
        SlotInfo created = slots.ensureSlot("slot_reuse");
        SlotInfo again = slots.ensureSlot("slot_reuse");

        assertThat(created.plugin()).isEqualTo(SlotManager.PLUGIN);
        assertThat(created.type()).isEqualTo("logical");
        assertThat(created.active()).isFalse();
        assertThat(created.walStatus()).isEqualTo("reserved");
        assertThat(created.confirmedFlushLsn().isValid()).isTrue();
        assertThat(again.confirmedFlushLsn()).isEqualTo(created.confirmedFlushLsn());
    }

    @Test
    void rejectsASlotWithAnotherPlugin() throws Exception {
        execute("SELECT pg_create_logical_replication_slot('slot_test_decoding', 'test_decoding')");

        assertThatThrownBy(() -> slots.ensureSlot("slot_test_decoding"))
                .isInstanceOf(ReplicationSetupException.class)
                .hasMessageContaining("test_decoding");
    }

    @Test
    void dropsItsOwnSlot() throws Exception {
        slots.ensureSlot("slot_drop");

        assertThat(slots.dropSlot("slot_drop")).isTrue();
        assertThat(slots.findSlot("slot_drop")).isEmpty();
        assertThat(slots.dropSlot("slot_drop")).isFalse();
    }

    @Test
    void refusesToDropASlotThatBelongsToSomethingElse() throws Exception {
        // A physical slot, as a standby replica would use.
        execute("SELECT pg_create_physical_replication_slot('slot_standby')");

        assertThatThrownBy(() -> slots.dropSlot("slot_standby"))
                .isInstanceOf(ReplicationSetupException.class)
                .hasMessageContaining("physical");
        assertThat(slots.findSlot("slot_standby")).isPresent();
    }

    @Test
    void reportsTheWalRetentionLimit() throws Exception {
        // The test container keeps PostgreSQL's default: no limit.
        assertThat(slots.maxSlotWalKeepSize()).isEqualTo("-1");
    }
}
