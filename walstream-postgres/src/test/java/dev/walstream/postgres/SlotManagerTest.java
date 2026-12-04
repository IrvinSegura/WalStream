package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** What SlotManager decides without a server; SlotManagerIT covers the rest. */
class SlotManagerTest {

    @Test
    void theSnapshotMarkerIsNamedAfterItsSlot() {
        assertThat(SlotManager.snapshotMarker("walstream_slot")).isEqualTo("walstream_slot_snapshot");
        String longestThatFits = "s".repeat(54);
        assertThat(SlotManager.snapshotMarker(longestThatFits)).isEqualTo(longestThatFits + "_snapshot");
    }

    @Test
    void theSnapshotMarkerOfALongSlotStillFitsPostgresLimit() {
        String longest = "s".repeat(63);

        String marker = SlotManager.snapshotMarker(longest);

        assertThat(marker).hasSize(63).endsWith("_snapshot").startsWith("s".repeat(45) + "_")
                .matches("[a-z0-9_]+");
    }

    @Test
    void longSlotsThatStartAlikeGetTheirOwnMarkers() {
        String first = "s".repeat(60) + "_aa";
        String second = "s".repeat(60) + "_bb";

        assertThat(SlotManager.snapshotMarker(first)).isNotEqualTo(SlotManager.snapshotMarker(second));
    }
}
