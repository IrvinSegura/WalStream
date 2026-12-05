package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.Set;
import org.junit.jupiter.api.Test;

class SnapshotVisibilityTest {

    @Test
    void parsesTheTextOfAPgSnapshot() {
        assertThat(SnapshotVisibility.parse("10:20:10,14,15")).isEqualTo(new SnapshotVisibility(10, 20, Set.of(10L, 14L, 15L)));
        assertThat(SnapshotVisibility.parse("20:20:")).isEqualTo(new SnapshotVisibility(20, 20, Set.of()));
    }

    @Test
    void refusesWhatIsNotASnapshot() {
        assertThatIllegalArgumentException().isThrownBy(() -> SnapshotVisibility.parse("10:20"));
        assertThatIllegalArgumentException().isThrownBy(() -> SnapshotVisibility.parse("a:20:"));
        assertThatIllegalArgumentException().isThrownBy(() -> SnapshotVisibility.parse("20:10:"));
        assertThatIllegalArgumentException().isThrownBy(() -> SnapshotVisibility.parse("10:20:25"));
    }

    @Test
    void seesWhatEndedBeforeItAndNothingRunningOrLater() {
        SnapshotVisibility snapshot = SnapshotVisibility.parse("100:110:100,104");

        assertThat(snapshot.sees(99)).isTrue();
        assertThat(snapshot.sees(100)).isFalse();
        assertThat(snapshot.sees(103)).isTrue();
        assertThat(snapshot.sees(104)).isFalse();
        assertThat(snapshot.sees(109)).isTrue();
        assertThat(snapshot.sees(110)).isFalse();
        assertThat(snapshot.sees(5_000)).isFalse();
    }

    @Test
    void placesThirtyTwoBitIdsInTheSnapshotsEpochAcrossAWraparound() {
        long epoch = 1L << 32;
        // xmin in the last ids of epoch 0, xmax in epoch 1.
        SnapshotVisibility snapshot = new SnapshotVisibility(epoch - 10, epoch + 5, Set.of(epoch - 3, epoch + 2));

        assertThat(snapshot.sees(0xFFFF_FFF0L)).as("epoch 0, before xmin").isTrue();
        assertThat(snapshot.sees(0xFFFF_FFF8L)).as("epoch 0, between, ended").isTrue();
        assertThat(snapshot.sees(0xFFFF_FFFDL)).as("epoch 0, running").isFalse();
        assertThat(snapshot.sees(1)).as("epoch 1, ended").isTrue();
        assertThat(snapshot.sees(2)).as("epoch 1, running").isFalse();
        assertThat(snapshot.sees(7)).as("epoch 1, after xmax").isFalse();
    }
}
