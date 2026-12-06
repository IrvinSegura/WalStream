package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.Lsn;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class CaptureOptionsTest {

    @Test
    void fillsInTheDefaults() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 3);

        assertThat(options.drainTimeout()).isEqualTo(CaptureOptions.DEFAULT_DRAIN_TIMEOUT);
        assertThat(options.silenceTimeout()).isEqualTo(CaptureOptions.DEFAULT_SILENCE_TIMEOUT);
        assertThat(options.heartbeatInterval()).isZero();
        assertThat(options.int8AsString()).isFalse();
        assertThat(options.maxTransactionBytes()).isEqualTo(CaptureOptions.DEFAULT_MAX_TRANSACTION_BYTES)
                .isPositive();
    }

    @Test
    void rejectsImpossibleValues() {
        assertThatIllegalArgumentException().isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, -1));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new CaptureOptions(Lsn.ZERO, false, 0, Duration.ofSeconds(-1)));
        // The snapshot is taken where the slot starts, so the stream must start there too.
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(new Lsn(0x100), false, 0).withInitialSnapshot(true));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, 0).withHeartbeat(Duration.ZERO, Duration.ofSeconds(-1)));
        // So short it would ask the server several times a second on a quiet database.
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, 0).withHeartbeat(Duration.ZERO, Duration.ofMillis(100)));
        // Beyond what a nanosecond clock holds: rejected at start rather than failing after connecting.
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, 0).withHeartbeat(Duration.ZERO, Duration.ofDays(36_500)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, 0).withHeartbeat(Duration.ofSeconds(-1), Duration.ZERO));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, false, 0).withMaxTransactionBytes(-1));
    }

    @Test
    void theSilenceTimeoutLeavesRoomForAtLeastTwoHeartbeats() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0);

        assertThat(options.withHeartbeat(Duration.ofSeconds(10), Duration.ofSeconds(20)).silenceTimeout())
                .isEqualTo(Duration.ofSeconds(20));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> options.withHeartbeat(Duration.ofSeconds(11), Duration.ofSeconds(20)))
                .withMessageContaining("at least twice the heartbeat interval");
        // No limit fits any interval.
        assertThat(options.withHeartbeat(Duration.ofHours(1), Duration.ZERO).silenceTimeout()).isZero();
    }

    @Test
    void anIntervalLongerThanTheDefaultTimeoutIsSetWithALongerTimeout() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0)
                .withHeartbeat(Duration.ofMinutes(10), Duration.ofMinutes(30));

        assertThat(options.heartbeatInterval()).isEqualTo(Duration.ofMinutes(10));
        assertThat(options.silenceTimeout()).isEqualTo(Duration.ofMinutes(30));
        assertThatIllegalArgumentException().isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, true, 0)
                .withHeartbeat(Duration.ofMinutes(10), CaptureOptions.DEFAULT_SILENCE_TIMEOUT));
    }

    @Test
    void everyWitherKeepsTheOtherOptions() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 7)
                .withHeartbeat(Duration.ofSeconds(30), Duration.ofMinutes(2))
                .withInitialSnapshot(true)
                .withInt8AsString(true)
                .withMaxTransactionBytes(1024)
                .withSnapshotReaders(4)
                .withStreamInProgress(true);

        assertThat(options).isEqualTo(new CaptureOptions(Lsn.ZERO, true, 7, CaptureOptions.DEFAULT_DRAIN_TIMEOUT, true,
                Duration.ofSeconds(30), Duration.ofMinutes(2), true, 1024, 4, false, Optional.empty(), true));
    }

    @Test
    void aBuilderWithoutChangesBuildsTheSameOptions() {
        CaptureOptions options = new CaptureOptions(new Lsn(42), false, 7, Duration.ofSeconds(9), false,
                Duration.ofSeconds(10), Duration.ofSeconds(20), true, 1_000, 3, false, Optional.empty(), true);

        assertThat(options.toBuilder().build()).isEqualTo(options);
        assertThat(options.toBuilder().startLsn(Lsn.ZERO).confirm(true).transactionLimit(0)
                .drainTimeout(Duration.ZERO).build())
                .isEqualTo(new CaptureOptions(Lsn.ZERO, true, 0, Duration.ZERO, false, Duration.ofSeconds(10),
                        Duration.ofSeconds(20), true, 1_000, 3, false, Optional.empty(), true));
    }

    @Test
    void theDefaultSilenceTimeoutStaysWithinItsMaximum() {
        assertThat(CaptureOptions.defaultSilenceTimeout(Duration.ofSeconds(30)))
                .isEqualTo(CaptureOptions.DEFAULT_SILENCE_TIMEOUT);
        assertThat(CaptureOptions.defaultSilenceTimeout(Duration.ofHours(1))).isEqualTo(Duration.ofHours(2));
        assertThat(CaptureOptions.defaultSilenceTimeout(Duration.ofDays(2)))
                .isEqualTo(CaptureOptions.MAX_SILENCE_TIMEOUT);
    }

    @Test
    void aBuilderChecksTheOptionsTogetherWhateverTheOrderOfTheChanges() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).toBuilder()
                .incrementalSnapshot(true)
                .initialSnapshot(true)
                .snapshotProgressFile(Optional.of(Path.of("snapshot.progress")))
                .build();

        assertThat(options.incrementalSnapshot()).isTrue();
        assertThatIllegalArgumentException().isThrownBy(() -> options.toBuilder()
                .snapshotProgressFile(Optional.empty()).build()).withMessageContaining("progress file");
    }

    @Test
    void anIncrementalInitialSnapshotNeedsAProgressFile() {
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).withInitialSnapshot(true);

        assertThatIllegalArgumentException().isThrownBy(() -> options.withIncrementalSnapshot(true))
                .withMessageContaining("progress file");
        assertThat(options.withSnapshotProgressFile(Optional.of(Path.of("progress"))).withIncrementalSnapshot(true)
                .incrementalSnapshot()).isTrue();
    }

    @Test
    void readsTheSnapshotWithOneToSixteenConnections() {
        assertThat(CaptureOptions.of(Lsn.ZERO, true, 0).snapshotReaders()).isEqualTo(1);
        assertThatIllegalArgumentException().isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, true, 0).withSnapshotReaders(0));
        assertThatIllegalArgumentException().isThrownBy(() -> CaptureOptions.of(Lsn.ZERO, true, 0)
                .withSnapshotReaders(CaptureOptions.MAX_SNAPSHOT_READERS + 1));
    }
}
