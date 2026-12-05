package dev.walstream.offsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.Lsn;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

class OffsetTrackerTest {

    private static final Lsn FIRST = Lsn.parse("0/100");
    private static final Lsn SECOND = Lsn.parse("0/200");
    private static final Lsn THIRD = Lsn.parse("0/300");

    private final OffsetTracker tracker = new OffsetTracker(List.of("fast", "slow"));

    @Test
    void nothingIsSafeUntilEverySinkDelivered() {
        tracker.markDelivered("fast", THIRD);

        assertThat(tracker.deliveredLsn()).isEqualTo(Lsn.ZERO);
        assertThat(tracker.delivered("slow")).isEqualTo(Lsn.ZERO);
    }

    @Test
    void theSafePositionIsTheSlowestSinks() {
        tracker.markDelivered("fast", THIRD);
        tracker.markDelivered("slow", FIRST);

        assertThat(tracker.deliveredLsn()).isEqualTo(FIRST);

        tracker.markDelivered("slow", SECOND);

        assertThat(tracker.deliveredLsn()).isEqualTo(SECOND);
    }

    @Test
    void positionsOnlyMoveForward() {
        tracker.markDelivered("fast", SECOND);
        tracker.markDelivered("fast", FIRST);

        assertThat(tracker.delivered("fast")).isEqualTo(SECOND);
    }

    @Test
    void comparesPositionsAsUnsigned() {
        Lsn high = Lsn.parse("FFFFFFFF/FFFFFF00");
        tracker.markDelivered("fast", high);
        tracker.markDelivered("slow", Lsn.parse("80000000/0"));

        assertThat(tracker.deliveredLsn()).isEqualTo(Lsn.parse("80000000/0"));

        tracker.markDelivered("slow", high);

        assertThat(tracker.deliveredLsn()).isEqualTo(high);
    }

    @Test
    void aSingleSinkIsSafeAsSoonAsItDelivers() {
        OffsetTracker single = new OffsetTracker(List.of("stdout"));

        single.markDelivered("stdout", FIRST);

        assertThat(single.deliveredLsn()).isEqualTo(FIRST);
    }

    @Test
    void keepsTheHighestPositionUnderConcurrentReports() throws Exception {
        int reports = 10_000;
        try (ExecutorService executor = Executors.newFixedThreadPool(4)) {
            List<Future<?>> reporters = List.of(
                    executor.submit(() -> report("fast", 0, reports)),
                    executor.submit(() -> report("fast", reports, 2 * reports)),
                    executor.submit(() -> report("slow", 0, reports)),
                    executor.submit(() -> report("slow", reports, 2 * reports)));
            for (Future<?> reporter : reporters) {
                reporter.get();
            }
        }

        assertThat(tracker.deliveredLsn()).isEqualTo(new Lsn(2 * reports - 1));
    }

    @Test
    void rejectsUnknownAndRepeatedSinks() {
        assertThatIllegalArgumentException().isThrownBy(() -> tracker.markDelivered("other", FIRST))
                .withMessage("Unknown sink other");
        assertThatIllegalArgumentException().isThrownBy(() -> new OffsetTracker(List.of("a", "a")))
                .withMessage("Sink a is registered twice");
        assertThatIllegalArgumentException().isThrownBy(() -> new OffsetTracker(List.of()));
    }

    private void report(String sink, int from, int to) {
        for (int position = from; position < to; position++) {
            tracker.markDelivered(sink, new Lsn(position));
        }
    }
}
