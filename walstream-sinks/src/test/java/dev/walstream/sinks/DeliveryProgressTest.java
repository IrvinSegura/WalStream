package dev.walstream.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.walstream.core.Lsn;
import org.junit.jupiter.api.Test;

class DeliveryProgressTest {

    private final DeliveryProgress progress = new DeliveryProgress();

    @Test
    void movesOnlyOnceEveryPartOfATransactionIsDelivered() {
        DeliveryProgress.Entry first = progress.track(new Lsn(100), 2);

        assertThat(progress.partDelivered(first)).isEmpty();
        assertThat(progress.partDelivered(first)).contains(new Lsn(100));
    }

    @Test
    void aTransactionDeliveredAheadWaitsForTheOnesBeforeIt() {
        DeliveryProgress.Entry first = progress.track(new Lsn(100), 1);
        DeliveryProgress.Entry second = progress.track(new Lsn(200), 1);
        DeliveryProgress.Entry third = progress.track(new Lsn(300), 1);

        assertThat(progress.partDelivered(third)).isEmpty();
        assertThat(progress.partDelivered(second)).isEmpty();
        assertThat(progress.partDelivered(first)).contains(new Lsn(300));
    }

    @Test
    void rejectsAPartDeliveredTwiceAndATransactionWithoutParts() {
        DeliveryProgress.Entry entry = progress.track(new Lsn(100), 1);
        progress.partDelivered(entry);

        assertThatIllegalStateException().isThrownBy(() -> progress.partDelivered(entry));
        assertThatIllegalArgumentException().isThrownBy(() -> progress.track(new Lsn(200), 0));
    }
}
