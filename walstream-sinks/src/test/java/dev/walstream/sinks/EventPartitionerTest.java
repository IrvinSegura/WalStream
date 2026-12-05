package dev.walstream.sinks;

import static dev.walstream.sinks.TestEvents.fullIdentityUpdateWithToast;
import static dev.walstream.sinks.TestEvents.insert;
import static dev.walstream.sinks.TestEvents.truncate;
import static dev.walstream.sinks.TestEvents.update;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.event.ChangeEvent;
import java.util.HashSet;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import org.junit.jupiter.api.Test;

class EventPartitionerTest {

    private final EventPartitioner partitioner = new EventPartitioner(8);

    @Test
    void theChangesOfOneRowGoToOnePartition() {
        OptionalInt inserted = partitioner.partitionOf(insert(1, 0, 42));

        assertThat(inserted).isPresent();
        assertThat(partitioner.partitionOf(update(2, 0, 42, Optional.empty()))).isEqualTo(inserted);
        assertThat(partitioner.partitionOf(insert(3, 5, 42))).isEqualTo(inserted);
    }

    @Test
    void rowsSpreadOverThePartitions() {
        Set<Integer> used = new HashSet<>();
        for (long id = 0; id < 200; id++) {
            used.add(partitioner.partitionOf(insert(1, 0, id)).getAsInt());
        }

        assertThat(used).hasSize(8);
    }

    @Test
    void aTruncateIsABarrier() {
        assertThat(partitioner.partitionOf(truncate(1, 0))).isEmpty();
    }

    @Test
    void aKeyChangeIsABarrierOnlyWhenItMovesTheRowToAnotherPartition() {
        long id = 1;
        int partition = partitioner.partitionOf(insert(1, 0, id)).getAsInt();
        long samePartition = otherIdIn(partition, id);
        long otherPartition = otherIdNotIn(partition);

        assertThat(partitioner.partitionOf(update(2, 0, samePartition, Optional.of(id)))).hasValue(partition);
        assertThat(partitioner.partitionOf(update(2, 0, otherPartition, Optional.of(id)))).isEmpty();
    }

    @Test
    void anUnchangedToastRowWhoseKeyIsEveryColumnSentIsABarrier() {
        assertThat(partitioner.partitionOf(fullIdentityUpdateWithToast(1, 0, 42))).isEmpty();
    }

    @Test
    void anEventWhoseKeyIsIncompleteIsABarrier() {
        // A composite key with a large column left out of the old row: its partition is not known.
        ChangeEvent update = update(2, 0, 42, Optional.empty());
        ChangeEvent partial = new ChangeEvent(update.id(), update.operation(), update.source(), update.key(),
                update.before(), update.after(), update.schemaVersion(), false);

        assertThat(partitioner.partitionOf(update)).isPresent();
        assertThat(partitioner.partitionOf(partial)).isEmpty();
    }

    @Test
    void oneSinglePartitionTakesEverything() {
        EventPartitioner single = new EventPartitioner(1);

        assertThat(single.partitionOf(insert(1, 0, 7))).hasValue(0);
        assertThat(single.partitionOf(update(2, 0, 9, Optional.of(7L)))).hasValue(0);
    }

    private long otherIdIn(int partition, long excluded) {
        for (long id = 2; ; id++) {
            if (id != excluded && partitioner.partitionOf(insert(1, 0, id)).getAsInt() == partition) {
                return id;
            }
        }
    }

    private long otherIdNotIn(int partition) {
        for (long id = 2; ; id++) {
            if (partitioner.partitionOf(insert(1, 0, id)).getAsInt() != partition) {
                return id;
            }
        }
    }
}
