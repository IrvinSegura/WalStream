package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SnapshotAssemblerTest {

    private static final Lsn CONSISTENT_POINT = Lsn.parse("0/1C24508");
    private static final Instant TAKEN_AT = Instant.parse("2026-11-25T10:00:00Z");
    private static final TableSchema ITEMS = new TableSchema(new TableId("public", "items"), 1, List.of(
            new ColumnSchema("id", 23, -1, true), new ColumnSchema("name", 25, -1, false),
            new ColumnSchema("price", 1700, -1, false)));
    private static final TableSchema TAGS = new TableSchema(new TableId("public", "tags"), 1, List.of(
            new ColumnSchema("tag", 25, -1, true)));

    private final SnapshotAssembler assembler =
            new SnapshotAssembler("pricemonitor", new TypeConverter(), CONSISTENT_POINT, TAKEN_AT, 2);

    @Test
    void turnsRowsIntoTypedReadEventsInBatches() {
        assertThat(assembler.add(ITEMS, List.of("1", "lamp", "19.90"))).isEmpty();
        TransactionBatch first = assembler.add(ITEMS, Arrays.asList("2", null, "5.00")).orElseThrow();
        assertThat(assembler.add(TAGS, List.of("new"))).isEmpty();
        TransactionBatch last = assembler.flush().orElseThrow();

        assertThat(first.events()).hasSize(2);
        ChangeEvent lamp = first.events().getFirst();
        assertThat(lamp.operation()).isEqualTo(Operation.READ);
        assertThat(lamp.after().orElseThrow().values()).containsExactly(
                Map.entry("id", new IntegerValue(1)), Map.entry("name", new TextValue("lamp")),
                Map.entry("price", new TextValue("19.90")));
        assertThat(lamp.key()).containsExactly(Map.entry("id", new IntegerValue(1)));
        assertThat(lamp.before()).isEmpty();
        assertThat(first.events().get(1).after().orElseThrow().values().get("name")).isEqualTo(ColumnValue.NULL);
        assertThat(lamp.source().snapshot()).isTrue();
        assertThat(lamp.source().xid()).isEqualTo(SnapshotAssembler.SNAPSHOT_XID);
        assertThat(lamp.source().commitTime()).isEqualTo(TAKEN_AT);
        assertThat(last.events().getFirst().source().table()).isEqualTo(TAGS.table());
        assertThat(assembler.flush()).isEmpty();
        assertThat(assembler.rowCount()).isEqualTo(3);
    }

    @Test
    void idsSortJustBeforeTheConsistentPointAndCountAcrossTheSnapshot() {
        assertThat(assembler.add(ITEMS, List.of("1", "a", "1"))).isEmpty();
        TransactionBatch batch = assembler.add(ITEMS, List.of("2", "b", "2")).orElseThrow();
        assembler.add(ITEMS, List.of("3", "c", "3"));
        TransactionBatch next = assembler.flush().orElseThrow();

        assertThat(batch.events()).extracting(event -> event.id().toString())
                .containsExactly("0/1C24507:0", "0/1C24507:1");
        assertThat(next.events().getFirst().id().toString()).isEqualTo("0/1C24507:2");
        // Delivering a batch confirms only where the slot already starts.
        assertThat(batch.endLsn()).isEqualTo(CONSISTENT_POINT);
        assertThat(batch.commitLsn()).isEqualTo(new Lsn(CONSISTENT_POINT.value() - 1));
        assertThat(batch.events().getFirst().id().commitLsn()).isLessThan(CONSISTENT_POINT);
    }

    @Test
    void rejectsAValueThatDoesNotMatchItsType() {
        assertThatIllegalArgumentException().isThrownBy(() -> assembler.add(ITEMS, List.of("one", "a", "1")))
                .withMessageContaining("public.items.id");
    }

    @Test
    void rejectsImpossibleSettings() {
        assertThatIllegalArgumentException().isThrownBy(
                () -> new SnapshotAssembler("db", new TypeConverter(), Lsn.ZERO, TAKEN_AT, 1));
        assertThatIllegalArgumentException().isThrownBy(
                () -> new SnapshotAssembler("db", new TypeConverter(), CONSISTENT_POINT, TAKEN_AT, 0));
    }
}
