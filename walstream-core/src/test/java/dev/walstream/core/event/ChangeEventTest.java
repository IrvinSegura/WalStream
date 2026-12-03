package dev.walstream.core.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ColumnValue.FloatValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.schema.TableId;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;

class ChangeEventTest {

    private static final Lsn LSN = Lsn.parse("0/1A2B3C40");
    private static final SourceInfo SOURCE = new SourceInfo("db", new TableId("public", "items"), LSN, 1,
            Instant.EPOCH, false);
    private static final Optional<Row> ROW = Optional.of(Row.of(id(1)));

    @Test
    void idsReadAsLsnAndIndexAndSortInCommitOrder() {
        EventId first = new EventId(LSN, 9);
        EventId second = new EventId(LSN, 10);
        EventId later = new EventId(Lsn.parse("FFFFFFFF/0"), 0);

        assertThat(first).hasToString("0/1A2B3C40:9");
        assertThat(List.of(later, second, first).stream().sorted()).containsExactly(first, second, later);
        assertThatIllegalArgumentException().isThrownBy(() -> new EventId(LSN, -1));
    }

    @Test
    void eachOperationHasTheRowsItNeeds() {
        assertThat(event(Operation.INSERT, Optional.empty(), ROW).after()).isEqualTo(ROW);
        assertThat(event(Operation.UPDATE, Optional.empty(), ROW).before()).isEmpty();
        assertThat(event(Operation.UPDATE, ROW, ROW).before()).isEqualTo(ROW);
        assertThat(event(Operation.DELETE, ROW, Optional.empty()).before()).isEqualTo(ROW);

        assertThatIllegalArgumentException().isThrownBy(() -> event(Operation.INSERT, ROW, ROW))
                .withMessage("A INSERT event needs an after and no before");
        assertThatIllegalArgumentException().isThrownBy(() -> event(Operation.UPDATE, ROW, Optional.empty()));
        assertThatIllegalArgumentException().isThrownBy(() -> event(Operation.DELETE, ROW, ROW));
        assertThatIllegalArgumentException().isThrownBy(() -> event(Operation.TRUNCATE, Optional.empty(), ROW));
        assertThatIllegalArgumentException().isThrownBy(() -> new ChangeEvent(new EventId(LSN, 0), Operation.TRUNCATE,
                SOURCE, id(1), Optional.empty(), Optional.empty(), 1));
    }

    @Test
    void isImmutable() {
        SequencedMap<String, ColumnValue> key = id(1);
        ChangeEvent event = new ChangeEvent(new EventId(LSN, 0), Operation.INSERT, SOURCE, key, Optional.empty(), ROW, 1);
        key.put("other", ColumnValue.NULL);

        assertThat(event.key()).containsOnlyKeys("id");
        assertThat(event.unchangedToast()).isEmpty();
    }

    @Test
    void rowsKeepTheColumnOrderAndRefuseContradictions() {
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        values.put("z", ColumnValue.NULL);
        values.put("a", new IntegerValue(1));
        List<String> toast = new ArrayList<>(List.of("body"));

        Row row = new Row(values, toast);
        toast.clear();

        assertThat(row.values().sequencedKeySet()).containsExactly("z", "a");
        assertThat(row.unchangedToast()).containsExactly("body");
        assertThatIllegalArgumentException().isThrownBy(() -> new Row(values, List.of("a")));
        values.put("missing", null);
        assertThatNullPointerException().isThrownBy(() -> Row.of(values)).withMessageContaining("ColumnValue.NULL");
    }

    @Test
    void floatValuesAreFinite() {
        assertThatIllegalArgumentException().isThrownBy(() -> new FloatValue(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> new FloatValue(Double.POSITIVE_INFINITY));
    }

    private static ChangeEvent event(Operation operation, Optional<Row> before, Optional<Row> after) {
        return new ChangeEvent(new EventId(LSN, 0), operation, SOURCE, id(1), before, after, 1);
    }

    private static SequencedMap<String, ColumnValue> id(long id) {
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        values.put("id", new IntegerValue(id));
        return values;
    }
}
