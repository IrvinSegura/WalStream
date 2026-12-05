package dev.walstream.sinks;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.schema.TableId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.SequencedMap;

/**
 * Picks the partition of each event, by table and key, so that the changes of one row always go
 * to the same partition and stay in commit order.
 *
 * <p>Some events cannot be placed that way; their whole transaction then becomes a barrier,
 * delivered after everything before it in every partition and before anything after it:
 *
 * <ul>
 *   <li>A {@code TRUNCATE}: it has no key and affects every row of the table.
 *   <li>A change that moves a row from one partition to another, because its key changed (or,
 *       with {@code REPLICA IDENTITY FULL}, where the key is the whole row, any column did). Its
 *       old row is in the event, so its old partition is known.
 *   <li>A change whose key lacks a column ({@link ChangeEvent#keyComplete()} is false): a key
 *       column, say of a composite primary key, kept a large (TOASTed) value that did not change,
 *       so PostgreSQL did not send it. The rest of the key would not hash like the row's other
 *       changes.
 *   <li>A change to a row with unchanged TOAST values whose key covers every column it sent: the
 *       key may be the whole row ({@code FULL}) missing those columns, so it would not hash like
 *       the row's other changes.
 * </ul>
 *
 * <p>Stateless and thread-safe.
 */
final class EventPartitioner {

    private final int partitions;

    EventPartitioner(int partitions) {
        this.partitions = partitions;
    }

    /** The partition of {@code event}; empty if its transaction must be a barrier. */
    OptionalInt partitionOf(ChangeEvent event) {
        SequencedMap<String, ColumnValue> key = event.key();
        if (key.isEmpty() || !event.keyComplete()) {
            return OptionalInt.empty();
        }
        Optional<Row> row = event.operation() == Operation.DELETE ? event.before() : event.after();
        if (row.isPresent() && !row.get().unchangedToast().isEmpty()
                && key.keySet().containsAll(row.get().values().keySet())) {
            return OptionalInt.empty();
        }
        TableId table = event.source().table();
        int partition = partition(table, key);
        if (event.operation() == Operation.UPDATE && event.before().isPresent()) {
            Optional<Map<String, ColumnValue>> oldKey = keyOf(event.before().get(), key);
            if (oldKey.isEmpty() || partition(table, oldKey.get()) != partition) {
                return OptionalInt.empty();
            }
        }
        return OptionalInt.of(partition);
    }

    // The old row's values of the key columns; empty if it lacks one of them.
    private static Optional<Map<String, ColumnValue>> keyOf(Row before, SequencedMap<String, ColumnValue> key) {
        Map<String, ColumnValue> oldKey = new LinkedHashMap<>();
        for (String column : key.keySet()) {
            ColumnValue value = before.values().get(column);
            if (value == null) {
                return Optional.empty();
            }
            oldKey.put(column, value);
        }
        return Optional.of(oldKey);
    }

    // Map.hashCode sums its entries, so column order does not matter; ColumnValue records hash by
    // value. Only consistency within one process matters: partitions are not persisted.
    private int partition(TableId table, Map<String, ColumnValue> key) {
        int hash = 31 * table.hashCode() + key.hashCode();
        return Math.floorMod(hash ^ (hash >>> 16), partitions);
    }
}
