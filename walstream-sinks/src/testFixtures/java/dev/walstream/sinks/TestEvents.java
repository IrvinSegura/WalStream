package dev.walstream.sinks;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.TextValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;

/** Builds change events and transactions for the sink tests. */
public final class TestEvents {

    public static final Instant TIME = Instant.parse("2026-11-24T19:03:15Z");
    public static final TableId ITEMS = new TableId("public", "items");

    private TestEvents() {}

    public static Lsn commitLsn(long xid) {
        return new Lsn(xid * 0x100);
    }

    public static Lsn endLsn(long xid) {
        return new Lsn(xid * 0x100 + 0x30);
    }

    /** A transaction that inserts a row with each of {@code ids} into {@code items}. */
    public static TransactionBatch inserts(long xid, long... ids) {
        List<ChangeEvent> events = new ArrayList<>();
        for (long id : ids) {
            events.add(insert(xid, events.size(), id));
        }
        return transaction(xid, events);
    }

    public static TransactionBatch transaction(long xid, List<ChangeEvent> events) {
        return new TransactionBatch(xid, commitLsn(xid), endLsn(xid), TIME, events);
    }

    public static ChangeEvent insert(long xid, int index, long id) {
        SequencedMap<String, ColumnValue> row = row(id, "item " + id);
        return new ChangeEvent(new EventId(commitLsn(xid), index), Operation.INSERT, source(xid), key(id),
                Optional.empty(), Optional.of(Row.of(row)), 1);
    }

    /** An update of row {@code id}; with {@code oldId}, one that changed its key from it. */
    public static ChangeEvent update(long xid, int index, long id, Optional<Long> oldId) {
        return new ChangeEvent(new EventId(commitLsn(xid), index), Operation.UPDATE, source(xid), key(id),
                oldId.map(old -> Row.of(key(old))), Optional.of(Row.of(row(id, "changed"))), 1);
    }

    /** An update whose {@code body} is unchanged TOAST and whose key is every column sent. */
    public static ChangeEvent fullIdentityUpdateWithToast(long xid, int index, long id) {
        Row after = new Row(key(id), List.of("body"));
        return new ChangeEvent(new EventId(commitLsn(xid), index), Operation.UPDATE, source(xid), key(id),
                Optional.empty(), Optional.of(after), 1);
    }

    public static ChangeEvent truncate(long xid, int index) {
        return new ChangeEvent(new EventId(commitLsn(xid), index), Operation.TRUNCATE, source(xid),
                new LinkedHashMap<>(), Optional.empty(), Optional.empty(), 1);
    }

    public static SourceInfo source(long xid) {
        return new SourceInfo("db", ITEMS, commitLsn(xid), xid, TIME, false);
    }

    private static SequencedMap<String, ColumnValue> key(long id) {
        SequencedMap<String, ColumnValue> key = new LinkedHashMap<>();
        key.put("id", new IntegerValue(id));
        return key;
    }

    private static SequencedMap<String, ColumnValue> row(long id, String name) {
        SequencedMap<String, ColumnValue> row = key(id);
        row.put("name", new TextValue(name));
        return row;
    }
}
