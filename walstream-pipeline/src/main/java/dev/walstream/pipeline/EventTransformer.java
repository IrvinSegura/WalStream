package dev.walstream.pipeline;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.Set;

/**
 * Filters, masks and renames events before any sink sees them, the same way for snapshot rows
 * and streamed changes. Rules name tables and columns as they are in PostgreSQL, and apply in
 * this order:
 *
 * <ol>
 *   <li><b>Excluded tables</b>: their events are dropped. Their transactions still pass, maybe
 *       empty, so positions keep moving.
 *   <li><b>Excluded columns</b>: removed from {@code key}, {@code before}, {@code after} and
 *       {@code unchangedToast}. Removing a key column only makes more rows share a key, so the
 *       changes of each row stay in order; masking keeps keys distinct, and is usually better.
 *   <li><b>Masked columns</b>: their values replaced, as their {@link Masking} says, wherever they
 *       appear, the key included.
 *   <li><b>Renamed columns and tables</b>: events name them by their new names.
 * </ol>
 *
 * <p>Event ids do not change: a dropped event leaves a gap in its transaction's numbering.
 *
 * <p>A column rule that names a column its table's rows do not have fails the event rather than
 * let the real column through unmasked: the name may be misspelled, or the column renamed since.
 *
 * <p>Immutable and thread-safe.
 */
public final class EventTransformer {

    /** Changes nothing. */
    public static final EventTransformer NONE = new Builder().build();

    private final Set<TableId> excludedTables;
    private final Map<TableId, TableRules> rules;
    private final Map<TableId, TableId> renamedTables;

    private EventTransformer(Builder builder) {
        this.excludedTables = Set.copyOf(builder.excludedTables);
        Map<TableId, TableRules> built = new HashMap<>();
        builder.rules.forEach((table, rule) -> built.put(table, rule.build()));
        this.rules = Map.copyOf(built);
        this.renamedTables = Map.copyOf(builder.renamedTables);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Whether it changes nothing. */
    public boolean isIdentity() {
        return excludedTables.isEmpty() && rules.isEmpty() && renamedTables.isEmpty();
    }

    /**
     * Every table a rule names, so they can be checked against the tables actually published: a
     * misspelled one would leave the real table's columns unmasked.
     */
    public Set<TableId> tables() {
        Set<TableId> tables = new HashSet<>(excludedTables);
        tables.addAll(rules.keySet());
        tables.addAll(renamedTables.keySet());
        return Set.copyOf(tables);
    }

    /**
     * {@code batch} with every rule applied.
     *
     * @throws IllegalStateException if a renamed column takes the name of another column of its
     *     row, or a column rule names a column the row does not have
     */
    public TransactionBatch apply(TransactionBatch batch) {
        if (isIdentity()) {
            return batch;
        }
        List<ChangeEvent> events = new ArrayList<>(batch.events().size());
        for (ChangeEvent event : batch.events()) {
            apply(event).ifPresent(events::add);
        }
        return new TransactionBatch(batch.xid(), batch.commitLsn(), batch.endLsn(), batch.commitTime(), events);
    }

    /**
     * {@code event} with every rule applied; empty if its table is excluded.
     *
     * @throws IllegalStateException as {@link #apply(TransactionBatch)}
     */
    public Optional<ChangeEvent> apply(ChangeEvent event) {
        TableId table = event.source().table();
        if (excludedTables.contains(table)) {
            return Optional.empty();
        }
        TableRules rule = rules.get(table);
        TableId renamed = renamedTables.get(table);
        if (rule == null && renamed == null) {
            return Optional.of(event);
        }
        SourceInfo source = event.source();
        if (renamed != null) {
            source = new SourceInfo(source.database(), renamed, source.commitLsn(), source.xid(), source.commitTime(),
                    source.snapshot());
        }
        SequencedMap<String, ColumnValue> key = event.key();
        Optional<Row> before = event.before();
        Optional<Row> after = event.after();
        if (rule != null) {
            after.ifPresent(row -> rule.requireNamedColumns(table, row));
            key = rule.values(table, key);
            before = before.map(row -> rule.row(table, row));
            after = after.map(row -> rule.row(table, row));
        }
        List<ColumnSchema> columns = rule == null ? event.columns() : rule.columns(table, event.columns());
        return Optional.of(new ChangeEvent(event.id(), event.operation(), source, key, before, after,
                event.schemaVersion(), event.keyComplete(), columns, event.keyIsWholeRow()));
    }

    /** The column rules of one table. */
    private record TableRules(Set<String> excluded, Map<String, Masking> masked, Map<String, String> renamed) {

        // A row after the change lists every column the table publishes, with a value or as
        // unchanged TOAST.
        void requireNamedColumns(TableId table, Row after) {
            for (Set<String> columns : List.of(excluded, masked.keySet(), renamed.keySet())) {
                for (String column : columns) {
                    if (!after.values().containsKey(column) && !after.unchangedToast().contains(column)) {
                        throw new IllegalStateException("A rule names column " + column + " of " + table
                                + ", which its rows do not have: check its name, as PostgreSQL spells it, or"
                                + " drop the rule if the publication leaves that column out");
                    }
                }
            }
        }

        // A SCHEMA event's columns as the rows will name them: excluded ones out, renamed ones
        // renamed. A rule naming a column that is gone is caught on the next row.
        List<ColumnSchema> columns(TableId table, List<ColumnSchema> columns) {
            List<ColumnSchema> result = new ArrayList<>(columns.size());
            Set<String> names = new HashSet<>();
            for (ColumnSchema column : columns) {
                if (excluded.contains(column.name())) {
                    continue;
                }
                String name = renamed.getOrDefault(column.name(), column.name());
                if (!names.add(name)) {
                    throw new IllegalStateException("Renaming a column of " + table + " to " + name
                            + " clashes with another column of that name");
                }
                result.add(new ColumnSchema(name, column.typeOid(), column.typeModifier(), column.key()));
            }
            return result;
        }

        Row row(TableId table, Row row) {
            List<String> unchangedToast = new ArrayList<>(row.unchangedToast().size());
            for (String column : row.unchangedToast()) {
                if (!excluded.contains(column)) {
                    unchangedToast.add(renamed.getOrDefault(column, column));
                }
            }
            return new Row(values(table, row.values()), unchangedToast);
        }

        SequencedMap<String, ColumnValue> values(TableId table, SequencedMap<String, ColumnValue> values) {
            SequencedMap<String, ColumnValue> result = new LinkedHashMap<>();
            values.forEach((column, value) -> {
                if (excluded.contains(column)) {
                    return;
                }
                Masking masking = masked.get(column);
                String name = renamed.getOrDefault(column, column);
                if (result.putIfAbsent(name, masking == null ? value : masking.mask(value)) != null) {
                    throw new IllegalStateException("Renaming a column of " + table + " to " + name
                            + " clashes with another column of that name");
                }
            });
            return result;
        }
    }

    /** Collects rules; {@link #build()} checks that they fit together. */
    public static final class Builder {

        private final Set<TableId> excludedTables = new HashSet<>();
        private final Map<TableId, RulesBuilder> rules = new LinkedHashMap<>();
        private final Map<TableId, TableId> renamedTables = new LinkedHashMap<>();

        private Builder() {}

        /** Drops every event of {@code table}. */
        public Builder excludeTable(TableId table) {
            excludedTables.add(Objects.requireNonNull(table, "table"));
            return this;
        }

        /** Removes {@code columns} from every event of {@code table}. */
        public Builder excludeColumns(TableId table, Collection<String> columns) {
            RulesBuilder rule = rule(table);
            for (String column : columns) {
                rule.excluded.add(requireColumn(column));
            }
            return this;
        }

        /** Masks {@code columns} of {@code table} with {@code masking}. */
        public Builder maskColumns(TableId table, Collection<String> columns, Masking masking) {
            Objects.requireNonNull(masking, "masking");
            RulesBuilder rule = rule(table);
            for (String column : columns) {
                Masking previous = rule.masked.put(requireColumn(column), masking);
                if (previous != null && previous != masking) {
                    throw new IllegalArgumentException("Column " + table + "." + column + " is masked twice");
                }
            }
            return this;
        }

        /** Names {@code table} {@code newName} in every event. */
        public Builder renameTable(TableId table, TableId newName) {
            Objects.requireNonNull(table, "table");
            Objects.requireNonNull(newName, "newName");
            TableId previous = renamedTables.put(table, newName);
            if (previous != null && !previous.equals(newName)) {
                throw new IllegalArgumentException("Table " + table + " is renamed twice");
            }
            return this;
        }

        /** Names column {@code column} of {@code table} {@code newName} in every event. */
        public Builder renameColumn(TableId table, String column, String newName) {
            RulesBuilder rule = rule(table);
            String previous = rule.renamed.put(requireColumn(column), requireColumn(newName));
            if (previous != null && !previous.equals(newName)) {
                throw new IllegalArgumentException("Column " + table + "." + column + " is renamed twice");
            }
            return this;
        }

        /**
         * @throws IllegalArgumentException if rules contradict each other: an excluded table or
         *     column that also has other rules, two tables or columns renamed to the same name
         */
        public EventTransformer build() {
            for (TableId table : excludedTables) {
                if (rules.containsKey(table) || renamedTables.containsKey(table)) {
                    throw new IllegalArgumentException("Table " + table + " is excluded and has other rules");
                }
            }
            Set<TableId> newTableNames = new HashSet<>();
            for (TableId newName : renamedTables.values()) {
                if (!newTableNames.add(newName)) {
                    throw new IllegalArgumentException("Two tables are renamed to " + newName);
                }
            }
            rules.forEach((table, rule) -> rule.check(table));
            return new EventTransformer(this);
        }

        private RulesBuilder rule(TableId table) {
            return rules.computeIfAbsent(Objects.requireNonNull(table, "table"), ignored -> new RulesBuilder());
        }

        private static String requireColumn(String column) {
            Objects.requireNonNull(column, "column");
            if (column.isBlank()) {
                throw new IllegalArgumentException("A column name must not be blank");
            }
            return column;
        }
    }

    private static final class RulesBuilder {

        private final Set<String> excluded = new HashSet<>();
        private final Map<String, Masking> masked = new HashMap<>();
        private final Map<String, String> renamed = new HashMap<>();

        void check(TableId table) {
            for (String column : excluded) {
                if (masked.containsKey(column) || renamed.containsKey(column)) {
                    throw new IllegalArgumentException("Column " + table + "." + column
                            + " is excluded and has other rules");
                }
            }
            Set<String> newNames = new HashSet<>();
            for (String newName : renamed.values()) {
                if (!newNames.add(newName)) {
                    throw new IllegalArgumentException("Two columns of " + table + " are renamed to " + newName);
                }
            }
        }

        TableRules build() {
            return new TableRules(Set.copyOf(excluded), Map.copyOf(masked), Map.copyOf(renamed));
        }
    }
}
