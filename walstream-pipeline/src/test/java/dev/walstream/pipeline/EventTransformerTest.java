package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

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
import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;

class EventTransformerTest {

    private static final TableId USERS = new TableId("public", "users");
    private static final TableId AUDIT = new TableId("public", "audit");
    private static final Lsn COMMIT = Lsn.parse("0/1C244D8");
    private static final byte[] KEY = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

    @Test
    void theIdentityChangesNothing() {
        TransactionBatch batch = batch(update(USERS));

        assertThat(EventTransformer.NONE.isIdentity()).isTrue();
        assertThat(EventTransformer.NONE.apply(batch)).isSameAs(batch);
    }

    @Test
    void dropsTheEventsOfAnExcludedTableButKeepsTheTransaction() {
        EventTransformer transformer = EventTransformer.builder().excludeTable(AUDIT).build();

        TransactionBatch result = transformer.apply(batch(update(USERS), insert(AUDIT, 1)));

        assertThat(result.events()).extracting(event -> event.source().table()).containsExactly(USERS);
        assertThat(result.events().getFirst().id().index()).isZero();
        assertThat(transformer.apply(batch(insert(AUDIT, 1))).events()).isEmpty();
    }

    @Test
    void removesExcludedColumnsFromEveryPartOfTheEvent() {
        EventTransformer transformer = EventTransformer.builder()
                .excludeColumns(USERS, List.of("notes", "bio"))
                .build();

        ChangeEvent event = transformer.apply(update(USERS)).orElseThrow();

        assertThat(event.after().orElseThrow().values()).containsOnlyKeys("id", "email");
        assertThat(event.after().orElseThrow().unchangedToast()).isEmpty();
        assertThat(event.before().orElseThrow().values()).containsOnlyKeys("id", "email");
    }

    @Test
    void aSchemaChangeListsTheColumnsAsTheRowsWillNameThem() {
        EventTransformer transformer = EventTransformer.builder()
                .excludeColumns(USERS, List.of("notes"))
                .renameColumn(USERS, "email", "mail")
                .maskColumns(USERS, List.of("bio"), Masking.redact())
                .build();
        ChangeEvent schema = ChangeEvent.schemaChange(new EventId(COMMIT, 0), source(USERS), 2, List.of(
                new ColumnSchema("id", 23, -1, true), new ColumnSchema("email", 25, -1, false),
                new ColumnSchema("notes", 25, -1, false), new ColumnSchema("bio", 25, -1, false)));

        ChangeEvent event = transformer.apply(schema).orElseThrow();

        assertThat(event.operation()).isEqualTo(Operation.SCHEMA);
        assertThat(event.columns()).extracting(ColumnSchema::name).containsExactly("id", "mail", "bio");
        assertThat(event.schemaVersion()).isEqualTo(2);
    }

    @Test
    void masksWithAKeyedHashWhereverTheColumnAppears() {
        Masking hash = Masking.hmacSha256(KEY);
        EventTransformer transformer = EventTransformer.builder()
                .maskColumns(USERS, List.of("email", "id"), hash)
                .build();

        ChangeEvent event = transformer.apply(update(USERS)).orElseThrow();

        ColumnValue maskedEmail = event.after().orElseThrow().values().get("email");
        assertThat(maskedEmail).isInstanceOf(TextValue.class);
        assertThat(((TextValue) maskedEmail).value()).hasSize(64).doesNotContain("ana");
        // The same value masks the same way, so keys still identify rows.
        assertThat(event.key().get("id")).isEqualTo(event.after().orElseThrow().values().get("id"));
        assertThat(event.before().orElseThrow().values().get("email")).isEqualTo(maskedEmail);
        assertThat(event.after().orElseThrow().values().get("notes")).isEqualTo(ColumnValue.NULL);
    }

    @Test
    void redactingLeavesNull() {
        EventTransformer transformer = EventTransformer.builder()
                .maskColumns(USERS, List.of("email"), Masking.redact())
                .build();

        assertThat(transformer.apply(update(USERS)).orElseThrow().after().orElseThrow().values().get("email"))
                .isEqualTo(ColumnValue.NULL);
    }

    @Test
    void renamesTablesAndColumnsIncludingUnchangedToast() {
        EventTransformer transformer = EventTransformer.builder()
                .renameTable(USERS, new TableId("crm", "customers"))
                .renameColumn(USERS, "email", "mail")
                .renameColumn(USERS, "bio", "about")
                .build();

        ChangeEvent event = transformer.apply(update(USERS)).orElseThrow();

        assertThat(event.source().table()).isEqualTo(new TableId("crm", "customers"));
        assertThat(event.after().orElseThrow().values()).containsOnlyKeys("id", "mail", "notes");
        assertThat(event.after().orElseThrow().unchangedToast()).containsExactly("about");
        assertThat(event.id()).isEqualTo(update(USERS).id());
    }

    @Test
    void aRenameThatClashesWithAnotherColumnFailsTheEvent() {
        EventTransformer transformer = EventTransformer.builder().renameColumn(USERS, "email", "notes").build();

        assertThatIllegalStateException().isThrownBy(() -> transformer.apply(update(USERS)))
                .withMessageContaining("notes");
    }

    @Test
    void rejectsRulesThatContradictEachOther() {
        assertThatIllegalArgumentException().isThrownBy(() -> EventTransformer.builder()
                .excludeTable(USERS).renameTable(USERS, AUDIT).build());
        assertThatIllegalArgumentException().isThrownBy(() -> EventTransformer.builder()
                .excludeColumns(USERS, List.of("email")).maskColumns(USERS, List.of("email"), Masking.redact())
                .build());
        assertThatIllegalArgumentException().isThrownBy(() -> EventTransformer.builder()
                .renameColumn(USERS, "email", "x").renameColumn(USERS, "notes", "x").build());
        assertThatIllegalArgumentException().isThrownBy(() -> EventTransformer.builder()
                .renameTable(USERS, new TableId("x", "y")).renameTable(AUDIT, new TableId("x", "y")).build());
        assertThatIllegalArgumentException().isThrownBy(() -> Masking.hmacSha256(new byte[15]));
    }

    @Test
    void hashedTextTellsArraysApart() {
        assertThat(Masking.Hash.text(new ColumnValue.ArrayValue(List.of(new TextValue("a,b")))))
                .isNotEqualTo(Masking.Hash.text(new ColumnValue.ArrayValue(
                        List.of(new TextValue("a"), new TextValue("b")))));
        assertThat(Masking.Hash.text(new IntegerValue(7))).isEqualTo("7");
    }

    private static TransactionBatch batch(ChangeEvent... events) {
        return new TransactionBatch(762, COMMIT, new Lsn(COMMIT.value() + 0x30), Instant.EPOCH, List.of(events));
    }

    /** An update of users with REPLICA IDENTITY FULL; {@code bio} is unchanged TOAST. */
    private static ChangeEvent update(TableId table) {
        SequencedMap<String, ColumnValue> before = new LinkedHashMap<>();
        before.put("id", new IntegerValue(7));
        before.put("email", new TextValue("ana@example.com"));
        before.put("notes", new TextValue("old"));
        SequencedMap<String, ColumnValue> after = new LinkedHashMap<>(before);
        after.put("notes", ColumnValue.NULL);
        SequencedMap<String, ColumnValue> key = new LinkedHashMap<>(Map.of("id", new IntegerValue(7)));
        return new ChangeEvent(new EventId(COMMIT, 0), Operation.UPDATE, source(table), key,
                Optional.of(Row.of(before)), Optional.of(new Row(after, List.of("bio"))), 1);
    }

    private static ChangeEvent insert(TableId table, int index) {
        SequencedMap<String, ColumnValue> row = new LinkedHashMap<>(Map.of("id", new IntegerValue(1)));
        return new ChangeEvent(new EventId(COMMIT, index), Operation.INSERT, source(table), row, Optional.empty(),
                Optional.of(Row.of(row)), 1);
    }

    private static SourceInfo source(TableId table) {
        return new SourceInfo("db", table, COMMIT, 762, Instant.EPOCH, false);
    }
}
