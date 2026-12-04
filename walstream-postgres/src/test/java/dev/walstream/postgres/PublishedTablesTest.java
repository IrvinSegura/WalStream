package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.schema.TableId;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PublishedTablesTest {

    private static final TableId ITEMS = new TableId("public", "items");
    private static final String PLAIN = "";
    private static final String STORED = "s";
    private static final String VIRTUAL = "v";

    @Test
    void withoutAColumnListEveryColumnButTheGeneratedOnesIsSent() {
        PublishedTables.Table table = table(Optional.empty(), false);

        assertThat(PublishedTables.sent(table, "id", PLAIN)).isTrue();
        assertThat(PublishedTables.sent(table, "total", STORED)).isFalse();
        assertThat(PublishedTables.sent(table, "label", VIRTUAL)).isFalse();
    }

    @Test
    void storedGeneratedColumnsAreSentWhenThePublicationSaysSo() {
        PublishedTables.Table table = table(Optional.empty(), true);

        assertThat(PublishedTables.sent(table, "total", STORED)).isTrue();
        assertThat(PublishedTables.sent(table, "label", VIRTUAL)).as("never sent").isFalse();
    }

    @Test
    void aColumnListSendsWhatItLists() {
        PublishedTables.Table table = table(Optional.of(Set.of("id", "total")), false);

        assertThat(PublishedTables.sent(table, "id", PLAIN)).isTrue();
        assertThat(PublishedTables.sent(table, "total", STORED)).isTrue();
        assertThat(PublishedTables.sent(table, "note", PLAIN)).isFalse();
    }

    private static PublishedTables.Table table(Optional<Set<String>> columns, boolean generatedColumns) {
        return new PublishedTables.Table(ITEMS, columns, Optional.empty(), generatedColumns);
    }
}
