package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.schema.TableId;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PublicationInfoTest {

    private static final TableId PRODUCTS = TableId.parse("products");
    private static final TableId PRICES = TableId.parse("prices");

    @Test
    void publishesOnlyItsTables() {
        PublicationInfo publication = new PublicationInfo("walstream_pub", false, Set.of(PRODUCTS));

        assertThat(publication.publishes(PRODUCTS)).isTrue();
        assertThat(publication.publishes(PRICES)).isFalse();
    }

    @Test
    void forAllTablesPublishesEveryTable() {
        assertThat(new PublicationInfo("all_pub", true, Set.of()).publishes(PRICES)).isTrue();
    }

    @Test
    void keepsItsOwnCopyOfTheTables() {
        Set<TableId> tables = new HashSet<>(Set.of(PRODUCTS));
        PublicationInfo publication = new PublicationInfo("walstream_pub", false, tables);

        tables.add(PRICES);

        assertThat(publication.tables()).containsExactly(PRODUCTS);
    }
}
