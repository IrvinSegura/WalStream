package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.schema.TableId;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TableChunkReaderTest {

    private static final TableId ITEMS = new TableId("public", "Items");

    @Test
    void theFirstChunkReadsFromTheStartInKeyOrder() {
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("id", "val"), List.of("id"), false, false))
                .isEqualTo("SELECT \"id\", \"val\" FROM ONLY \"public\".\"Items\" ORDER BY \"id\" LIMIT ?");
    }

    @Test
    void theNextChunkComparesTheWholeKeyAsARow() {
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("a", "b", "val"), List.of("a", "b"), false, true))
                .isEqualTo("SELECT \"a\", \"b\", \"val\" FROM ONLY \"public\".\"Items\""
                        + " WHERE (\"a\", \"b\") > (?, ?) ORDER BY \"a\", \"b\" LIMIT ?");
    }

    @Test
    void onlyTheRowsThePublicationsFilterAcceptsAreRead() {
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("id"), TableChunkReader.Key.byName(List.of("id")), false,
                Optional.empty(), Optional.of("(id > 10)")))
                .isEqualTo("SELECT \"id\" FROM ONLY \"public\".\"Items\" WHERE ((id > 10)) ORDER BY \"id\" LIMIT ?");
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("id"), TableChunkReader.Key.byName(List.of("id")), false,
                Optional.of(0), Optional.of("(id > 10) OR true")))
                .isEqualTo("SELECT \"id\" FROM ONLY \"public\".\"Items\" WHERE ((id > 10) OR true)"
                        + " AND (\"id\") > (?) ORDER BY \"id\" LIMIT ?");
    }

    @Test
    void aKeyOrderedByAnExtensionsClassIsReadOneBranchAtATimeByItsOperators() {
        TableChunkReader.KeyOperators citext = TableChunkReader.KeyOperators.of(
                List.of("public", "public", "public"), List.of("<", "=", ">"), "public", "citext");
        TableChunkReader.KeyOperators int4 = TableChunkReader.KeyOperators.inCatalog(
                List.of("pg_catalog", "pg_catalog", "pg_catalog"), List.of("<", "=", ">"));
        TableChunkReader.Key key = new TableChunkReader.Key(List.of("email", "n"), List.of(citext, int4));
        String orderBy = " ORDER BY \"email\"::\"public\".\"citext\" USING OPERATOR(\"public\".<),"
                + " \"n\" USING OPERATOR(\"pg_catalog\".<) LIMIT ?";

        assertThat(key.branches()).containsExactly(1, 0);
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("email", "n"), key, false, Optional.of(1), Optional.empty()))
                .isEqualTo("SELECT \"email\", \"n\" FROM ONLY \"public\".\"Items\" WHERE"
                        + " \"email\"::\"public\".\"citext\" OPERATOR(\"public\".=) ?::\"public\".\"citext\""
                        + " AND \"n\" OPERATOR(\"pg_catalog\".>) ?" + orderBy);
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("email", "n"), key, false, Optional.of(0), Optional.empty()))
                .isEqualTo("SELECT \"email\", \"n\" FROM ONLY \"public\".\"Items\" WHERE"
                        + " \"email\"::\"public\".\"citext\" OPERATOR(\"public\".>) ?::\"public\".\"citext\"" + orderBy);
        assertThat(TableChunkReader.Key.byName(List.of("a", "b")).branches()).containsExactly(1);
        assertThatIllegalArgumentException().isThrownBy(() -> TableChunkReader.chunkQuery(ITEMS, List.of("a", "b"),
                TableChunkReader.Key.byName(List.of("a", "b")), false, Optional.of(0), Optional.empty()));
    }

    @Test
    void anOperatorNameThatIsNotOneIsRefused() {
        assertThatIllegalArgumentException().isThrownBy(() -> TableChunkReader.KeyOperators.of(
                List.of("s", "s", "s"), List.of("<", "=", "); DROP TABLE t; --"), "s", "t"));
    }

    @Test
    void aPartitionedTableIsReadThroughItsPartitions() {
        assertThat(TableChunkReader.chunkQuery(ITEMS, List.of("id"), List.of("id"), true, false))
                .startsWith("SELECT \"id\" FROM \"public\".\"Items\" ORDER BY");
    }

    @Test
    void namesAreQuotedSoTheyCannotEndTheQuery() {
        assertThat(TableChunkReader.chunkQuery(new TableId("public", "x\"; DROP TABLE t; --"), List.of("id"),
                List.of("id"), false, false))
                .contains("FROM ONLY \"public\".\"x\"\"; DROP TABLE t; --\"");
    }
}
