package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.connect;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.schema.TableId;
import dev.walstream.postgres.PublicationInfo;
import dev.walstream.postgres.PublicationManager;
import dev.walstream.postgres.TableStatus;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class PublicationManagerIT {

    private Connection connection;
    private PublicationManager publications;

    @BeforeEach
    void openConnection() throws Exception {
        connection = connect();
        publications = new PublicationManager(connection);
    }

    @AfterEach
    void closeConnection() throws Exception {
        connection.close();
    }

    @Test
    void createsAndReadsAPublication() throws Exception {
        execute("CREATE TABLE pub_a (id int PRIMARY KEY)", "CREATE TABLE pub_b (id int PRIMARY KEY)");
        List<TableId> tables = List.of(TableId.parse("pub_a"), TableId.parse("public.pub_b"));

        publications.createPublication("pub_ab", tables);
        PublicationInfo publication = publications.findPublication("pub_ab").orElseThrow();

        assertThat(publication.allTables()).isFalse();
        assertThat(publication.tables()).containsExactlyInAnyOrderElementsOf(tables);
        assertThat(publication.publishes(TableId.parse("other"))).isFalse();
        assertThat(publications.findPublication("no_such_publication")).isEmpty();
    }

    @Test
    void quotesIdentifiersInsteadOfInterpolatingThem() throws Exception {
        execute("CREATE TABLE \"Mixed \"\"Case\"\"\" (id int PRIMARY KEY)");
        TableId table = new TableId("public", "Mixed \"Case\"");

        publications.createPublication("pub_quoted", List.of(table));

        assertThat(publications.findPublication("pub_quoted").orElseThrow().tables()).containsExactly(table);
    }

    @Test
    void reportsTablesThatCannotBePublished() throws Exception {
        execute(
                "CREATE TABLE ri_pk (id int PRIMARY KEY)",
                "CREATE TABLE ri_none (id int)",
                "CREATE TABLE ri_full (id int)",
                "ALTER TABLE ri_full REPLICA IDENTITY FULL",
                "CREATE TABLE ri_index (id int NOT NULL)",
                "CREATE UNIQUE INDEX ri_index_id ON ri_index (id)",
                "ALTER TABLE ri_index REPLICA IDENTITY USING INDEX ri_index_id",
                "CREATE TABLE ri_nothing (id int PRIMARY KEY)",
                "ALTER TABLE ri_nothing REPLICA IDENTITY NOTHING");

        Map<TableId, TableStatus> statuses = publications.checkTables(List.of(
                TableId.parse("ri_pk"), TableId.parse("ri_none"), TableId.parse("ri_full"),
                TableId.parse("ri_index"), TableId.parse("ri_nothing"), TableId.parse("ri_missing")));

        assertThat(statuses).containsExactly(
                Map.entry(TableId.parse("ri_pk"), TableStatus.READY),
                Map.entry(TableId.parse("ri_none"), TableStatus.NO_REPLICA_IDENTITY),
                Map.entry(TableId.parse("ri_full"), TableStatus.READY),
                Map.entry(TableId.parse("ri_index"), TableStatus.READY),
                Map.entry(TableId.parse("ri_nothing"), TableStatus.NO_REPLICA_IDENTITY),
                Map.entry(TableId.parse("ri_missing"), TableStatus.NOT_FOUND));
    }
}
