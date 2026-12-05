package dev.walstream.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.walstream.core.schema.ColumnSchema;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.schema.TableSchema;
import dev.walstream.pgoutput.PgOutputMessage.Relation;
import dev.walstream.pgoutput.PgOutputMessage.Relation.Column;
import dev.walstream.pgoutput.ReplicaIdentity;
import java.util.List;
import org.junit.jupiter.api.Test;

class SchemaRegistryTest {

    private static final long ITEMS = 16_391;
    private static final List<Column> COLUMNS = List.of(new Column(true, "id", 23, -1), new Column(false, "name", 25, -1));

    private final SchemaRegistry registry = new SchemaRegistry();

    @Test
    void namesTheColumnsOfARelation() {
        TableSchema schema = registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));

        assertThat(schema).isEqualTo(new TableSchema(new TableId("public", "items"), 1, List.of(
                new ColumnSchema("id", 23, -1, true), new ColumnSchema("name", 25, -1, false))));
        assertThat(registry.schema(ITEMS)).isSameAs(schema);
    }

    @Test
    void keepsTheVersionWhenTheServerRepeatsARelation() {
        TableSchema first = registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));

        TableSchema again = registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));

        assertThat(again).isSameAs(first);
    }

    @Test
    void raisesTheVersionWhenTheColumnsChange() {
        registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));
        List<Column> added = List.of(COLUMNS.get(0), COLUMNS.get(1), new Column(false, "note", 25, -1));
        List<Column> retyped = List.of(COLUMNS.get(0), COLUMNS.get(1), new Column(false, "note", 1043, 104));

        assertThat(registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, added)).version()).isEqualTo(2);
        assertThat(registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, retyped)).version()).isEqualTo(3);
        assertThat(registry.schema(ITEMS).version()).isEqualTo(3);
    }

    @Test
    void raisesTheVersionWhenTheReplicaIdentityChangesTheKeys() {
        registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));
        List<Column> allKeys = List.of(COLUMNS.get(0), new Column(true, "name", 25, -1));

        assertThat(registry.register(relation(ITEMS, "items", ReplicaIdentity.FULL, allKeys)).version()).isEqualTo(2);
    }

    @Test
    void aRecreatedTableContinuesItsNamesVersions() {
        registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));
        long recreated = 16_500;

        TableSchema schema = registry.register(relation(recreated, "items", ReplicaIdentity.DEFAULT,
                List.of(new Column(true, "id", 20, -1))));

        assertThat(schema.version()).isEqualTo(2);
        assertThat(registry.schema(recreated)).isSameAs(schema);
    }

    @Test
    void versionsEachTableOnItsOwn() {
        registry.register(relation(ITEMS, "items", ReplicaIdentity.DEFAULT, COLUMNS));

        assertThat(registry.register(relation(ITEMS + 1, "other", ReplicaIdentity.DEFAULT, COLUMNS)).version()).isEqualTo(1);
    }

    @Test
    void refusesAnUnknownRelation() {
        assertThatIllegalStateException().isThrownBy(() -> registry.schema(ITEMS))
                .withMessageContaining("before its Relation message");
    }

    private static Relation relation(long oid, String name, ReplicaIdentity identity, List<Column> columns) {
        return new Relation(oid, "public", name, identity, columns);
    }
}
