package dev.walstream.postgres;

import dev.walstream.core.schema.TableId;
import java.util.Set;

/**
 * A publication and the tables it publishes.
 *
 * @param name the publication name
 * @param allTables created with {@code FOR ALL TABLES}
 * @param tables the tables it publishes right now
 */
public record PublicationInfo(String name, boolean allTables, Set<TableId> tables) {

    public PublicationInfo {
        tables = Set.copyOf(tables);
    }

    /** True when changes to {@code table} reach the slot through this publication. */
    public boolean publishes(TableId table) {
        return allTables || tables.contains(table);
    }
}
