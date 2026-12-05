package dev.walstream.postgres;

import dev.walstream.core.schema.TableId;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Makes sure the database is ready to stream: tables publishable, publication and slot in place.
 *
 * <p>Safe to run again: existing objects are checked, never changed.
 */
public final class ReplicationSetup {

    private static final String UNLIMITED = "-1";

    private final SlotManager slots;
    private final PublicationManager publications;

    public ReplicationSetup(Connection connection) {
        this.slots = new SlotManager(connection);
        this.publications = new PublicationManager(connection);
    }

    /**
     * What {@link #ensure} found or created.
     *
     * @param publicationCreated the publication did not exist and was created
     * @param slotCreated the slot did not exist and was created
     * @param slot the slot as it is now; empty when it was not to be created and does not exist
     * @param warnings risks that do not stop streaming, such as unlimited WAL retention
     */
    public record Result(boolean publicationCreated, boolean slotCreated, Optional<SlotInfo> slot,
            List<String> warnings) {

        public Result {
            Objects.requireNonNull(slot, "slot");
            warnings = List.copyOf(warnings);
        }
    }

    /**
     * Checks the tables, creates the publication if missing (or checks that it publishes every
     * table) and creates the slot if missing.
     *
     * @throws ReplicationSetupException listing every problem found, before anything is created
     *     for a table problem
     */
    public Result ensure(String publication, String slot, List<TableId> tables) throws SQLException {
        return ensure(publication, slot, tables, true);
    }

    /**
     * Like {@link #ensure(String, String, List)}, but leaves the slot alone unless
     * {@code createSlot}: an initial snapshot ({@link InitialSnapshot}) needs to create the slot
     * itself, at the point it copies the tables.
     */
    public Result ensure(String publication, String slot, List<TableId> tables, boolean createSlot)
            throws SQLException {
        if (tables.isEmpty()) {
            throw new IllegalArgumentException("At least one table is needed");
        }
        List<String> problems = tableProblems(publications.checkTables(tables));
        if (!problems.isEmpty()) {
            throw new ReplicationSetupException(String.join(System.lineSeparator(), problems));
        }

        boolean publicationCreated = false;
        Optional<PublicationInfo> existing = publications.findPublication(publication);
        if (existing.isEmpty()) {
            publications.createPublication(publication, tables);
            publicationCreated = true;
        } else {
            List<TableId> missing = tables.stream().filter(t -> !existing.get().publishes(t)).toList();
            if (!missing.isEmpty()) {
                throw new ReplicationSetupException("Publication " + publication + " does not publish "
                        + missing + "; add them with ALTER PUBLICATION " + publication + " ADD TABLE ...");
            }
        }

        Optional<SlotInfo> existingSlot = slots.findSlot(slot);
        boolean slotCreated = createSlot && existingSlot.isEmpty();
        Optional<SlotInfo> info = createSlot ? Optional.of(slots.ensureSlot(slot)) : existingSlot;

        List<String> warnings = new ArrayList<>();
        if (UNLIMITED.equals(slots.maxSlotWalKeepSize())) {
            warnings.add("max_slot_wal_keep_size is -1: if WalStream stops consuming, the slot keeps WAL"
                    + " until the disk fills up. Set a limit, or drop the slot when it is no longer used.");
        }
        return new Result(publicationCreated, slotCreated, info, warnings);
    }

    private static List<String> tableProblems(Map<TableId, TableStatus> statuses) {
        List<String> problems = new ArrayList<>();
        statuses.forEach((table, status) -> {
            switch (status) {
                case READY -> { }
                case NOT_FOUND -> problems.add("Table " + table + " does not exist");
                case NO_REPLICA_IDENTITY -> problems.add("Table " + table + " has no primary key or replica"
                        + " identity: once published, PostgreSQL would reject its UPDATE and DELETE"
                        + " statements. Add a primary key or run ALTER TABLE ... REPLICA IDENTITY FULL.");
            }
        });
        return problems;
    }
}
