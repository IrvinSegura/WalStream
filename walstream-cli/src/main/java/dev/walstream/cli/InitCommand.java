package dev.walstream.cli;

import dev.walstream.core.schema.TableId;
import dev.walstream.postgres.PgjdbcConnectionFactory;
import dev.walstream.postgres.ReplicationSetup;
import dev.walstream.postgres.SourceConfig;
import java.io.PrintWriter;
import java.sql.Connection;
import java.util.List;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(name = "init", description = "Check the tables, then create the publication and the slot if missing.")
final class InitCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Mixin
    ConnectionOptions connection;

    @Option(names = "--tables", split = ",", required = true, converter = TableIdConverter.class,
            description = "Tables to stream, as schema.table, separated by commas.")
    List<TableId> tables;

    @Option(names = "--no-slot",
            description = "Create only the publication, and leave the slot to `watch --snapshot`, which creates it"
                    + " together with a snapshot of the tables.")
    boolean noSlot;

    @Override
    public Integer call() throws Exception {
        SourceConfig config = connection.toConfig(spec);
        PrintWriter out = spec.commandLine().getOut();
        // Creating a slot waits for the write transactions open at that moment.
        out.println("Checking tables, publication and slot...");
        out.flush();

        ReplicationSetup.Result result;
        try (Connection db = PgjdbcConnectionFactory.openRegular(config)) {
            result = new ReplicationSetup(db).ensure(config.publication(), config.slot(), tables, !noSlot);
        }

        out.println((result.publicationCreated() ? "Created publication " : "Publication ")
                + config.publication() + (result.publicationCreated() ? " for " : " already publishes ") + tables);
        result.slot().ifPresentOrElse(
                slot -> out.println((result.slotCreated() ? "Created slot " : "Slot already exists: ") + slot.name()
                        + ", confirmed position " + slot.confirmedFlushLsn()),
                () -> out.println("Slot " + config.slot() + " not created: `watch --snapshot` creates it"));
        result.warnings().forEach(warning -> spec.commandLine().getErr().println("warning: " + warning));
        return ExitCodes.OK;
    }
}
