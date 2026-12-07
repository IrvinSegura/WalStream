package dev.walstream.cli;

import dev.walstream.postgres.PgjdbcConnectionFactory;
import dev.walstream.postgres.SlotInfo;
import dev.walstream.postgres.SlotManager;
import dev.walstream.postgres.SourceConfig;
import java.io.PrintWriter;
import java.sql.Connection;
import java.util.Optional;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Spec;

@Command(name = "slot", description = "Inspect or drop the replication slot.",
        subcommands = {SlotCommand.Status.class, SlotCommand.Drop.class})
final class SlotCommand {

    @Command(name = "status", description = "Show the slot's position and how much WAL it retains.")
    static final class Status implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Mixin
        ConnectionOptions connection;

        @Override
        public Integer call() throws Exception {
            SourceConfig config = connection.toConfig(spec);
            PrintWriter out = spec.commandLine().getOut();
            try (Connection db = PgjdbcConnectionFactory.openRegular(config)) {
                Optional<SlotInfo> slot = new SlotManager(db).findSlot(config.slot());
                if (slot.isEmpty()) {
                    spec.commandLine().getErr().println("Slot " + config.slot() + " does not exist");
                    return ExitCodes.SETUP_ERROR;
                }
                SlotInfo info = slot.get();
                out.printf("slot           %s (%s, %s) in database %s%n",
                        info.name(), info.type(), info.plugin(), info.database());
                out.printf("active         %s%n", info.active());
                out.printf("confirmed      %s%n", info.confirmedFlushLsn());
                out.printf("restart        %s%n", info.restartLsn());
                out.printf("wal status     %s%n", info.walStatus());
                out.printf("lag            %,d bytes%n", info.lagBytes());
                out.printf("retained WAL   %,d bytes%n", info.retainedWalBytes());
            }
            return ExitCodes.OK;
        }
    }

    @Command(name = "drop", description = "Drop the slot so PostgreSQL stops retaining WAL for it."
            + " The position is lost.")
    static final class Drop implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Mixin
        ConnectionOptions connection;

        @Override
        public Integer call() throws Exception {
            SourceConfig config = connection.toConfig(spec);
            try (Connection db = PgjdbcConnectionFactory.openRegular(config)) {
                if (!new SlotManager(db).dropSlot(config.slot())) {
                    spec.commandLine().getErr().println("Slot " + config.slot() + " does not exist");
                    return ExitCodes.SETUP_ERROR;
                }
            }
            spec.commandLine().getOut().println("Dropped slot " + config.slot());
            return ExitCodes.OK;
        }
    }
}
