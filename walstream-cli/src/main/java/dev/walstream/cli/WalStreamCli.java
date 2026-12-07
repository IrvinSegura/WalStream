package dev.walstream.cli;

import dev.walstream.postgres.ReplicationSetupException;
import dev.walstream.server.config.ConfigException;
import dev.walstream.sinks.DeliveryException;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.logging.Level;
import java.util.logging.Logger;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.IVersionProvider;

@Command(name = "walstream", mixinStandardHelpOptions = true, versionProvider = WalStreamCli.Version.class,
        description = "Change data capture for PostgreSQL, read from the write-ahead log.",
        subcommands = {InitCommand.class, RunCommand.class, WatchCommand.class, DumpCommand.class, SlotCommand.class,
            CommandLine.HelpCommand.class})
public final class WalStreamCli {

    // The Kafka client logs every setting and connection at INFO; only its warnings go to stderr.
    // Held here: java.util.logging keeps loggers only weakly, and a collected one forgets its level.
    private static final Logger KAFKA_LOGS = Logger.getLogger("org.apache.kafka");

    private WalStreamCli() {}

    public static void main(String[] args) {
        KAFKA_LOGS.setLevel(Level.WARNING);
        CommandLine cli = commandLine();
        cli.setOut(utf8Writer(new FileOutputStream(FileDescriptor.out)));
        System.exit(cli.execute(args));
    }

    /**
     * A writer for standard output that encodes UTF-8 and reports write errors.
     *
     * <p>Not over {@code System.out}: it encodes with the console's code page, which on Windows
     * silently turns other characters into '?', and as a {@code PrintStream} it swallows write
     * errors, so a full disk or a closed pipe would never show up in {@link PrintWriter#checkError()}
     * and {@code watch --confirm} would confirm output that was lost.
     */
    static PrintWriter utf8Writer(OutputStream out) {
        return new PrintWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8), true);
    }

    /** The configured command line, without running it; used by main and by tests. */
    public static CommandLine commandLine() {
        return new CommandLine(new WalStreamCli())
                .setExecutionExceptionHandler(WalStreamCli::handle)
                // picocli asks this for invalid arguments too; anything else reaching it is an
                // unexpected exception that handle() rethrew with its trace.
                .setExitCodeExceptionMapper(exception -> exception instanceof CommandLine.ParameterException
                        ? ExitCodes.USAGE
                        : ExitCodes.INTERNAL_ERROR);
    }

    // Expected failures get a one-line message; anything else keeps its stack trace.
    private static int handle(Exception e, CommandLine command, CommandLine.ParseResult parseResult)
            throws Exception {
        switch (e) {
            case ConfigException config -> {
                command.getErr().println("error: " + config.getMessage());
                return ExitCodes.USAGE;
            }
            case ReplicationSetupException setup -> command.getErr().println("error: " + setup.getMessage());
            // A sink that failed for good (no dead letter queue, or a fatal error): operational, not a bug.
            case DeliveryException delivery -> command.getErr().println("error: " + delivery.getMessage());
            case SQLException sql -> command.getErr().println(
                    "error: " + sql.getMessage() + " (SQLSTATE " + sql.getSQLState() + ")");
            // Only commands that open files, sinks or ports throw it: a setup problem, not a bug.
            case IOException io -> command.getErr().println("error: " + io.getMessage());
            default -> throw e;
        }
        return ExitCodes.SETUP_ERROR;
    }

    /** The version from the jar manifest, or "development" when run from the IDE. */
    static final class Version implements IVersionProvider {

        @Override
        public String[] getVersion() {
            String version = WalStreamCli.class.getPackage().getImplementationVersion();
            return new String[] {"walstream " + (version != null ? version : "development")};
        }
    }
}
