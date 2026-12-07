package dev.walstream.cli;

import dev.walstream.server.WalStreamApplication;
import dev.walstream.server.config.ConfigLoader;
import dev.walstream.server.config.WalStreamConfig;
import dev.walstream.sinks.DeliveryException;
import dev.walstream.sinks.stdout.StdoutSink;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(name = "run",
        description = "Run WalStream as configured in a YAML file: take the initial snapshot if configured, stream"
                + " the slot to every sink, confirm what they all delivered, write heartbeats, and serve the admin"
                + " API and Prometheus metrics. Stops cleanly on Ctrl+C.")
final class RunCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Option(names = {"-c", "--config"}, required = true, paramLabel = "FILE",
            description = "The configuration, such as walstream.yml; see deploy/walstream.yml.")
    Path configFile;

    @Override
    public Integer call() throws Exception {
        WalStreamConfig config = ConfigLoader.load(configFile, System::getenv);
        PrintWriter err = spec.commandLine().getErr();
        try (WalStreamApplication application =
                WalStreamApplication.open(config, spec.commandLine().getOut(), err, System::getenv)) {
            // Banner and warnings on stderr, so a stdout sink's output stays pure JSON Lines.
            err.printf("Streaming slot %s (publication %s) to %d sink(s)%s. Press Ctrl+C to stop.%n",
                    config.source().slot(), config.source().publication(), config.sinks().size(),
                    config.capture().initialSnapshot() ? ", after a snapshot of the tables if the slot is new" : "");
            application.adminAddress().ifPresent(address ->
                    err.printf("Admin API and metrics on %s%n", describe(address)));
            err.flush();
            // Closed inside, so that on Ctrl+C or SIGTERM the JVM waits for the sinks to close too.
            StreamLoop.untilStopped(application::stop, application::run, application);
        } catch (DeliveryException e) {
            if (e.getCause() instanceof StdoutSink.OutputClosedException) {
                return ExitCodes.OUTPUT_CLOSED;
            }
            throw e;
        }
        return ExitCodes.OK;
    }

    /** The admin address as a URL, or the port on every interface when it listens on all of them. */
    static String describe(InetSocketAddress address) {
        if (address.getAddress() != null && address.getAddress().isAnyLocalAddress()) {
            return "port " + address.getPort() + " on every interface";
        }
        String host = address.getHostString();
        return "http://" + (host.contains(":") ? "[" + host + "]" : host) + ":" + address.getPort();
    }
}
