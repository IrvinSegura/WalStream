package dev.walstream.cli;

import dev.walstream.pgoutput.HexDump;
import dev.walstream.pgoutput.MessageType;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationSource;
import dev.walstream.postgres.SourceConfig;
import java.io.PrintWriter;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Spec;

@Command(name = "dump",
        description = "Stream the slot and print every raw pgoutput message as a hex dump."
                + " Nothing is confirmed, so the slot does not advance.")
final class DumpCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Mixin
    ConnectionOptions connection;

    @Mixin
    StreamOptions stream;

    /**
     * Streams raw messages on the calling thread, printing each one, until Ctrl+C,
     * {@code --limit} messages, or a closed output.
     */
    @Override
    public Integer call() throws Exception {
        stream.validate(spec);
        SourceConfig config = stream.source(spec, connection.toConfig(spec));
        PrintWriter out = spec.commandLine().getOut();
        StreamLoop.printBanner(out, config, stream.startLsn, "");
        AtomicBoolean outputClosed = new AtomicBoolean();
        AtomicInteger printed = new AtomicInteger();
        try (ReplicationSource source = new ReplicationSource(config)) {
            StreamLoop.untilStopped(source::stop, () -> source.stream(stream.startLsn, (message, control) -> {
                if (!print(out, message)) {
                    outputClosed.set(true);
                    source.stop();
                } else if (stream.limit > 0 && printed.incrementAndGet() >= stream.limit) {
                    source.stop();
                }
            }));
        }
        return outputClosed.get() ? ExitCodes.OUTPUT_CLOSED : ExitCodes.OK;
    }

    // False once the output can no longer be written.
    private static boolean print(PrintWriter out, RawMessage message) {
        String type = MessageType.of(message.type()).map(MessageType::displayName).orElse("Unknown");
        out.printf("%s  %c %-8s %d bytes%n", message.walStart(), message.type(), type, message.size());
        out.print(HexDump.format(message.data()));
        out.println();
        out.flush();
        // PrintWriter swallows I/O errors: a closed pipe (dump | head) shows up here.
        return !out.checkError();
    }
}
