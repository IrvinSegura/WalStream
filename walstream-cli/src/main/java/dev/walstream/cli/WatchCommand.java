package dev.walstream.cli;

import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.DeliveryException;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.stdout.StdoutSink;
import java.util.List;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Spec;

@Command(name = "watch",
        description = "Stream the slot and print every change as one line of JSON, a transaction at a time,"
                + " with typed values. Without --confirm nothing is confirmed, so the slot does not advance.")
final class WatchCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Mixin
    ConnectionOptions connection;

    @Mixin
    StreamOptions stream;

    @Mixin
    TransformOptions transforms;

    @Option(names = "--confirm",
            description = "Confirm each transaction to PostgreSQL once it is written to stdout, so the slot advances"
                    + " and the next run resumes after it, and write heartbeats so it advances on a quiet database"
                    + " too. A crash of watch may print the last transactions again, never skip one; but a"
                    + " transaction written into a pipe counts as printed, so if the reading program dies the"
                    + " lines still in the pipe are lost. For delivery to a program, use `run` with a file or"
                    + " network sink.")
    boolean confirm;

    @Option(names = "--int8-as-string",
            description = "Print int8 (bigint) values as JSON strings, which JavaScript reads exactly; as numbers,"
                    + " it rounds those above 2^53.")
    boolean int8AsString;

    @Option(names = "--snapshot",
            description = "If the slot does not exist yet, create it with a snapshot of the published tables and print"
                    + " every row (op \"r\") before streaming, with nothing missed or repeated in between. A snapshot"
                    + " left unfinished is started over. Create the publication with `init --no-slot` first.")
    boolean snapshot;

    // Heartbeats only move the slot when what they follow is confirmed; the silence timeout
    // protects the stream either way.
    private CaptureOptions options() {
        CaptureOptions options = CaptureOptions.of(stream.startLsn, confirm, stream.limit).withInitialSnapshot(snapshot)
                .withInt8AsString(int8AsString);
        return confirm
                ? options.withHeartbeat(CaptureOptions.DEFAULT_HEARTBEAT_INTERVAL, CaptureOptions.DEFAULT_SILENCE_TIMEOUT)
                : options;
    }

    @Override
    public Integer call() throws Exception {
        stream.validate(spec);
        EventTransformer transformer = transforms.toTransformer(spec);
        if (snapshot && !stream.startLsn.equals(Lsn.ZERO)) {
            throw new ParameterException(spec.commandLine(),
                    "--snapshot starts where the slot starts; it cannot be combined with --start-lsn");
        }
        SourceConfig config = stream.source(spec, connection.toConfig(spec));
        CaptureEngine engine = new CaptureEngine(config, List.of(SinkConfig.of(new StdoutSink(spec.commandLine().getOut()))),
                transformer, options());
        // The banner goes to stderr so that stdout is pure JSON Lines (watch | jq).
        StreamLoop.printBanner(spec.commandLine().getErr(), config, stream.startLsn,
                (snapshot ? ", after a snapshot of the tables if the slot is new" : "")
                        + (confirm ? ", confirming what is printed" : ""));
        try {
            StreamLoop.untilStopped(engine::stop, engine::run);
        } catch (DeliveryException e) {
            if (e.getCause() instanceof StdoutSink.OutputClosedException) {
                return ExitCodes.OUTPUT_CLOSED;
            }
            throw e;
        }
        return ExitCodes.OK;
    }
}
