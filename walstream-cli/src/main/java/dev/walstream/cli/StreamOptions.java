package dev.walstream.cli;

import dev.walstream.core.Lsn;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.postgres.SourceConfig;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/** Options of the commands that stream the slot without confirming anything. */
final class StreamOptions {

    @Option(names = "--start-lsn", defaultValue = "0/0", converter = LsnConverter.class,
            description = "Start position; 0/0 resumes from the slot's confirmed position. Default: ${DEFAULT-VALUE}")
    Lsn startLsn;

    @Option(names = "--limit", defaultValue = "0",
            description = "Stop after printing this many messages (dump) or transactions with changes (watch);"
                    + " 0 streams until Ctrl+C. Default: ${DEFAULT-VALUE}")
    int limit;

    @Option(names = "--replication-client", defaultValue = "pgjdbc", converter = ClientConverter.class,
            description = "Who receives the stream: pgjdbc, or native, WalStream's own client on Netty, which"
                    + " supports password authentication and server certificates only. Default: ${DEFAULT-VALUE}")
    ReplicationClient replicationClient;

    void validate(CommandSpec spec) {
        if (limit < 0) {
            throw new ParameterException(spec.commandLine(), "--limit must be 0 or more");
        }
    }

    /** The source to stream from: {@code source} with the chosen client. */
    SourceConfig source(CommandSpec spec, SourceConfig source) {
        try {
            return source.withReplicationClient(replicationClient);
        } catch (IllegalArgumentException e) {
            // A URL setting the native client cannot honor.
            throw new ParameterException(spec.commandLine(), e.getMessage(), e);
        }
    }

    static final class ClientConverter implements ITypeConverter<ReplicationClient> {

        @Override
        public ReplicationClient convert(String value) {
            return ReplicationClient.fromConfigName(value);
        }
    }
}
