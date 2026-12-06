package dev.walstream.server.config;

import dev.walstream.engine.CaptureOptions;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.postgres.SourceConfig;
import java.util.List;
import java.util.Objects;

/**
 * Everything {@code walstream run} needs, as read from {@code walstream.yml} by {@link ConfigLoader}.
 *
 * @param source the database, slot and publication, with the password already read from the
 *     environment
 * @param capture how the engine runs: snapshot, heartbeats and limits; it always confirms
 * @param transformer the filters, masks and renames
 * @param sinks where the events go, at least one, with unique names
 * @param admin the admin API and metrics
 * @param highAvailability whether this instance waits to lead before streaming
 * @param insecureTransports the connections that would cross a network without TLS, one sentence
 *     each, to warn about; always empty with {@code requireTls: true}, which refuses them instead
 */
public record WalStreamConfig(SourceConfig source, CaptureOptions capture, EventTransformer transformer,
        List<SinkSettings> sinks, AdminSettings admin, HighAvailabilitySettings highAvailability,
        List<String> insecureTransports) {

    public WalStreamConfig {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(capture, "capture");
        Objects.requireNonNull(transformer, "transformer");
        sinks = List.copyOf(sinks);
        Objects.requireNonNull(admin, "admin");
        Objects.requireNonNull(highAvailability, "highAvailability");
        insecureTransports = List.copyOf(insecureTransports);
    }
}
