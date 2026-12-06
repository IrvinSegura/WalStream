package dev.walstream.sinks.file;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.sinks.DeadLetterQueue;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.CharArrayWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Objects;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.core.json.JsonFactory;

/**
 * A dead letter queue in a JSON Lines file: one line per event that could not be delivered.
 *
 * <pre>{@code
 * {"sink":"search-indexer","eventId":"0/1A2B3C40:0","attempts":5,
 *  "error":"SinkException: Webhook search-indexer answered HTTP 500",
 *  "deadLetteredAt":"2026-11-24T19:03:15.123Z","event":{"id":"0/1A2B3C40:0","op":"u",...}}
 * }</pre>
 *
 * <p>{@code event} is the event as the sink would have received it, ready to be replayed. It is
 * {@code null} when the event itself cannot be written as JSON (a {@code json} value that is not
 * valid JSON); {@code eventId} still says which one it was. {@code error} names the exception and
 * its message, never its stack trace.
 *
 * <p>Appends are forced to disk before {@link #write} returns, and the file is created readable by
 * its owner only, like {@link JsonLinesFileSink}'s.
 * Thread-safe.
 */
public final class JsonLinesDeadLetterQueue implements DeadLetterQueue {

    private static final JsonFactory JSON = JsonFactory.builder()
            .disable(StreamWriteFeature.AUTO_CLOSE_TARGET)
            .build();

    private final AppendOnlyFile file;
    private final Clock clock;

    private JsonLinesDeadLetterQueue(AppendOnlyFile file, Clock clock) {
        this.file = file;
        this.clock = clock;
    }

    /** Opens {@code path} for appending, creating it and its directory if missing. */
    public static JsonLinesDeadLetterQueue open(Path path) throws IOException {
        return open(path, Clock.systemUTC());
    }

    /** With the clock that dates each line: the seam tests use. */
    static JsonLinesDeadLetterQueue open(Path path, Clock clock) throws IOException {
        return new JsonLinesDeadLetterQueue(AppendOnlyFile.open(path), Objects.requireNonNull(clock, "clock"));
    }

    @Override
    public void write(String sink, TransactionBatch batch, Throwable cause, int attempts) throws IOException {
        String error = cause.getClass().getSimpleName()
                + (cause.getMessage() != null ? ": " + cause.getMessage() : "");
        String deadLetteredAt = clock.instant().toString();
        CharArrayWriter lines = new CharArrayWriter();
        for (ChangeEvent event : batch.events()) {
            try (JsonGenerator generator = JSON.createGenerator(ObjectWriteContext.empty(), lines)) {
                generator.writeStartObject();
                generator.writeStringProperty("sink", sink);
                generator.writeStringProperty("eventId", event.id().toString());
                generator.writeNumberProperty("attempts", attempts);
                generator.writeStringProperty("error", error);
                generator.writeStringProperty("deadLetteredAt", deadLetteredAt);
                generator.writeName("event");
                String json = eventJson(event);
                if (json != null) {
                    generator.writeRawValue(json);
                } else {
                    generator.writeNull();
                }
                generator.writeEndObject();
            }
            lines.write('\n');
        }
        file.append(lines.toString().getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() throws IOException {
        file.close();
    }

    // Null when the event has a json value that is not valid JSON: often the very reason it is here.
    private static String eventJson(ChangeEvent event) {
        StringWriter json = new StringWriter();
        try {
            ChangeEventJson.write(event, json);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
        return json.toString();
    }
}
