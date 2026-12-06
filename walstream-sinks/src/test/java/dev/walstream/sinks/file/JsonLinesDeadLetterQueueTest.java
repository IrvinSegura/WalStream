package dev.walstream.sinks.file;

import static dev.walstream.sinks.TestEvents.commitLsn;
import static dev.walstream.sinks.TestEvents.inserts;
import static dev.walstream.sinks.TestEvents.source;
import static dev.walstream.sinks.TestEvents.transaction;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.spi.SinkException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JsonLinesDeadLetterQueueTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-11-24T20:00:00Z"), ZoneOffset.UTC);

    @TempDir
    Path directory;

    @Test
    void writesOneLinePerEventWithWhyItFailed() throws Exception {
        Path path = directory.resolve("dlq/hook.jsonl");
        try (JsonLinesDeadLetterQueue queue = JsonLinesDeadLetterQueue.open(path, CLOCK)) {
            queue.write("hook", inserts(1, 10, 11), new SinkException("Webhook hook answered HTTP 500"), 5);
        }

        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(2);
        assertThat(lines.getFirst()).startsWith("{\"sink\":\"hook\",\"eventId\":\"0/100:0\",\"attempts\":5,"
                + "\"error\":\"SinkException: Webhook hook answered HTTP 500\","
                + "\"deadLetteredAt\":\"2026-11-24T20:00:00Z\",\"event\":{\"id\":\"0/100:0\",\"op\":\"c\"")
                .endsWith("}}");
        assertThat(lines.get(1)).contains("\"eventId\":\"0/100:1\"");
    }

    @Test
    void anEventThatIsNotValidJsonIsKeptByIdOnly() throws Exception {
        SequencedMap<String, ColumnValue> row = new LinkedHashMap<>();
        row.put("id", new ColumnValue.IntegerValue(1));
        SequencedMap<String, ColumnValue> after = new LinkedHashMap<>(row);
        after.put("doc", new ColumnValue.JsonValue("{not json"));
        ChangeEvent invalid = new ChangeEvent(new EventId(commitLsn(1), 0), Operation.INSERT, source(1), row,
                Optional.empty(), Optional.of(Row.of(after)), 1);
        Path path = directory.resolve("dlq.jsonl");

        try (JsonLinesDeadLetterQueue queue = JsonLinesDeadLetterQueue.open(path, CLOCK)) {
            queue.write("hook", transaction(1, List.of(invalid)), new IllegalArgumentException("bad json"), 1);
        }

        assertThat(Files.readString(path)).contains("\"eventId\":\"0/100:0\"")
                .contains("\"error\":\"IllegalArgumentException: bad json\"").endsWith("\"event\":null}\n");
    }
}
