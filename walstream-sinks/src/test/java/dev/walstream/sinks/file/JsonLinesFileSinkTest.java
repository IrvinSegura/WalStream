package dev.walstream.sinks.file;

import static dev.walstream.sinks.TestEvents.inserts;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.event.TransactionBatch;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JsonLinesFileSinkTest {

    @TempDir
    Path directory;

    @Test
    void appendsOneLinePerEventAcrossRuns() throws Exception {
        Path path = directory.resolve("out/changes.jsonl");
        try (JsonLinesFileSink sink = JsonLinesFileSink.open("file", path)) {
            sink.deliver(inserts(1, 10, 11));
        }
        try (JsonLinesFileSink sink = JsonLinesFileSink.open("file", path)) {
            sink.deliver(inserts(2, 12));
        }

        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3);
        assertThat(lines).extracting(line -> line.substring(0, line.indexOf(",")))
                .containsExactly("{\"id\":\"0/100:0\"", "{\"id\":\"0/100:1\"", "{\"id\":\"0/200:0\"");
        assertThat(Files.readString(path)).endsWith("}\n").doesNotContain("\r");
    }

    @Test
    void appendsAGroupOfTransactionsInOrder() throws Exception {
        Path path = directory.resolve("changes.jsonl");
        try (JsonLinesFileSink sink = JsonLinesFileSink.open("file", path)) {
            sink.deliverGroup(List.of(inserts(1, 10, 11), inserts(2, 12), inserts(3, 13)));
        }

        assertThat(Files.readAllLines(path, StandardCharsets.UTF_8))
                .extracting(line -> line.substring(0, line.indexOf(",")))
                .containsExactly("{\"id\":\"0/100:0\"", "{\"id\":\"0/100:1\"", "{\"id\":\"0/200:0\"",
                        "{\"id\":\"0/300:0\"");
    }

    @Test
    void aLargeTransactionIsWrittenInChunksWithEveryLineInOrder() throws Exception {
        long[] ids = LongStream.range(0, JsonLinesFileSink.EVENTS_PER_CHUNK * 2L + 1).toArray();
        TransactionBatch large = inserts(1, ids);
        Path path = directory.resolve("large.jsonl");

        try (JsonLinesFileSink sink = JsonLinesFileSink.open("file", path)) {
            sink.deliver(large);
        }

        assertThat(JsonLinesFileSink.lines(large)).hasSize(3);
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(ids.length);
        assertThat(lines.getLast()).startsWith("{\"id\":\"0/100:" + (ids.length - 1) + "\"");
    }

    @Test
    void cutsOffAnUnfinishedLastLineWhenOpened() throws Exception {
        Path path = directory.resolve("changes.jsonl");
        writeOwnerOnly(path, "{\"id\":\"0/100:0\"}\n{\"id\":\"0/200:0\",\"op\":");

        try (JsonLinesFileSink sink = JsonLinesFileSink.open("file", path)) {
            sink.deliver(inserts(2, 12));
        }

        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).isEqualTo("{\"id\":\"0/100:0\"}");
        assertThat(lines.get(1)).startsWith("{\"id\":\"0/200:0\",\"op\":\"c\"").endsWith("}");
    }

    @Test
    void aFileWithoutAnyLineBreakIsEmptiedWhenOpened() throws Exception {
        Path path = directory.resolve("changes.jsonl");
        writeOwnerOnly(path, "x".repeat(20_000));

        JsonLinesFileSink.open("file", path).close();

        assertThat(Files.size(path)).isZero();
    }

    // As a file left by an earlier run would be: the sink refuses one that others can read.
    private static void writeOwnerOnly(Path path, String text) throws IOException {
        Files.createFile(path, OwnerOnlyFiles.file(path.getFileSystem()));
        Files.writeString(path, text, StandardCharsets.UTF_8);
    }
}
