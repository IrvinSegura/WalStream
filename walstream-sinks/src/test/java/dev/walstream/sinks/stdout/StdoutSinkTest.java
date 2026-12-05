package dev.walstream.sinks.stdout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.ColumnValue.IntegerValue;
import dev.walstream.core.event.ColumnValue.JsonValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import org.junit.jupiter.api.Test;

class StdoutSinkTest {

    private static final Lsn COMMIT_LSN = Lsn.parse("0/1C244D8");
    private static final Instant TIME = Instant.parse("2026-11-24T19:03:15.560634Z");

    private final StringWriter written = new StringWriter();
    private final StdoutSink sink = new StdoutSink(new PrintWriter(written));

    @Test
    void writesOneLinePerEvent() throws Exception {
        sink.deliver(batch(insert(0, new IntegerValue(1)), insert(1, new IntegerValue(2))));

        List<String> lines = written.toString().lines().toList();
        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).startsWith("{\"id\":\"0/1C244D8:0\",\"op\":\"c\"").contains("\"after\":{\"id\":1}");
        assertThat(lines.get(1)).startsWith("{\"id\":\"0/1C244D8:1\"");
        assertThat(written.toString()).endsWith("}\n").doesNotContain("\r");
    }

    @Test
    void writesAGroupOfTransactionsInOrder() throws Exception {
        sink.deliverGroup(List.of(batch(insert(0, new IntegerValue(1))), batch(), batch(insert(0, new IntegerValue(2)))));

        List<String> lines = written.toString().lines().toList();
        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).contains("\"after\":{\"id\":1}");
        assertThat(lines.get(1)).contains("\"after\":{\"id\":2}");
    }

    @Test
    void printsNothingForATransactionWithoutChanges() throws Exception {
        sink.deliver(batch());

        assertThat(written.toString()).isEmpty();
    }

    @Test
    void printsNothingOfATransactionThatFailsHalfway() {
        TransactionBatch batch = batch(insert(0, new IntegerValue(1)), insert(1, new JsonValue("{")));

        assertThatIllegalArgumentException().isThrownBy(() -> sink.deliver(batch));

        assertThat(written.toString()).isEmpty();
    }

    @Test
    void reportsAClosedOutput() {
        PrintWriter closed = new PrintWriter(OutputStream.nullOutputStream());
        closed.close();

        assertThatThrownBy(() -> new StdoutSink(closed).deliver(batch(insert(0, new IntegerValue(1)))))
                .isInstanceOf(StdoutSink.OutputClosedException.class);
    }

    @Test
    void reportsAWriteThatFails() {
        // A full disk or a reader that exited: the bytes cannot be written.
        OutputStream failing = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("Broken pipe");
            }
        };
        PrintWriter out = new PrintWriter(new OutputStreamWriter(failing, StandardCharsets.UTF_8));

        assertThatThrownBy(() -> new StdoutSink(out).deliver(batch(insert(0, new IntegerValue(1)))))
                .isInstanceOf(StdoutSink.OutputClosedException.class);
    }

    private static TransactionBatch batch(ChangeEvent... events) {
        return new TransactionBatch(762, COMMIT_LSN, Lsn.parse("0/1C24508"), TIME, List.of(events));
    }

    private static ChangeEvent insert(int index, ColumnValue id) {
        SequencedMap<String, ColumnValue> row = new LinkedHashMap<>();
        row.put("id", id);
        SourceInfo source = new SourceInfo("pricemonitor", new TableId("public", "items"), COMMIT_LSN, 762, TIME, false);
        return new ChangeEvent(new EventId(COMMIT_LSN, index), Operation.INSERT, source, new LinkedHashMap<>(),
                Optional.empty(), Optional.of(Row.of(row)), 1);
    }
}
