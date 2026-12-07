package dev.walstream.benchmarks;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pipeline.SchemaRegistry;
import dev.walstream.pipeline.TransactionAssembler;
import dev.walstream.pipeline.TypeConverter;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.StringWriter;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** A sink thread's work per event: writing one change event as a line of JSON. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
public class ChangeEventJsonBenchmark {

    private ChangeEvent event;
    private StringWriter out;

    @Setup
    public void prepare() {
        PgOutputDecoder decoder = new PgOutputDecoder();
        TransactionAssembler assembler = new TransactionAssembler("pricemonitor", new SchemaRegistry(),
                new TypeConverter());
        assembler.process(decoder.decode(PgOutputMessages.relation()));
        Optional<TransactionBatch> batch = Optional.empty();
        for (byte[] message : PgOutputMessages.insertTransaction(1, 0x1C2_44D8L, 762)) {
            batch = assembler.process(decoder.decode(message));
        }
        event = batch.orElseThrow().events().getFirst();
        out = new StringWriter(512);
    }

    @Benchmark
    public int write() {
        out.getBuffer().setLength(0);
        ChangeEventJson.write(event, out);
        return out.getBuffer().length();
    }
}
