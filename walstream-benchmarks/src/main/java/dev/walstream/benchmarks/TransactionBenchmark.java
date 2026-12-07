package dev.walstream.benchmarks;

import dev.walstream.core.event.TransactionBatch;
import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pipeline.SchemaRegistry;
import dev.walstream.pipeline.TransactionAssembler;
import dev.walstream.pipeline.TypeConverter;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * The reading thread's work per change: decode each message of a 100-row transaction and assemble
 * them into one {@link TransactionBatch} of typed events. Reported per event, so its inverse is
 * the most events per second one reading thread can produce.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
public class TransactionBenchmark {

    private static final int ROWS = 100;

    private final PgOutputDecoder decoder = new PgOutputDecoder();
    private TransactionAssembler assembler;
    private List<byte[]> transaction;

    @Setup
    public void prepare() {
        assembler = new TransactionAssembler("pricemonitor", new SchemaRegistry(), new TypeConverter());
        assembler.process(decoder.decode(PgOutputMessages.relation()));
        transaction = PgOutputMessages.insertTransaction(ROWS, 0x1C2_44D8L, 762);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public TransactionBatch decodeAndAssemble() {
        Optional<TransactionBatch> batch = Optional.empty();
        for (byte[] message : transaction) {
            batch = assembler.process(decoder.decode(message));
        }
        return batch.orElseThrow();
    }
}
