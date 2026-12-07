package dev.walstream.benchmarks;

import dev.walstream.pgoutput.PgOutputDecoder;
import dev.walstream.pgoutput.PgOutputMessage;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Decoding one {@code pgoutput} message: bytes to a typed {@link PgOutputMessage}. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
public class DecoderBenchmark {

    @Param({"begin", "relation", "insert", "update", "commit"})
    public String message;

    private final PgOutputDecoder decoder = new PgOutputDecoder();
    private byte[] bytes;

    @Setup
    public void encode() {
        long commitLsn = 0x1C2_44D8L;
        bytes = switch (message) {
            case "begin" -> PgOutputMessages.begin(commitLsn, 762);
            case "relation" -> PgOutputMessages.relation();
            case "insert" -> PgOutputMessages.insert(1);
            case "update" -> PgOutputMessages.update(1);
            case "commit" -> PgOutputMessages.commit(commitLsn);
            default -> throw new IllegalArgumentException("Unknown message " + message);
        };
    }

    @Benchmark
    public PgOutputMessage decode() {
        return decoder.decode(bytes);
    }
}
