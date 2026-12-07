package dev.walstream.benchmarks.load;

import java.time.LocalDate;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** What the load test measured, and the Markdown table it reports it as. */
final class LoadReport {

    private static final double MEBIBYTE = 1024.0 * 1024.0;

    /** What the streamed burst measured. */
    record Burst(double writerRate, double endToEndRate, long maxLagBytes, LatencySink.Percentiles latency) {}

    /** A steady run: the rate the writer achieved, and the latency at it. */
    record Steady(double rate, LatencySink.Percentiles latency) {}

    /**
     * A long steady run.
     *
     * @param heapBefore heap in use after a full collection, once streaming
     * @param heapAfter the same, once every event was delivered
     */
    record Soak(int minutes, double rate, long maxLagBytes, LatencySink.Percentiles latency, long heapBefore,
            long heapAfter) {}

    /**
     * One transaction of {@code rows} rows amid steady single-row transactions, to one target.
     *
     * @param inserting how long PostgreSQL took to insert it
     * @param draining from its commit to the delivery of its last event
     * @param steadyLatency the latency of the steady rows alone, which wait behind it
     * @param heapPeak the most heap in use meanwhile, as JFR saw it
     */
    record BigTransaction(String target, int rows, Duration inserting, Duration draining,
            LatencySink.Percentiles steadyLatency, long heapPeak) {}

    /** Everything the load test measured. */
    record Results(double alone, double idleSlot, Burst burst, double catchUpToFile, double catchUpToDiscard,
            Steady steadyToFile, Steady steadyToDiscard, Optional<Soak> soak, List<BigTransaction> bigTransactions) {}

    /** How the test was sized, for the report's first lines. */
    record Setup(String serverVersion, int rows, int writers, int rowsPerTransaction) {}

    private LoadReport() {}

    static String markdown(Setup setup, Results results) {
        StringBuilder out = new StringBuilder();
        out.append("## Load test, ").append(LocalDate.now()).append("\n\n");
        out.append(String.format(Locale.ROOT, "%s (%s), %d CPUs, Java %s, PostgreSQL %s in Docker. ",
                System.getProperty("os.name"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(), Runtime.version(), setup.serverVersion()));
        out.append(String.format(Locale.ROOT, "%,d rows per run from %d writers in transactions of %d rows;"
                + " one sink partition.%n%n", setup.rows(), setup.writers(), setup.rowsPerTransaction()));
        out.append("| Measure | Result |\n|---|---|\n");
        row(out, "Inserts/s, PostgreSQL alone", rate(results.alone()));
        row(out, "Inserts/s, with an idle slot (nobody reading)", rate(results.idleSlot())
                + change(results.idleSlot(), results.alone()));
        Burst burst = results.burst();
        row(out, "Inserts/s, with WalStream streaming to the file sink", rate(burst.writerRate())
                + change(burst.writerRate(), results.alone()));
        row(out, "Events/s end to end, during that burst", rate(burst.endToEndRate()));
        row(out, "Events/s draining a backlog, file sink (fsync per group of transactions)",
                rate(results.catchUpToFile()));
        row(out, "Events/s draining a backlog, sink that discards", rate(results.catchUpToDiscard()));
        row(out, "Most WAL the slot was behind during the burst",
                String.format(Locale.ROOT, "%.1f MiB", burst.maxLagBytes() / MEBIBYTE));
        row(out, "Latency during the burst, p50 / p99 / max", latency(burst.latency(), false));
        row(out, String.format(Locale.ROOT, "Latency at %,.0f tx/s, file sink, p50 / p99 / p99.9 / max",
                results.steadyToFile().rate()), latency(results.steadyToFile().latency(), true));
        row(out, String.format(Locale.ROOT, "Latency at %,.0f tx/s, sink that discards, p50 / p99 / p99.9 / max",
                results.steadyToDiscard().rate()), latency(results.steadyToDiscard().latency(), true));
        results.soak().ifPresent(soak -> {
            String run = String.format(Locale.ROOT, "Soak, %d min at %,.0f tx/s with heartbeats", soak.minutes(),
                    soak.rate());
            row(out, run + ", latency p50 / p99 / p99.9 / max", latency(soak.latency(), true));
            row(out, run + ", most WAL the slot was behind",
                    String.format(Locale.ROOT, "%.1f MiB", soak.maxLagBytes() / MEBIBYTE));
            row(out, run + ", heap in use after a full GC, before / after", String.format(Locale.ROOT,
                    "%.1f / %.1f MiB", soak.heapBefore() / MEBIBYTE, soak.heapAfter() / MEBIBYTE));
        });
        if (!results.bigTransactions().isEmpty()) {
            out.append(String.format(Locale.ROOT, "%nOne transaction of %,d rows amid steady single-row transactions,"
                    + " batches of %d events, heap of %.0f MiB:%n%n", results.bigTransactions().getFirst().rows(),
                    BigTransactionScenario.BATCH_SIZE, Runtime.getRuntime().maxMemory() / MEBIBYTE));
            out.append("| Sink | Insert | Commit to last event | Its events/s | Steady rows p50 / p99 / max | Heap peak (JFR) |\n");
            out.append("|---|---|---|---|---|---|\n");
            for (BigTransaction big : results.bigTransactions()) {
                out.append(String.format(Locale.ROOT, "| %s | %.1f s | %.1f s | %,.0f | %.0f / %.0f / %.0f ms | %.0f MiB |%n",
                        big.target(), big.inserting().toMillis() / 1e3, big.draining().toMillis() / 1e3,
                        big.rows() / (big.draining().toNanos() / 1e9), big.steadyLatency().p50(),
                        big.steadyLatency().p99(), big.steadyLatency().max(), big.heapPeak() / MEBIBYTE));
            }
        }
        return out.toString();
    }

    private static String rate(double perSecond) {
        return String.format(Locale.ROOT, "%,.0f", perSecond);
    }

    private static String change(double measured, double baseline) {
        return String.format(Locale.ROOT, " (%+.1f %%)", 100.0 * (measured - baseline) / baseline);
    }

    private static void row(StringBuilder out, String measure, String result) {
        out.append("| ").append(measure).append(" | ").append(result).append(" |\n");
    }

    private static String latency(LatencySink.Percentiles latency, boolean withP999) {
        return withP999
                ? String.format(Locale.ROOT, "%.1f / %.1f / %.1f / %.1f ms", latency.p50(), latency.p99(),
                        latency.p999(), latency.max())
                : String.format(Locale.ROOT, "%.0f / %.0f / %.0f ms", latency.p50(), latency.p99(), latency.max());
    }
}
