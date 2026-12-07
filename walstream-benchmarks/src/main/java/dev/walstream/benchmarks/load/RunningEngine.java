package dev.walstream.benchmarks.load;

import dev.walstream.core.Lsn;
import dev.walstream.core.spi.SinkException;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A capture engine that confirms what it delivers, running on its own thread until closed. */
final class RunningEngine implements AutoCloseable {

    /** The longest the load test waits for WalStream to start, drain or stop. */
    static final Duration TIMEOUT = Duration.ofMinutes(10);

    private final CaptureEngine engine;
    private final LatencySink sink;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final Future<?> result;

    private RunningEngine(SourceConfig source, LatencySink sink, SinkConfig config, CaptureOptions options) {
        this.engine = new CaptureEngine(source, List.of(config), options);
        this.sink = sink;
        this.result = executor.submit(() -> {
            engine.run();
            return null;
        });
    }

    /** Confirming, without heartbeats. */
    static RunningEngine start(SourceConfig source, LatencySink sink) {
        return start(source, sink, CaptureOptions.of(Lsn.ZERO, true, 0));
    }

    /** Whole transactions to one partition. */
    static RunningEngine start(SourceConfig source, LatencySink sink, CaptureOptions options) {
        return new RunningEngine(source, sink, SinkConfig.of(sink), options);
    }

    /** {@code partitions} partitions, batches of at most {@code maxBatchSize} events. */
    static RunningEngine start(SourceConfig source, LatencySink sink, CaptureOptions options, int partitions,
            int maxBatchSize) {
        return new RunningEngine(source, sink,
                new SinkConfig(sink, partitions, maxBatchSize, RetryPolicy.NONE, Optional.empty()), options);
    }

    /**
     * Waits until the stream is open, so start-up time never counts as latency. If it never opens,
     * stops WalStream and closes the sink before throwing: the caller's try-with-resources never
     * got this engine to close.
     */
    RunningEngine awaitStreaming() throws InterruptedException, ExecutionException {
        try {
            waitForStreaming();
            return this;
        } catch (InterruptedException | ExecutionException | RuntimeException e) {
            try {
                close();
            } catch (ExecutionException | SinkException | RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private void waitForStreaming() throws InterruptedException, ExecutionException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (engine.status().phase() != CaptureStatus.Phase.STREAMING) {
            if (result.isDone()) {
                result.get();
                throw new IllegalStateException("WalStream stopped before streaming");
            }
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("WalStream did not start streaming within " + TIMEOUT);
            }
            TimeUnit.MILLISECONDS.sleep(1);
        }
    }

    /** Waits until the sink has delivered {@code events}; fails if WalStream stops first. */
    void awaitDelivered(long events) throws InterruptedException, ExecutionException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (sink.delivered() < events) {
            if (result.isDone()) {
                result.get();
                throw new IllegalStateException("WalStream stopped after " + sink.delivered() + " events");
            }
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("Only " + sink.delivered() + " of " + events
                        + " events arrived within " + TIMEOUT);
            }
            TimeUnit.MILLISECONDS.sleep(1);
        }
    }

    @Override
    public void close() throws ExecutionException, SinkException {
        engine.stop();
        try {
            result.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("WalStream did not stop", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while WalStream stopped", e);
        } finally {
            executor.shutdownNow();
            sink.close();
        }
    }
}
