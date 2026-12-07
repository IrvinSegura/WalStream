package dev.walstream.benchmarks.load;

import com.sun.net.httpserver.HttpServer;
import dev.walstream.benchmarks.load.LoadReport.BigTransaction;
import dev.walstream.core.Lsn;
import dev.walstream.core.spi.Sink;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.file.JsonLinesFileSink;
import dev.walstream.sinks.redis.RedisStreamSink;
import dev.walstream.sinks.webhook.HmacSigner;
import dev.walstream.sinks.webhook.WebhookSink;
import dev.walstream.testkit.LoopbackPorts;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * One large transaction amid steady single-row writes, delivered to each kind of sink in turn
 * (a file with one and with several partitions, a Redis stream, a webhook): how long its events
 * take to drain once it commits, what the steady rows' latency becomes meanwhile, and the heap's
 * peak.
 */
final class BigTransactionScenario {

    /** The batch size of the large transaction's runs: a webhook request or a Redis script each. */
    static final int BATCH_SIZE = 500;
    private static final int PARTITIONS = 4;
    // Pinned by digest, as in RedisStreamSinkIT.
    private static final String REDIS_IMAGE =
            "redis:8-alpine@sha256:5af80107c1eeecb484a2269b80a26d12bfa6521787da4663bd9f19f60a163483";

    private final SourceConfig source;
    private final Workload workload;
    private final Path directory;
    private final int rows;
    private final int steadyRate;
    private final int steadySeconds;

    /**
     * @param rows the large transaction's rows
     * @param steadyRate the steady single-row transactions per second around it
     * @param steadySeconds how long the steady writes last, the large transaction a third of the way in
     */
    BigTransactionScenario(SourceConfig source, Workload workload, Path directory, int rows, int steadyRate,
            int steadySeconds) {
        this.source = source;
        this.workload = workload;
        this.directory = directory;
        this.rows = rows;
        this.steadyRate = steadyRate;
        this.steadySeconds = steadySeconds;
    }

    /** A run for each target, in order. */
    List<BigTransaction> run() throws Exception {
        List<BigTransaction> runs = new ArrayList<>();
        GenericContainer<?> redis = LoopbackPorts.bindToLoopback(
                new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE)).withExposedPorts(6379));
        redis.start();
        HttpServer webhook = null;
        try {
            webhook = webhookReceiver();
            URI redisUrl = URI.create("redis://" + redis.getHost() + ":" + redis.getMappedPort(6379));
            URI webhookUrl = URI.create("http://127.0.0.1:" + webhook.getAddress().getPort() + "/events");
            for (Target target : Target.values()) {
                LoadTest.progress("one transaction of " + rows + " rows amid steady writes, to " + target);
                Path file = directory.resolve("big-" + target.name() + ".jsonl");
                Sink sink = switch (target) {
                    case FILE_1, FILE_4 -> JsonLinesFileSink.open("file", file);
                    case REDIS -> RedisStreamSink.connect("redis", redisUrl, null, RedisStreamSink.DEFAULT_STREAM_KEY, 0,
                            Duration.ofSeconds(30));
                    case WEBHOOK -> new WebhookSink("webhook", webhookUrl, new HmacSigner(LoadTest.randomPassword()
                            .getBytes(StandardCharsets.US_ASCII)), Duration.ofSeconds(30));
                };
                runs.add(measure(target, sink));
                Files.deleteIfExists(file);
            }
            return runs;
        } finally {
            if (webhook != null) {
                webhook.stop(0);
            }
            redis.stop();
        }
    }

    private BigTransaction measure(Target target, Sink delegate) throws Exception {
        int steadyRows = steadyRate * steadySeconds;
        LatencySink sink = LatencySink.wrap(delegate, steadyRows);
        // No size limit: the point is to see what the transaction costs.
        CaptureOptions options = CaptureOptions.of(Lsn.ZERO, true, 0).withMaxTransactionBytes(0);
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try (HeapPeak heap = HeapPeak.start();
                RunningEngine engine = RunningEngine.start(source, sink, options, target.partitions, BATCH_SIZE)
                        .awaitStreaming()) {
            Future<Duration> steady = writer.submit(() -> workload.steady(steadyRate, Duration.ofSeconds(steadySeconds)));
            TimeUnit.SECONDS.sleep(Math.max(1, steadySeconds / 3));
            Duration inserting = workload.bigTransaction(rows);
            long committed = System.nanoTime();
            steady.get();
            engine.awaitDelivered((long) steadyRows + rows);
            // To its own last event: the steady rows keep coming after it.
            Duration draining = Duration.ofNanos(sink.lastUntimedDeliveryNanos() - committed);
            return new BigTransaction(target.toString(), rows, inserting, draining, sink.percentiles(), heap.stop());
        } finally {
            writer.shutdownNow();
        }
    }

    // Answers every request 204 once it has read the body, as a consumer that keeps up would.
    private static HttpServer webhookReceiver() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/events", exchange -> {
            try (exchange; InputStream body = exchange.getRequestBody()) {
                body.transferTo(OutputStream.nullOutputStream());
                exchange.sendResponseHeaders(204, -1);
            }
        });
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        return server;
    }

    /** Where the large transaction's events go. */
    private enum Target {
        FILE_1("file, 1 partition", 1),
        FILE_4("file, " + PARTITIONS + " partitions", PARTITIONS),
        REDIS("Redis stream, " + PARTITIONS + " partitions", PARTITIONS),
        WEBHOOK("webhook, " + PARTITIONS + " partitions", PARTITIONS);

        private final String label;
        private final int partitions;

        Target(String label, int partitions) {
            this.label = label;
            this.partitions = partitions;
        }

        @Override
        public String toString() {
            return label;
        }
    }
}
