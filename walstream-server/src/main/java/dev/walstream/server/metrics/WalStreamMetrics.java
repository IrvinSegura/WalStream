package dev.walstream.server.metrics;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureObserver;
import dev.walstream.engine.CaptureStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToDoubleFunction;

/**
 * WalStream's Prometheus metrics. Hears the engine as its {@link CaptureObserver}, and reads the
 * rest at scrape time: the engine's {@link CaptureStatus}, given to {@link #scrape}, and the slot's
 * lag from a {@link SlotLagProbe}.
 *
 * <ul>
 *   <li>{@code walstream_captured_events_total{table, op}}: events handed to the sinks, after the filters
 *       and renames
 *   <li>{@code walstream_replication_lag_bytes}: WAL written since the slot's confirmed position
 *   <li>{@code walstream_replication_lag_seconds}: now minus the commit time of the newest
 *       transaction every sink has delivered
 *   <li>{@code walstream_slot_retained_wal_bytes}: WAL the slot keeps on the server
 *   <li>{@code walstream_sink_delivery_seconds{sink}}: histogram of the time a sink takes per batch
 *   <li>{@code walstream_sink_events_total{sink}}, {@code walstream_sink_retries_total{sink}},
 *       {@code walstream_sink_dead_letter_events_total{sink}}
 *   <li>{@code walstream_sink_queue_depth{sink, partition}}: work waiting in each queue
 *   <li>{@code walstream_sink_paused{sink}}: 1 while paused through the admin API
 *   <li>{@code walstream_heartbeats_total{result}}, {@code walstream_streaming} (1 while reading the
 *       stream), and the JVM's memory, threads, CPU and uptime
 * </ul>
 *
 * <p>Thread-safe.
 */
public final class WalStreamMetrics implements CaptureObserver {

    // Buckets of the delivery histogram: from a local file's fsync to a slow webhook's timeout.
    private static final Duration[] DELIVERY_BUCKETS = {
        Duration.ofMillis(1), Duration.ofMillis(5), Duration.ofMillis(10), Duration.ofMillis(25),
        Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250), Duration.ofMillis(500),
        Duration.ofSeconds(1), Duration.ofMillis(2500), Duration.ofSeconds(5), Duration.ofSeconds(10),
        Duration.ofSeconds(30), Duration.ofSeconds(60),
    };

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final Clock clock;
    // Counters by table and operation, looked up once each: the reading thread counts every event.
    private final Map<EventKind, Counter> events = new ConcurrentHashMap<>();
    private final Map<String, SinkMeters> sinks = new ConcurrentHashMap<>();
    private final Counter heartbeatsSent;
    private final Counter heartbeatsFailed;
    // The engine's status given to the scrape in progress, which every status gauge reads.
    private CaptureStatus status;

    /**
     * @param sinkPartitions each sink's name and number of partitions, for the queue gauges
     * @param slotLag the slot's lag, read at scrape time
     */
    public WalStreamMetrics(Map<String, Integer> sinkPartitions, SlotLagProbe slotLag) {
        this(sinkPartitions, slotLag, Clock.systemUTC());
    }

    WalStreamMetrics(Map<String, Integer> sinkPartitions, SlotLagProbe slotLag, Clock clock) {
        Objects.requireNonNull(slotLag, "slotLag");
        this.clock = Objects.requireNonNull(clock, "clock");
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);

        heartbeatsSent = heartbeats("sent");
        heartbeatsFailed = heartbeats("failed");
        gauge("walstream.replication.lag.bytes", "WAL written since the slot's confirmed position",
                slotLag, probe -> probe.lagBytes().isPresent() ? probe.lagBytes().getAsLong() : Double.NaN);
        gauge("walstream.slot.retained.wal.bytes", "WAL the slot keeps on the server",
                slotLag, probe -> probe.retainedWalBytes().isPresent() ? probe.retainedWalBytes().getAsLong()
                        : Double.NaN);
        gauge("walstream.replication.lag.seconds",
                "Now minus the commit time of the newest transaction every sink delivered", this,
                WalStreamMetrics::lagSeconds);
        gauge("walstream.streaming", "1 while reading the replication stream", this,
                metrics -> metrics.status.phase() == CaptureStatus.Phase.STREAMING ? 1 : 0);
        gauge("walstream.standby", "1 while another instance leads and this one waits", this,
                metrics -> metrics.status.phase() == CaptureStatus.Phase.STANDBY ? 1 : 0);
        sinkPartitions.forEach((sink, partitions) -> {
            sinks.put(sink, new SinkMeters(sink));
            Gauge.builder("walstream.sink.paused", this, metrics -> metrics.sink(sink)
                            .map(s -> s.paused() ? 1.0 : 0.0).orElse(Double.NaN))
                    .description("1 while the sink is paused").tag("sink", sink).register(registry);
            for (int p = 0; p < partitions; p++) {
                int partition = p;
                Gauge.builder("walstream.sink.queue.depth", this, metrics -> metrics.queueDepth(sink, partition))
                        .description("Work waiting in the queue of one partition of a sink")
                        .tags("sink", sink, "partition", Integer.toString(partition))
                        .register(registry);
            }
        });
    }

    /**
     * Every metric in the Prometheus text format.
     *
     * @param current the engine's status now, which the lag, queue and pause gauges show
     */
    public synchronized String scrape(CaptureStatus current) {
        status = Objects.requireNonNull(current, "current");
        return registry.scrape();
    }

    @Override
    public void transactionHandedOver(TransactionBatch transaction) {
        for (ChangeEvent event : transaction.events()) {
            events.computeIfAbsent(new EventKind(event.source().table(), event.operation()), this::eventCounter)
                    .increment();
        }
    }

    @Override
    public void batchDelivered(String sink, int count, Duration duration) {
        SinkMeters meters = sinks.get(sink);
        if (meters != null) {
            meters.delivery.record(duration);
            meters.events.increment(count);
        }
    }

    @Override
    public void retrying(String sink) {
        SinkMeters meters = sinks.get(sink);
        if (meters != null) {
            meters.retries.increment();
        }
    }

    @Override
    public void deadLettered(String sink, int count) {
        SinkMeters meters = sinks.get(sink);
        if (meters != null) {
            meters.deadLettered.increment(count);
        }
    }

    @Override
    public void heartbeatSent() {
        heartbeatsSent.increment();
    }

    @Override
    public void heartbeatFailed(Exception failure) {
        heartbeatsFailed.increment();
    }

    private double lagSeconds() {
        return status.deliveryLag(Instant.now(clock)).map(lag -> lag.toMillis() / 1000.0).orElse(Double.NaN);
    }

    private double queueDepth(String sink, int partition) {
        return sink(sink).map(CaptureStatus.SinkStatus::queueDepths)
                .filter(depths -> partition < depths.size())
                .map(depths -> (double) depths.get(partition))
                .orElse(Double.NaN);
    }

    private Optional<CaptureStatus.SinkStatus> sink(String name) {
        return status.sinks().stream().filter(sink -> sink.name().equals(name)).findFirst();
    }

    private Counter eventCounter(EventKind kind) {
        return Counter.builder("walstream.captured.events")
                .description("Events handed to the sinks, after filters and renames")
                .tags("table", kind.table().toString(), "op", kind.operation().name().toLowerCase(Locale.ROOT))
                .register(registry);
    }

    private Counter heartbeats(String result) {
        return Counter.builder("walstream.heartbeats").description("Heartbeats written to the WAL, or not")
                .tag("result", result).register(registry);
    }

    private <T> void gauge(String name, String description, T source, ToDoubleFunction<T> value) {
        Gauge.builder(name, source, value).description(description).register(registry);
    }

    /** A table and an operation: the labels of {@code walstream_captured_events_total}. */
    private record EventKind(TableId table, Operation operation) {}

    /** The meters of one sink. */
    private final class SinkMeters {

        final Timer delivery;
        final Counter events;
        final Counter retries;
        final Counter deadLettered;

        SinkMeters(String sink) {
            delivery = Timer.builder("walstream.sink.delivery")
                    .description("Time a sink takes to accept one batch")
                    .tag("sink", sink)
                    .serviceLevelObjectives(DELIVERY_BUCKETS)
                    .register(registry);
            events = Counter.builder("walstream.sink.events").description("Events a sink accepted")
                    .tag("sink", sink).register(registry);
            retries = Counter.builder("walstream.sink.retries").description("Batches delivered again after a"
                    + " retryable failure").tag("sink", sink).register(registry);
            deadLettered = Counter.builder("walstream.sink.dead.letter.events").description("Events sent to the dead letter"
                    + " queue").tag("sink", sink).register(registry);
        }
    }
}
