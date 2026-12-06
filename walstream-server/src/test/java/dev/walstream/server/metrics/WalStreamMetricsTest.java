package dev.walstream.server.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.EventId;
import dev.walstream.core.event.Operation;
import dev.walstream.core.event.Row;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.postgres.SlotInfo;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class WalStreamMetricsTest {

    private static final Instant NOW = Instant.parse("2026-11-25T12:00:00Z");
    private static final TableId ITEMS = new TableId("public", "items");
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration POLL = Duration.ofMillis(1);
    // Gradle runs tests from the module directory.
    private static final Path DASHBOARD = Path.of("..", "deploy", "grafana", "dashboards", "walstream.json");

    @Test
    void countsEventsByTableAndOperation() {
        WalStreamMetrics metrics = metrics(unknownLag());

        metrics.transactionHandedOver(transaction(Operation.INSERT, Operation.INSERT, Operation.UPDATE));
        metrics.transactionHandedOver(transaction(Operation.DELETE));

        String scraped = metrics.scrape(status(CaptureStatus.Phase.STREAMING));
        assertThat(scraped).contains(
                "walstream_captured_events_total{op=\"insert\",table=\"public.items\"} 2.0",
                "walstream_captured_events_total{op=\"update\",table=\"public.items\"} 1.0",
                "walstream_captured_events_total{op=\"delete\",table=\"public.items\"} 1.0");
    }

    @Test
    void recordsDeliveriesRetriesAndDeadLettersBySink() {
        WalStreamMetrics metrics = metrics(unknownLag());

        metrics.batchDelivered("hooks", 3, Duration.ofMillis(20));
        metrics.retrying("hooks");
        metrics.deadLettered("hooks", 2);
        metrics.batchDelivered("unknown-sink", 1, Duration.ofMillis(1));

        String scraped = metrics.scrape(status(CaptureStatus.Phase.STREAMING));
        assertThat(scraped).contains(
                "walstream_sink_delivery_seconds_count{sink=\"hooks\"} 1",
                "walstream_sink_delivery_seconds_bucket{sink=\"hooks\",le=\"0.025\"} 1",
                "walstream_sink_events_total{sink=\"hooks\"} 3.0",
                "walstream_sink_retries_total{sink=\"hooks\"} 1.0",
                "walstream_sink_dead_letter_events_total{sink=\"hooks\"} 2.0");
        assertThat(scraped).doesNotContain("unknown-sink");
    }

    @Test
    void showsLagQueuesPausesAndHeartbeatsAsOfTheScrape() throws Exception {
        SlotInfo slot = new SlotInfo("s", "pgoutput", "logical", "db", true, Lsn.ZERO, Lsn.ZERO, "reserved", 8192, 4096);
        try (SlotLagProbe probe = new SlotLagProbe(() -> Optional.of(slot), Duration.ofMillis(10)).start()) {
            awaitKnown(probe);
            WalStreamMetrics metrics = metrics(probe);
            metrics.heartbeatSent();
            metrics.heartbeatFailed(new IllegalStateException("down"));

            String scraped = metrics.scrape(status(CaptureStatus.Phase.STREAMING));

            assertThat(scraped).contains(
                    "walstream_replication_lag_bytes 4096.0",
                    "walstream_slot_retained_wal_bytes 8192.0",
                    "walstream_replication_lag_seconds 2.5",
                    "walstream_streaming 1.0",
                    "walstream_sink_queue_depth{partition=\"0\",sink=\"hooks\"} 3.0",
                    "walstream_sink_queue_depth{partition=\"1\",sink=\"hooks\"} 0.0",
                    "walstream_sink_paused{sink=\"hooks\"} 1.0",
                    "walstream_heartbeats_total{result=\"sent\"} 1.0",
                    "walstream_heartbeats_total{result=\"failed\"} 1.0");
        }
    }

    @Test
    void anUnknownLagIsNotANumber() {
        WalStreamMetrics metrics = metrics(unknownLag());

        String scraped = metrics.scrape(new CaptureStatus(CaptureStatus.Phase.STARTING, Lsn.ZERO, Lsn.ZERO,
                Optional.empty(), Optional.empty(), Optional.empty(), List.of(), Optional.empty()));

        assertThat(scraped).contains("walstream_replication_lag_bytes NaN", "walstream_replication_lag_seconds NaN",
                "walstream_streaming 0.0", "walstream_sink_queue_depth{partition=\"0\",sink=\"hooks\"} NaN");
    }

    @Test
    void aFailingProbeForgetsTheLastLag() throws Exception {
        SlotInfo slot = new SlotInfo("s", "pgoutput", "logical", "db", true, Lsn.ZERO, Lsn.ZERO, "reserved", 1, 1);
        AtomicBoolean fail = new AtomicBoolean();
        try (SlotLagProbe probe = new SlotLagProbe(() -> {
            if (fail.get()) {
                throw new SQLException("connection lost");
            }
            return Optional.of(slot);
        }, Duration.ofMillis(5)).start()) {
            awaitKnown(probe);

            fail.set(true);

            await().atMost(AWAIT_TIMEOUT).pollInterval(POLL).until(() -> probe.lagBytes().isEmpty());
        }
    }

    @Test
    void exportsEveryMetricTheGrafanaDashboardQueries() throws IOException {
        WalStreamMetrics metrics = metrics(unknownLag());
        metrics.transactionHandedOver(transaction(Operation.INSERT));
        metrics.batchDelivered("hooks", 1, Duration.ofMillis(5));
        metrics.retrying("hooks");
        metrics.deadLettered("hooks", 1);
        metrics.heartbeatFailed(new SQLException("down"));
        String scraped = metrics.scrape(status(CaptureStatus.Phase.STREAMING));

        String dashboard = Files.readString(DASHBOARD);
        Matcher names = Pattern.compile("walstream_[a-z_]+").matcher(dashboard);
        List<String> queried = new ArrayList<>();
        while (names.find()) {
            queried.add(names.group());
        }

        assertThat(queried).isNotEmpty();
        assertThat(queried).allSatisfy(name -> assertThat(scraped).contains("\n" + name));
    }

    private static void awaitKnown(SlotLagProbe probe) {
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL).until(() -> probe.lagBytes().isPresent());
    }

    // Never started, so the lag stays unknown.
    private static SlotLagProbe unknownLag() {
        return new SlotLagProbe(Optional::empty, SlotLagProbe.DEFAULT_INTERVAL);
    }

    private static WalStreamMetrics metrics(SlotLagProbe probe) {
        return new WalStreamMetrics(Map.of("hooks", 2), probe, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static CaptureStatus status(CaptureStatus.Phase phase) {
        return new CaptureStatus(phase, new Lsn(0x200), new Lsn(0x100), Optional.of(NOW.minusMillis(2500)),
                Optional.of(NOW), Optional.empty(), List.of(new CaptureStatus.SinkStatus("hooks", new Lsn(0x100), true, List.of(3, 0))),
                Optional.empty());
    }

    private static TransactionBatch transaction(Operation... operations) {
        Lsn lsn = new Lsn(0x100);
        List<ChangeEvent> events = new ArrayList<>();
        for (Operation operation : operations) {
            SequencedMap<String, ColumnValue> key = new LinkedHashMap<>();
            key.put("id", ColumnValue.NULL);
            SourceInfo source = new SourceInfo("db", ITEMS, lsn, 7, NOW, false);
            Optional<Row> row = Optional.of(Row.of(key));
            events.add(new ChangeEvent(new EventId(lsn, events.size()), operation, source, key,
                    operation == Operation.INSERT ? Optional.empty() : row,
                    operation == Operation.DELETE ? Optional.empty() : row, 1));
        }
        return new TransactionBatch(7, lsn, new Lsn(0x130), NOW, events);
    }
}
