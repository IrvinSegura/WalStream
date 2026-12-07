package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.file.JsonLinesDeadLetterQueue;
import dev.walstream.sinks.webhook.HmacSigner;
import dev.walstream.sinks.webhook.WebhookSink;
import dev.walstream.testkit.RecordingSink;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The acceptance test of the dead letter queue (ADR-0005): a webhook that answers 500 is retried, the batch ends in the dead
 * letter queue, and the stream goes on and confirms past it.
 */
@Timeout(120)
class WebhookDeadLetterIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final byte[] SECRET = "an integration test secret, 32 b".getBytes(StandardCharsets.US_ASCII);
    private static final int ATTEMPTS = 3;

    @TempDir
    Path directory;

    @Test
    void aBatchTheWebhookKeepsRejectingIsRetriedThenDeadLetteredAndTheStreamGoesOn() throws Exception {
        publishedTable("hook_items", "id int PRIMARY KEY, name text", "hook_pub", "hook_slot");
        execute("INSERT INTO hook_items VALUES (1, 'first')", "INSERT INTO hook_items VALUES (2, 'poison')",
                "INSERT INTO hook_items VALUES (3, 'last')");

        List<String> bodies = new CopyOnWriteArrayList<>();
        List<Boolean> signed = new CopyOnWriteArrayList<>();
        HmacSigner signer = new HmacSigner(SECRET);
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/hooks", exchange -> {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                String text = new String(body, StandardCharsets.UTF_8);
                bodies.add(text);
                signed.add(signer.verify(exchange.getRequestHeaders().getFirst(WebhookSink.SIGNATURE_HEADER), body,
                        Instant.now(), Duration.ofMinutes(5)));
                exchange.sendResponseHeaders(text.contains("\"poison\"") ? 500 : 204, -1);
            }
        });
        server.start();
        URI url = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/hooks/changes");
        Path deadLetters = directory.resolve("dlq/webhook.jsonl");
        RecordingSink recorder = new RecordingSink("recorder");

        try (WebhookSink webhook = new WebhookSink("webhook", url, signer, Duration.ofSeconds(5));
                JsonLinesDeadLetterQueue queue = JsonLinesDeadLetterQueue.open(deadLetters)) {
            SinkConfig webhookConfig = new SinkConfig(webhook, 1, 0,
                    new RetryPolicy(ATTEMPTS, Duration.ofMillis(50), Duration.ofMillis(200)), Optional.of(queue));
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config("hook_slot", "hook_pub"),
                    List.of(webhookConfig, SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, true, 0)));
            try {
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && recorder.transactions().size() == 3);
                Lsn last = recorder.transactions().getLast().endLsn();
                await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("hook_slot").equals(last));
            } finally {
                runner.stop();
                server.stop(0);
            }
        }

        // Once for each good transaction, ATTEMPTS times for the rejected one.
        assertThat(bodies.stream().filter(body -> body.contains("\"poison\""))).hasSize(ATTEMPTS);
        assertThat(bodies.stream().filter(body -> body.contains("\"first\""))).hasSize(1);
        assertThat(bodies.stream().filter(body -> body.contains("\"last\""))).hasSize(1);
        assertThat(signed).isNotEmpty().allMatch(valid -> valid);
        List<String> lines = Files.readAllLines(deadLetters, StandardCharsets.UTF_8);
        assertThat(lines).singleElement().asString()
                .contains("\"sink\":\"webhook\"", "\"attempts\":" + ATTEMPTS,
                        "\"error\":\"SinkException: Webhook webhook answered HTTP 500\"",
                        "\"event\":{\"id\":\"", "\"name\":\"poison\"");
    }
}
