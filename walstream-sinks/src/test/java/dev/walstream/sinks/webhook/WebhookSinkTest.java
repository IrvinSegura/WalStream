package dev.walstream.sinks.webhook;

import static dev.walstream.sinks.TestEvents.inserts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import dev.walstream.core.spi.SinkException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class WebhookSinkTest {

    private static final byte[] SECRET = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    private static final Instant NOW = Instant.parse("2026-11-24T19:03:15Z");

    private final AtomicInteger status = new AtomicInteger(204);
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private HttpServer server;
    private WebhookSink sink;

    private record Request(String method, String contentType, String signature, byte[] body) {}

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/hooks", exchange -> {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                requests.add(new Request(exchange.getRequestMethod(),
                        exchange.getRequestHeaders().getFirst("Content-Type"),
                        exchange.getRequestHeaders().getFirst(WebhookSink.SIGNATURE_HEADER), body));
                if (status.get() == 302) {
                    exchange.getResponseHeaders().add("Location", "http://example.com/");
                }
                exchange.sendResponseHeaders(status.get(), -1);
            }
        });
        server.createContext("/slow", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                // Answers at once, then trickles out a body that never ends.
                exchange.sendResponseHeaders(200, 0);
                while (!stopped.await(50, TimeUnit.MILLISECONDS)) {
                    exchange.getResponseBody().write(' ');
                    exchange.getResponseBody().flush();
                }
            } catch (IOException | InterruptedException clientGone) {
                // The sink gave up and closed the connection.
            }
        });
        // A thread per exchange, so a trickling answer does not hold up the others.
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        sink = new WebhookSink("hook", url("/hooks/changes"), new HmacSigner(SECRET), Duration.ofSeconds(5),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void stopServer() {
        stopped.countDown();
        sink.close();
        server.stop(0);
    }

    @Test
    void postsTheBatchAsOneSignedJsonObject() throws Exception {
        sink.deliver(inserts(7, 1, 2));

        assertThat(requests).hasSize(1);
        Request request = requests.getFirst();
        assertThat(request.method()).isEqualTo("POST");
        assertThat(request.contentType()).isEqualTo("application/json");
        String body = new String(request.body(), StandardCharsets.UTF_8);
        assertThat(body).startsWith("{\"events\":[{\"id\":\"0/700:0\",\"op\":\"c\"")
                .contains("},{\"id\":\"0/700:1\"").endsWith("}]}");
        assertThat(request.signature()).startsWith("t=" + NOW.getEpochSecond() + ",v1=");
        assertThat(new HmacSigner(SECRET).verify(request.signature(), request.body(), NOW, Duration.ofMinutes(5)))
                .isTrue();
    }

    @Test
    void serverErrorsAndThrottlingAreRetryable() {
        for (int code : List.of(500, 503, 408, 429)) {
            status.set(code);
            assertThatThrownBy(() -> sink.deliver(inserts(1, 1)))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isTrue())
                    .hasMessage("Webhook hook answered HTTP " + code);
        }
    }

    @Test
    void otherAnswersAreNotRetryableAndRedirectsAreNotFollowed() {
        for (int code : List.of(400, 401, 404, 302)) {
            status.set(code);
            assertThatThrownBy(() -> sink.deliver(inserts(1, 1)))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isFalse())
                    .hasMessage("Webhook hook answered HTTP " + code);
        }
        assertThat(requests).hasSize(4);
    }

    @Test
    void anUnreachableEndpointIsRetryable() {
        server.stop(0);

        assertThatThrownBy(() -> sink.deliver(inserts(1, 1)))
                .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isTrue())
                .hasMessageStartingWith("Webhook hook could not be reached");
    }

    @Test
    void theTimeoutCoversTheWholeAnswerNotJustItsHeaders() {
        WebhookSink slow = new WebhookSink("slow", url("/slow"), new HmacSigner(SECRET), Duration.ofMillis(500));
        long started = System.nanoTime();
        try {
            assertThatThrownBy(() -> slow.deliver(inserts(1, 1)))
                    .isInstanceOfSatisfying(SinkException.class, e -> assertThat(e.retryable()).isTrue())
                    .hasMessage("Webhook slow did not answer within PT0.5S");
        } finally {
            stopped.countDown();
            slow.close();
        }
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
    }

    @Test
    void rejectsUrlsItShouldNotPostTo() {
        HmacSigner signer = new HmacSigner(SECRET);
        Duration timeout = Duration.ofSeconds(1);

        assertThatIllegalArgumentException()
                .isThrownBy(() -> new WebhookSink("h", URI.create("ftp://example.com/x"), signer, timeout));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new WebhookSink("h", URI.create("/relative"), signer, timeout));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new WebhookSink("h", URI.create("https://user:pw@example.com/x"), signer, timeout))
                .withMessageContaining("credentials");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new WebhookSink("h", URI.create("https://example.com/x"), signer, Duration.ZERO));
    }

    private URI url(String path) {
        return URI.create("http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort() + path);
    }
}
