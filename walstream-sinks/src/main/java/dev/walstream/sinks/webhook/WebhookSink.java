package dev.walstream.sinks.webhook;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * POSTs each batch of change events to a URL, as one JSON object, signed with HMAC.
 *
 * <pre>{@code
 * POST /hooks/changes HTTP/1.1
 * Content-Type: application/json
 * WalStream-Signature: t=1795892595,v1=5f0c...e1
 *
 * {"events":[{"id":"0/1A2B3C40:0","op":"u",...},{"id":"0/1A2B3C40:1",...}]}
 * }</pre>
 *
 * <p>Events are in the {@link ChangeEventJson} format, in commit order. Any 2xx answer means
 * delivered. Answers that may change by themselves are retryable: 408, 425, 429 and every 5xx,
 * as are timeouts and connection errors. Any other answer (400, 401, 404, a redirect...) is not:
 * the same request would get the same answer. Redirects are not followed, so a signed batch never
 * goes to a host other than the one configured.
 *
 * <p>The receiver verifies the signature with {@link HmacSigner#verify} (or its own HMAC-SHA256
 * over {@code <t>.<body>}) and drops duplicates by event id: a batch is sent again after a crash
 * or a retry.
 *
 * <p>Thread-safe, so it can be partitioned.
 */
public final class WebhookSink implements Sink {

    /** The header that carries the signature. */
    public static final String SIGNATURE_HEADER = "WalStream-Signature";

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Set<Integer> RETRYABLE_STATUSES = Set.of(408, 425, 429);

    private final String name;
    private final URI url;
    private final HmacSigner signer;
    private final Duration timeout;
    private final Clock clock;
    private final HttpClient client;

    /**
     * @param name the sink's name
     * @param url where batches are POSTed: {@code http} or {@code https}, without credentials
     * @param signer signs every request
     * @param timeout how long a request may take in all: connecting, sending and reading the whole
     *     answer
     * @throws IllegalArgumentException if the URL is not an absolute http(s) URL, or carries
     *     credentials or a fragment
     */
    public WebhookSink(String name, URI url, HmacSigner signer, Duration timeout) {
        this(name, url, signer, timeout, Clock.systemUTC());
    }

    /** With the clock that dates each signature: the seam tests use. */
    WebhookSink(String name, URI url, HmacSigner signer, Duration timeout, Clock clock) {
        this.name = Objects.requireNonNull(name, "name");
        this.url = checkUrl(url);
        this.signer = Objects.requireNonNull(signer, "signer");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("The webhook timeout must be positive, got " + timeout);
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.client = HttpClient.newBuilder()
                .connectTimeout(CONNECT_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Sends {@code batch} in one request.
     *
     * @throws SinkException retryable for 408, 425, 429, 5xx, timeouts and connection errors; not
     *     retryable for any other answer that is not 2xx
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; nothing is sent
     */
    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        byte[] body = body(batch);
        HttpRequest request = HttpRequest.newBuilder(url)
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header(SIGNATURE_HEADER, signer.sign(clock.instant(), body))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        // The request's own timeout only covers the wait for the answer's headers; this deadline
        // also covers connecting and a body the receiver trickles out byte by byte.
        CompletableFuture<HttpResponse<Void>> response =
                client.sendAsync(request, HttpResponse.BodyHandlers.discarding());
        int status;
        try {
            status = response.get(timeout.toNanos(), TimeUnit.NANOSECONDS).statusCode();
        } catch (TimeoutException e) {
            response.cancel(true);
            throw SinkException.retryable("Webhook " + name + " did not answer within " + timeout, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            // The URL stays out of messages: its query may hold a token.
            String message = "Webhook " + name + " could not be reached: " + describe(cause);
            throw cause instanceof IOException ? SinkException.retryable(message, cause)
                    : new SinkException(message, cause);
        } catch (InterruptedException e) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            throw new SinkException("Webhook " + name + " was interrupted", e);
        }
        if (status / 100 == 2) {
            return;
        }
        boolean retryable = status / 100 == 5 || RETRYABLE_STATUSES.contains(status);
        String message = "Webhook " + name + " answered HTTP " + status;
        throw retryable ? SinkException.retryable(message, null) : new SinkException(message);
    }

    /** Waits for requests in progress and releases the connections. */
    @Override
    public void close() {
        client.close();
    }

    /** The request body: {@code {"events":[...]}}, in UTF-8. */
    static byte[] body(TransactionBatch batch) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (Writer out = new OutputStreamWriter(bytes, StandardCharsets.UTF_8)) {
            out.write("{\"events\":[");
            boolean first = true;
            for (ChangeEvent event : batch.events()) {
                if (!first) {
                    out.write(',');
                }
                ChangeEventJson.write(event, out);
                first = false;
            }
            out.write("]}");
        } catch (IOException e) {
            // A ByteArrayOutputStream never fails.
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static URI checkUrl(URI url) {
        Objects.requireNonNull(url, "url");
        String scheme = url.getScheme() == null ? "" : url.getScheme().toLowerCase(Locale.ROOT);
        if (!url.isAbsolute() || !(scheme.equals("http") || scheme.equals("https")) || url.getHost() == null) {
            throw new IllegalArgumentException("A webhook URL must be an absolute http or https URL with a host");
        }
        if (url.getRawUserInfo() != null) {
            throw new IllegalArgumentException("A webhook URL must not carry credentials; requests are signed instead");
        }
        if (url.getRawFragment() != null) {
            throw new IllegalArgumentException("A webhook URL must not have a fragment");
        }
        return url;
    }

    private static String describe(Throwable e) {
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }
}
