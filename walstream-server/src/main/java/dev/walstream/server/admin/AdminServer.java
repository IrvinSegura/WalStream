package dev.walstream.server.admin;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureControl;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.TableSnapshotRequestResult;
import dev.walstream.engine.TableSnapshotStatus;
import dev.walstream.sinks.SinkConfig;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Locale;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import tools.jackson.databind.json.JsonMapper;

/**
 * The admin API, on the JDK's built-in HTTP server:
 *
 * <ul>
 *   <li>{@code GET /health}: 200 while snapshotting, streaming or waiting to lead (standby), 503
 *       otherwise, also when a session of another role holds the leader lock
 *   <li>{@code GET /status}: positions, lag, heartbeat and each sink's state, as JSON
 *   <li>{@code GET /metrics}: Prometheus metrics
 *   <li>{@code PUT /sinks/{name}/paused}: pause a sink; the slot stops advancing while one is
 *       paused. {@code DELETE /sinks/{name}/paused} resumes it
 *   <li>{@code POST /snapshots?table=schema.name}: read a published table again while streaming,
 *       and deliver its rows among the streamed changes (ADR-0011); {@code 202} once started
 * </ul>
 *
 * <p>The {@code PUT}, {@code DELETE} and {@code POST} endpoints change what WalStream does, so they need
 * {@code Authorization: Bearer <token>}; without a configured token they answer 403. The others
 * show positions, table and sink names but no data or secrets, and need none: listen on
 * {@code 127.0.0.1}, or behind a firewall, to keep them private. Requests are served on virtual
 * threads; request bodies are never read.
 *
 * <p>It answers only requests whose {@code Host} it expects, so a web page cannot read it through
 * DNS rebinding: a loopback name, or one of the allowed hosts. Bound to a loopback address without
 * allowed hosts, only loopback names; bound to any other address without them, any name. Slow or idle clients are cut off and the
 * number of connections is capped (the JDK server's {@code sun.net.httpserver.*} properties, unless
 * set on the command line), so they cannot use up the process' sockets.
 */
public final class AdminServer implements AutoCloseable {

    private static final Pattern SINK_PAUSED = Pattern.compile("/sinks/(" + SinkConfig.NAME_PATTERN + ")/paused");
    // Room for a schema and a table name of 63 bytes each, percent-encoded.
    private static final int MAX_QUERY_LENGTH = 512;
    private static final String JSON = "application/json; charset=utf-8";
    private static final String PROMETHEUS = "text/plain; version=0.0.4; charset=utf-8";
    private static final String BEARER = "Bearer ";
    // How long close() lets requests in progress finish.
    private static final int STOP_DELAY_SECONDS = 1;

    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

    static {
        // Read once, when the JDK server first starts; the defaults wait forever and accept any number.
        limitUnlessSet("sun.net.httpserver.maxReqTime", "10");
        limitUnlessSet("sun.net.httpserver.maxRspTime", "30");
        limitUnlessSet("sun.net.httpserver.idleInterval", "30");
        limitUnlessSet("sun.net.httpserver.maxConnections", "64");
    }

    /** What the admin API shows besides the engine's own status. */
    public interface Sources {

        /** WAL written since the slot's confirmed position; empty if unknown. */
        OptionalLong lagBytes();

        /** Every metric in the Prometheus text format. */
        String scrapeMetrics();
    }

    private final HttpServer server;
    private final ExecutorService executor;
    private final CaptureControl capture;
    private final Sources sources;
    private final Optional<byte[]> token;
    private final Clock clock;
    private final FailedAttempts failedAttempts;
    // The Host names answered besides loopback ones, lowercase; null to answer any.
    private final Set<String> allowedHosts;

    private AdminServer(HttpServer server, ExecutorService executor, CaptureControl capture, Sources sources,
            Optional<byte[]> token, Clock clock, Set<String> allowedHosts) {
        this.server = server;
        this.executor = executor;
        this.capture = capture;
        this.sources = sources;
        this.token = token;
        this.clock = clock;
        this.failedAttempts = new FailedAttempts(clock);
        boolean loopback = server.getAddress().getAddress().isLoopbackAddress();
        this.allowedHosts = allowedHosts.isEmpty() && !loopback ? null
                : allowedHosts.stream().map(host -> host.toLowerCase(Locale.ROOT)).collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Starts serving on {@code address}.
     *
     * @param token the bearer token the endpoints that change something require; empty disables them
     * @param allowedHosts the {@code Host} names answered besides loopback ones, as clients reach
     *     it (such as {@code walstream.internal}); when empty, only loopback names if bound to a
     *     loopback address, and any name otherwise
     * @throws IOException if the address cannot be bound, for example because the port is taken
     */
    public static AdminServer start(InetSocketAddress address, CaptureControl capture, Sources sources,
            Optional<String> token, Set<String> allowedHosts) throws IOException {
        return start(address, capture, sources, token, Clock.systemUTC(), allowedHosts);
    }

    static AdminServer start(InetSocketAddress address, CaptureControl capture, Sources sources,
            Optional<String> token, Clock clock, Set<String> allowedHosts) throws IOException {
        Objects.requireNonNull(capture, "capture");
        Objects.requireNonNull(sources, "sources");
        HttpServer server = HttpServer.create(address, 0);
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        AdminServer admin = new AdminServer(server, executor, capture, sources,
                token.map(value -> value.getBytes(StandardCharsets.UTF_8)), Objects.requireNonNull(clock, "clock"),
                Set.copyOf(allowedHosts));
        server.setExecutor(executor);
        server.createContext("/", admin::handle);
        server.start();
        return admin;
    }

    /** Where it listens; with port 0, the port it was given. */
    public InetSocketAddress address() {
        return server.getAddress();
    }

    /** Stops serving, letting requests in progress finish for a moment. */
    @Override
    public void close() {
        server.stop(STOP_DELAY_SECONDS);
        executor.close();
    }

    // The exchange closes last, after any 500 went out: closed first, it would end the connection
    // with no answer.
    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            route(exchange);
        }
    }

    private void route(HttpExchange exchange) throws IOException {
        try {
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            if (!expectedHost(exchange.getRequestHeaders().getFirst("Host"))) {
                error(exchange, 421, "This server does not answer requests for that host");
                return;
            }
            String path = exchange.getRequestURI().getRawPath();
            Matcher sinkPaused = SINK_PAUSED.matcher(path);
            switch (path) {
                case "/health" -> {
                    if (allows(exchange, "Use GET", "GET")) {
                        health(exchange);
                    }
                }
                case "/status" -> {
                    if (allows(exchange, "Use GET", "GET")) {
                        send(exchange, 200, JSON, json(status()));
                    }
                }
                case "/metrics" -> {
                    if (allows(exchange, "Use GET", "GET")) {
                        send(exchange, 200, PROMETHEUS, sources.scrapeMetrics());
                    }
                }
                case "/snapshots" -> {
                    if (allows(exchange, "Use POST", "POST") && authorizedAction(exchange)) {
                        snapshotTable(exchange);
                    }
                }
                default -> {
                    if (!sinkPaused.matches()) {
                        error(exchange, 404, "No such endpoint");
                    } else if (allows(exchange, "Use PUT to pause the sink, DELETE to resume it", "PUT", "DELETE")
                            && authorizedAction(exchange)) {
                        sinkPaused(exchange, sinkPaused.group(1));
                    }
                }
            }
        } catch (RuntimeException e) {
            // Never the request's fault, and never a reason to show internals: the server's log
            // is the process' stderr.
            System.err.println("warning: admin API request failed: " + e);
            if (exchange.getResponseCode() == -1) {
                try {
                    error(exchange, 500, "Internal error");
                } catch (IOException | RuntimeException ignored) {
                    // The client went away; nothing more to tell it.
                }
            }
        }
    }

    private boolean expectedHost(String hostHeader) {
        if (allowedHosts == null) {
            return true;
        }
        String host = hostName(hostHeader);
        return host != null && (isLoopbackName(host) || allowedHosts.contains(host.toLowerCase(Locale.ROOT)));
    }

    static boolean isLoopbackName(String host) {
        return host.equalsIgnoreCase("localhost") || host.equals("127.0.0.1") || host.equals("::1");
    }

    // The host part of a Host header, which may carry a port and, for IPv6, brackets; null if none.
    static String hostName(String hostHeader) {
        if (hostHeader == null) {
            return null;
        }
        String host = hostHeader.strip();
        if (host.startsWith("[")) {
            int end = host.indexOf(']');
            host = end < 0 ? host : host.substring(1, end);
        } else if (host.indexOf(':') >= 0) {
            host = host.substring(0, host.indexOf(':'));
        }
        return host.isEmpty() ? null : host;
    }

    private static void limitUnlessSet(String property, String value) {
        if (System.getProperty(property) == null) {
            System.setProperty(property, value);
        }
    }

    // Whether the request uses one of the methods the path takes; answers 405, with the methods
    // in Allow, when it does not. Checked before the token, so a wrong method says so first.
    private static boolean allows(HttpExchange exchange, String hint, String... methods) throws IOException {
        if (List.of(methods).contains(exchange.getRequestMethod())) {
            return true;
        }
        exchange.getResponseHeaders().set("Allow", String.join(", ", methods));
        error(exchange, 405, hint);
        return false;
    }

    private void health(HttpExchange exchange) throws IOException {
        CaptureStatus.Phase phase = capture.status().phase();
        // A standby is healthy: restarting it would not make it lead sooner.
        String health = switch (phase) {
            case SNAPSHOT, STREAMING -> "UP";
            case STANDBY -> "STANDBY";
            default -> "DOWN";
        };
        send(exchange, health.equals("DOWN") ? 503 : 200, JSON, json(Map.of("status", health, "phase", phase.name())));
    }

    // The sink's paused state is the resource: PUT pauses, DELETE resumes.
    private void sinkPaused(HttpExchange exchange, String sink) throws IOException {
        boolean pause = exchange.getRequestMethod().equals("PUT");
        boolean found = pause ? capture.pauseSink(sink) : capture.resumeSink(sink);
        if (!found) {
            error(exchange, 404, "No sink named " + sink);
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("sink", sink);
        body.put("paused", pause);
        if (pause) {
            body.put("warning", "While a sink is paused the slot does not advance and PostgreSQL retains WAL");
        }
        send(exchange, 200, JSON, json(body));
    }

    private void snapshotTable(HttpExchange exchange) throws IOException {
        Optional<TableId> table = tableParameter(exchange.getRequestURI().getRawQuery());
        if (table.isEmpty()) {
            error(exchange, 400, "Name the table once, as ?table=schema.name");
            return;
        }
        TableSnapshotRequestResult result = capture.snapshotTable(table.get());
        int code = switch (result.outcome()) {
            case STARTED -> 202;
            case NOT_STREAMING, BUSY -> 409;
            case REFUSED -> 422;
            case UNAVAILABLE -> 503;
        };
        if (code != 202) {
            error(exchange, code, result.message());
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("table", table.get().toString());
        body.put("started", true);
        body.put("message", result.message());
        send(exchange, code, JSON, json(body));
    }

    // The `table` query parameter, parsed; empty if missing, repeated or malformed.
    static Optional<TableId> tableParameter(String rawQuery) {
        if (rawQuery == null || rawQuery.length() > MAX_QUERY_LENGTH) {
            return Optional.empty();
        }
        Optional<TableId> table = Optional.empty();
        for (String pair : rawQuery.split("&")) {
            int equals = pair.indexOf('=');
            if (equals < 0 || !pair.substring(0, equals).equals("table")) {
                continue;
            }
            if (table.isPresent()) {
                return Optional.empty();
            }
            try {
                table = Optional.of(TableId.parse(URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8)));
            } catch (IllegalArgumentException e) {
                return Optional.empty();
            }
        }
        return table;
    }

    // With the admin token; answers the request itself when it is not. The right token always
    // passes; a client past its wrong tokens' limit is told to wait (see FailedAttempts).
    private boolean authorizedAction(HttpExchange exchange) throws IOException {
        if (token.isEmpty()) {
            error(exchange, 403, "Admin actions are off: no admin token is configured");
            return false;
        }
        InetAddress client = exchange.getRemoteAddress().getAddress();
        if (authorized(exchange.getRequestHeaders().getFirst("Authorization"))) {
            failedAttempts.succeeded(client);
            return true;
        }
        Optional<Duration> wait = failedAttempts.failed(client);
        if (wait.isPresent()) {
            long seconds = ceilSeconds(wait.get());
            exchange.getResponseHeaders().set("Retry-After", Long.toString(seconds));
            error(exchange, 429, "Too many requests with a wrong admin token; wait " + seconds + " s");
            return false;
        }
        exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
        error(exchange, 401, "Send the admin token as Authorization: Bearer <token>");
        return false;
    }

    // Whole seconds, rounded up and at least 1, as Retry-After takes them.
    private static long ceilSeconds(Duration wait) {
        return Math.max(1, (wait.toMillis() + 999) / 1000);
    }

    // Constant time, so the time an answer takes says nothing about how much of a guess matched.
    private boolean authorized(String header) {
        if (header == null || !header.startsWith(BEARER)) {
            return false;
        }
        byte[] given = header.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(given, token.orElseThrow());
    }

    private Map<String, Object> status() {
        CaptureStatus status = capture.status();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("phase", status.phase().name());
        body.put("receivedLsn", status.receivedLsn().toString());
        body.put("deliveredLsn", status.deliveredLsn().toString());
        OptionalLong lagBytes = sources.lagBytes();
        body.put("lagBytes", lagBytes.isPresent() ? lagBytes.getAsLong() : null);
        body.put("lagSeconds", status.deliveryLag(Instant.now(clock)).map(lag -> lag.toMillis() / 1000.0)
                .orElse(null));
        body.put("lastDeliveredCommit", status.lastDeliveredCommit().map(Instant::toString).orElse(null));
        body.put("lastHeartbeat", status.lastHeartbeat().map(Instant::toString).orElse(null));
        body.put("heartbeatFailure", status.heartbeatFailure().orElse(null));
        List<Map<String, Object>> sinks = status.sinks().stream().map(sink -> {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("name", sink.name());
            entry.put("deliveredLsn", sink.deliveredLsn().toString());
            entry.put("paused", sink.paused());
            entry.put("queueDepths", sink.queueDepths());
            return entry;
        }).toList();
        body.put("sinks", sinks);
        body.put("tableSnapshot", status.tableSnapshot().map(AdminServer::tableSnapshot).orElse(null));
        return body;
    }

    private static Map<String, Object> tableSnapshot(TableSnapshotStatus snapshot) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("table", snapshot.table().toString());
        entry.put("state", snapshot.state().name());
        entry.put("chunks", snapshot.chunks());
        entry.put("rowsRead", snapshot.rowsRead());
        entry.put("rowsDropped", snapshot.rowsDropped());
        entry.put("startedAt", snapshot.startedAt().toString());
        entry.put("endedAt", snapshot.endedAt().map(Instant::toString).orElse(null));
        entry.put("failure", snapshot.failure().orElse(null));
        return entry;
    }

    private static void error(HttpExchange exchange, int code, String message) throws IOException {
        send(exchange, code, JSON, json(Map.of("error", message)));
    }

    private static String json(Object body) {
        return JSON_MAPPER.writeValueAsString(body);
    }

    private static void send(HttpExchange exchange, int code, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
