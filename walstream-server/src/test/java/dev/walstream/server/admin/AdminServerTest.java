package dev.walstream.server.admin;

import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureControl;
import dev.walstream.engine.CaptureStatus;
import dev.walstream.engine.TableSnapshotRequestResult;
import dev.walstream.engine.TableSnapshotStatus;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class AdminServerTest {

    private static final String TOKEN = "an-admin-token-for-tests";
    private static final Instant NOW = Instant.parse("2026-11-25T12:00:10Z");

    private final FakeCapture capture = new FakeCapture();
    private final HttpClient client = HttpClient.newHttpClient();
    private AdminServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
        }
        client.close();
    }

    @Test
    void refusesAHostOtherThanLocalhostOnALoopbackAddress() throws Exception {
        start(Optional.empty());

        assertThat(rawGet("/status", "attacker.example:" + server.address().getPort())).startsWith("HTTP/1.1 421");
        assertThat(rawGet("/status", "localhost:" + server.address().getPort())).startsWith("HTTP/1.1 200");
    }

    @Test
    void recognizesLoopbackHostHeaders() {
        assertThat(AdminServer.hostName("LOCALHOST:8090")).isEqualTo("LOCALHOST");
        assertThat(AdminServer.hostName("[::1]:8090")).isEqualTo("::1");
        assertThat(AdminServer.hostName("walstream.internal")).isEqualTo("walstream.internal");
        assertThat(AdminServer.hostName(":8090")).isNull();
        assertThat(AdminServer.hostName(null)).isNull();
        assertThat(AdminServer.isLoopbackName("localhost")).isTrue();
        assertThat(AdminServer.isLoopbackName("127.0.0.1")).isTrue();
        assertThat(AdminServer.isLoopbackName("::1")).isTrue();
        assertThat(AdminServer.isLoopbackName("localhost.attacker.example")).isFalse();
        assertThat(AdminServer.isLoopbackName("10.0.0.1")).isFalse();
    }

    @Test
    void answersTheAllowedHostsBesidesLocalhost() throws Exception {
        start(Optional.empty(), Set.of("WalStream.Internal"));

        int port = server.address().getPort();
        assertThat(rawGet("/status", "walstream.internal:" + port)).startsWith("HTTP/1.1 200");
        assertThat(rawGet("/status", "localhost:" + port)).startsWith("HTTP/1.1 200");
        assertThat(rawGet("/status", "attacker.example:" + port)).startsWith("HTTP/1.1 421");
    }

    @Test
    void connectionsThatNeverSendARequestDoNotLockOutHealthChecks() throws Exception {
        start(Optional.empty());
        List<Socket> silent = new ArrayList<>();
        try {
            // More than the 64 connections the server accepts at once.
            for (int i = 0; i < 100; i++) {
                silent.add(new Socket(server.address().getAddress(), server.address().getPort()));
            }

            assertThat(get("/health").statusCode()).isEqualTo(200);
        } finally {
            for (Socket socket : silent) {
                socket.close();
            }
        }
    }

    @Test
    void healthIsUpOnlyWhileSnapshottingStreamingOrWaitingToLead() throws Exception {
        start(Optional.empty());

        capture.phase = CaptureStatus.Phase.STREAMING;
        HttpResponse<String> up = get("/health");
        assertThat(up.statusCode()).isEqualTo(200);
        assertThat(up.body()).contains("\"status\":\"UP\"");

        // Restarting a standby would not make it lead sooner.
        capture.phase = CaptureStatus.Phase.STANDBY;
        HttpResponse<String> standby = get("/health");
        assertThat(standby.statusCode()).isEqualTo(200);
        assertThat(standby.body()).contains("\"status\":\"STANDBY\"", "\"phase\":\"STANDBY\"");

        capture.phase = CaptureStatus.Phase.FAILED;
        HttpResponse<String> down = get("/health");
        assertThat(down.statusCode()).isEqualTo(503);
        assertThat(down.body()).contains("\"status\":\"DOWN\"", "\"phase\":\"FAILED\"");
    }

    @Test
    void statusShowsPositionsLagAndSinks() throws Exception {
        start(Optional.empty());

        HttpResponse<String> status = get("/status");

        assertThat(status.statusCode()).isEqualTo(200);
        assertThat(status.headers().firstValue("Content-Type")).contains("application/json; charset=utf-8");
        assertThat(status.headers().firstValue("Cache-Control")).contains("no-store");
        assertThat(status.body()).contains(
                "\"phase\":\"STREAMING\"",
                "\"receivedLsn\":\"0/200\"",
                "\"deliveredLsn\":\"0/100\"",
                "\"lagBytes\":4096",
                "\"lagSeconds\":10.0",
                "\"lastHeartbeat\":null",
                "\"heartbeatFailure\":null",
                "{\"name\":\"hooks\",\"deliveredLsn\":\"0/100\",\"paused\":false,\"queueDepths\":[1,0]}");
    }

    @Test
    void servesTheMetrics() throws Exception {
        start(Optional.empty());

        HttpResponse<String> metrics = get("/metrics");

        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.headers().firstValue("Content-Type")).hasValueSatisfying(
                type -> assertThat(type).startsWith("text/plain; version=0.0.4"));
        assertThat(metrics.body()).isEqualTo("walstream_up 1\n");
    }

    @Test
    void pausesAndResumesASinkWithTheToken() throws Exception {
        start(Optional.of(TOKEN));

        HttpResponse<String> paused = send("PUT", "/sinks/hooks/paused", "Bearer " + TOKEN);
        assertThat(paused.statusCode()).isEqualTo(200);
        assertThat(paused.body()).contains("\"paused\":true", "\"warning\"");
        assertThat(capture.paused).containsExactly("hooks");

        HttpResponse<String> resumed = send("DELETE", "/sinks/hooks/paused", "Bearer " + TOKEN);
        assertThat(resumed.statusCode()).isEqualTo(200);
        assertThat(capture.paused).isEmpty();

        assertThat(send("PUT", "/sinks/missing/paused", "Bearer " + TOKEN).statusCode()).isEqualTo(404);
    }

    @Test
    void refusesToPauseWithoutTheRightToken() throws Exception {
        start(Optional.of(TOKEN));

        assertThat(send("PUT", "/sinks/hooks/paused", null).statusCode()).isEqualTo(401);
        assertThat(send("PUT", "/sinks/hooks/paused", "Bearer wrong-token-of-same-size").statusCode()).isEqualTo(401);
        assertThat(send("PUT", "/sinks/hooks/paused", TOKEN).statusCode()).isEqualTo(401);
        assertThat(capture.paused).isEmpty();
    }

    @Test
    void tooManyWrongTokensAreToldToWaitButTheRightOneStillPasses() throws Exception {
        start(Optional.of(TOKEN));
        for (int i = 0; i < FailedAttempts.MAX_FAILURES; i++) {
            assertThat(send("PUT", "/sinks/hooks/paused", "Bearer wrong-token-of-same-size").statusCode())
                    .isEqualTo(401);
        }

        HttpResponse<String> tooMany = send("PUT", "/sinks/hooks/paused", "Bearer wrong-token-of-same-size");

        assertThat(tooMany.statusCode()).isEqualTo(429);
        assertThat(tooMany.headers().firstValue("Retry-After")).contains("60");
        assertThat(capture.paused).isEmpty();
        // Another process on the same host cannot lock the operator out.
        assertThat(send("PUT", "/sinks/hooks/paused", "Bearer " + TOKEN).statusCode()).isEqualTo(200);
        assertThat(capture.paused).containsExactly("hooks");
    }

    @Test
    void withoutATokenPausingIsOff() throws Exception {
        start(Optional.empty());

        HttpResponse<String> response = send("PUT", "/sinks/hooks/paused", "Bearer anything-at-all-here");

        assertThat(response.statusCode()).isEqualTo(403);
        assertThat(capture.paused).isEmpty();
    }

    @Test
    void answersWrongMethodsAndUnknownPaths() throws Exception {
        start(Optional.of(TOKEN));

        assertThat(post("/status", "Bearer " + TOKEN).statusCode()).isEqualTo(405);
        HttpResponse<String> postPaused = post("/sinks/hooks/paused", "Bearer " + TOKEN);
        assertThat(postPaused.statusCode()).isEqualTo(405);
        assertThat(postPaused.headers().firstValue("Allow")).contains("PUT, DELETE");
        assertThat(get("/snapshots").headers().firstValue("Allow")).contains("POST");
        // The routes of an earlier version, with verbs in them, are gone.
        assertThat(post("/sinks/hooks/pause", "Bearer " + TOKEN).statusCode()).isEqualTo(404);
        assertThat(post("/snapshot?table=public.orders", "Bearer " + TOKEN).statusCode()).isEqualTo(404);
        assertThat(get("/").statusCode()).isEqualTo(404);
        assertThat(get("/sinks/hooks/stop").statusCode()).isEqualTo(404);
        assertThat(capture.paused).isEmpty();
    }

    @Test
    void startsATableSnapshotWithTheTokenAndShowsItsProgress() throws Exception {
        start(Optional.of(TOKEN));

        HttpResponse<String> started = post("/snapshots?table=sales.Order%20Lines", "Bearer " + TOKEN);

        assertThat(started.statusCode()).isEqualTo(202);
        assertThat(started.body()).contains("\"table\":\"sales.Order Lines\"", "\"started\":true");
        assertThat(capture.snapshotRequests).containsExactly(new TableId("sales", "Order Lines"));

        capture.tableSnapshot = new TableSnapshotStatus(new TableId("sales", "orders"),
                TableSnapshotStatus.State.FAILED, 3, 3072, 5, NOW.minusSeconds(5), Optional.of(NOW),
                Optional.of("The database refused a chunk read (SQLSTATE 42501)"));
        assertThat(get("/status").body()).contains("\"tableSnapshot\":{\"table\":\"sales.orders\"",
                "\"state\":\"FAILED\"", "\"chunks\":3", "\"rowsRead\":3072", "\"rowsDropped\":5",
                "\"failure\":\"The database refused a chunk read (SQLSTATE 42501)\"");
    }

    @Test
    void mapsEveryRefusalOfATableSnapshotToItsStatus() throws Exception {
        start(Optional.of(TOKEN));

        capture.snapshotAnswer = new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.BUSY, "busy");
        assertThat(post("/snapshots?table=public.orders", "Bearer " + TOKEN).statusCode()).isEqualTo(409);
        capture.snapshotAnswer = new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.NOT_STREAMING, "not yet");
        assertThat(post("/snapshots?table=public.orders", "Bearer " + TOKEN).statusCode()).isEqualTo(409);
        capture.snapshotAnswer = new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.REFUSED, "no key");
        HttpResponse<String> refused = post("/snapshots?table=public.orders", "Bearer " + TOKEN);
        assertThat(refused.statusCode()).isEqualTo(422);
        assertThat(refused.body()).contains("no key");
        capture.snapshotAnswer = new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.UNAVAILABLE, "down");
        assertThat(post("/snapshots?table=public.orders", "Bearer " + TOKEN).statusCode()).isEqualTo(503);
    }

    @Test
    void aTableSnapshotNeedsTheTokenAndOneTable() throws Exception {
        start(Optional.of(TOKEN));

        assertThat(post("/snapshots?table=public.orders", null).statusCode()).isEqualTo(401);
        assertThat(get("/snapshots?table=public.orders").statusCode()).isEqualTo(405);
        assertThat(post("/snapshots", "Bearer " + TOKEN).statusCode()).isEqualTo(400);
        assertThat(post("/snapshots?table=a.b.c", "Bearer " + TOKEN).statusCode()).isEqualTo(400);
        assertThat(post("/snapshots?table=a.b&table=c.d", "Bearer " + TOKEN).statusCode()).isEqualTo(400);
        assertThat(capture.snapshotRequests).isEmpty();
    }

    @Test
    void readsTheTableParameter() {
        assertThat(AdminServer.tableParameter("table=orders")).contains(new TableId("public", "orders"));
        assertThat(AdminServer.tableParameter("chunk=1&table=crm.users")).contains(new TableId("crm", "users"));
        assertThat(AdminServer.tableParameter("table=")).isEmpty();
        assertThat(AdminServer.tableParameter("table=%zz")).isEmpty();
        assertThat(AdminServer.tableParameter("tables=crm.users")).isEmpty();
        assertThat(AdminServer.tableParameter(null)).isEmpty();
        assertThat(AdminServer.tableParameter("table=" + "x".repeat(600))).isEmpty();
    }

    private void start(Optional<String> token) throws Exception {
        start(token, Set.of());
    }

    private void start(Optional<String> token, Set<String> allowedHosts) throws Exception {
        AdminServer.Sources sources = new AdminServer.Sources() {
            @Override
            public OptionalLong lagBytes() {
                return OptionalLong.of(4096);
            }

            @Override
            public String scrapeMetrics() {
                return "walstream_up 1\n";
            }
        };
        server = AdminServer.start(new InetSocketAddress("127.0.0.1", 0), capture, sources, token,
                Clock.fixed(NOW, ZoneOffset.UTC), allowedHosts);
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String authorization) throws Exception {
        return send("POST", path, authorization);
    }

    private HttpResponse<String> send(String method, String path, String authorization) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).method(method, HttpRequest.BodyPublishers.noBody());
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    // The JDK client will not send a Host header of our choosing, so this one is written by hand.
    private String rawGet(String path, String host) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", server.address().getPort())) {
            socket.setSoTimeout(5_000);
            String request = "GET " + path + " HTTP/1.1\r\nHost: " + host + "\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
        }
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + server.address().getPort() + path);
    }

    /** A capture whose status the test sets, and that records which sinks are paused. */
    private static final class FakeCapture implements CaptureControl {

        volatile CaptureStatus.Phase phase = CaptureStatus.Phase.STREAMING;
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final List<TableId> snapshotRequests = new CopyOnWriteArrayList<>();
        volatile TableSnapshotRequestResult snapshotAnswer =
                new TableSnapshotRequestResult(TableSnapshotRequestResult.Outcome.STARTED, "started");
        volatile TableSnapshotStatus tableSnapshot;

        @Override
        public CaptureStatus status() {
            return new CaptureStatus(phase, new Lsn(0x200), new Lsn(0x100),
                    Optional.of(NOW.minusSeconds(10)), Optional.empty(), Optional.empty(),
                    List.of(new CaptureStatus.SinkStatus("hooks", new Lsn(0x100), paused.contains("hooks"),
                            List.of(1, 0))), Optional.ofNullable(tableSnapshot));
        }

        @Override
        public TableSnapshotRequestResult snapshotTable(TableId table) {
            snapshotRequests.add(table);
            return snapshotAnswer;
        }

        @Override
        public boolean pauseSink(String sink) {
            if (!sink.equals("hooks")) {
                return false;
            }
            paused.add(sink);
            return true;
        }

        @Override
        public boolean resumeSink(String sink) {
            if (!sink.equals("hooks")) {
                return false;
            }
            paused.remove(sink);
            return true;
        }
    }
}
