package dev.walstream.pgwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The protocol against a scripted server on a local socket, one conversation per test. */
@Timeout(30)
class ReplicationConnectionTest {

    @Test
    void authenticatesStreamsAndAnswersAKeepaliveThatAsksForIt() throws Exception {
        List<String> commands = new ArrayList<>();
        List<Byte> clientCopyMessages = new CopyOnWriteArrayList<>();
        try (FakeServer server = FakeServer.start(conversation -> {
            Map<String, String> startup = conversation.readStartup();
            assertThat(startup).containsEntry("replication", "database").containsEntry("user", "walstream");
            conversation.send('R', bytes(conversation.intBytes(5), new byte[] {1, 2, 3, 4}));
            Message password = conversation.read();
            assertThat(cString(password.body())).isEqualTo(Md5Password.answer("walstream", "secret",
                    new byte[] {1, 2, 3, 4}));
            conversation.ready(4242);
            commands.add(cString(conversation.read().body()));
            conversation.send('T', new byte[] {0, 0});
            conversation.send('D', dataRow("7123", "1", "0/1A2B3C", "orders"));
            conversation.send('C', "IDENTIFY_SYSTEM\0".getBytes(StandardCharsets.UTF_8));
            conversation.send('Z', new byte[] {'I'});
            commands.add(cString(conversation.read().body()));
            conversation.send('W', new byte[] {0, 0, 0});
            conversation.send('d', xLogData(0x100, "B".getBytes(StandardCharsets.UTF_8)));
            conversation.send('d', xLogData(0x200, "C".getBytes(StandardCharsets.UTF_8)));
            conversation.send('d', keepalive(0x300, true));
            Message status = conversation.read();
            clientCopyMessages.add(status.body()[0]);
            assertThat(status.longAt(9)).as("flushed").isEqualTo(0x180L);
            Message copyDone = conversation.read();
            assertThat(copyDone.type()).isEqualTo('c');
            conversation.send('c', new byte[0]);
            conversation.send('C', "COPY 0\0".getBytes(StandardCharsets.UTF_8));
            conversation.send('Z', new byte[] {'I'});
            assertThat(conversation.read().type()).isEqualTo('X');
        })) {
            try (ReplicationConnection connection = ReplicationConnection.open(server.settings())) {
                assertThat(connection.backendPid()).isEqualTo(4242);
                assertThat(connection.serverMajorVersion()).isEqualTo(17);
                SystemIdentity identity = connection.identifySystem();
                assertThat(identity).isEqualTo(new SystemIdentity("7123", 1, 0x1A2B3CL, Optional.of("orders")));

                Map<String, String> options = new LinkedHashMap<>();
                options.put("proto_version", "1");
                options.put("publication_names", "orders_pub");
                connection.startLogicalReplication("orders_slot", 0x10, options);
                List<XLogData> received = new ArrayList<>();
                long giveUp = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (received.size() < 2 && System.nanoTime() < giveUp) {
                    XLogData data = connection.readPending();
                    if (data != null) {
                        received.add(data);
                    }
                }
                assertThat(received).extracting(XLogData::walStart).containsExactly(0x100L, 0x200L);
                assertThat(new String(received.get(1).data(), StandardCharsets.UTF_8)).isEqualTo("C");
                connection.confirm(0x180);
                // The keepalive asks for an answer: reading it sends the status update.
                while (System.nanoTime() < giveUp && clientCopyMessages.isEmpty()) {
                    connection.readPending();
                    Thread.sleep(5);
                }
            }
            server.awaitEnd();
        }
        assertThat(commands).containsExactly("IDENTIFY_SYSTEM", "START_REPLICATION SLOT \"orders_slot\" LOGICAL 0/10"
                + " (\"proto_version\" '1', \"publication_names\" 'orders_pub')");
        assertThat(clientCopyMessages).containsExactly((byte) 'r');
    }

    @Test
    void neverSendsThePasswordInClearTextWithoutTls() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('R', conversation.intBytes(3));
            assertThat(conversation.readOrEnd()).isNull();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.INVALID_AUTHORIZATION))
                    .hasMessageContaining("clear text");
            server.awaitEnd();
        }
    }

    @Test
    void refusesAServerThatSkipsTheEndOfScram() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('R', bytes(conversation.intBytes(10), "SCRAM-SHA-256\0\0".getBytes(StandardCharsets.UTF_8)));
            conversation.read();
            // Accepts without ever proving it knows the password.
            conversation.ready(1);
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .hasMessageContaining("without proving it knows the password");
            server.awaitEnd();
        }
    }

    @Test
    void reportsTheServersErrorWithItsState() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('E', "SFATAL\0C28P01\0Mpassword authentication failed\0\0".getBytes(StandardCharsets.UTF_8));
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("28P01"));
            server.awaitEnd();
        }
    }

    @Test
    void reportsAMissingSlotWithItsState() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.ready(1);
            conversation.read();
            conversation.send('E', "SERROR\0C42704\0Mreplication slot \"x\" does not exist\0\0"
                    .getBytes(StandardCharsets.UTF_8));
            conversation.send('Z', new byte[] {'I'});
            conversation.readOrEnd();
        })) {
            try (ReplicationConnection connection = ReplicationConnection.open(server.settings())) {
                assertThatThrownBy(() -> connection.startLogicalReplication("x", 0, Map.of()))
                        .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("42704"));
            }
            server.awaitEnd();
        }
    }

    @Test
    void triesTheNextServerWhenOneCannotBeReached() throws Exception {
        int closedPort;
        try (ServerSocket unused = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closedPort = unused.getLocalPort();
        }
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.ready(9);
            conversation.readOrEnd();
        })) {
            ConnectionSettings settings = server.settings();
            ConnectionSettings twoServers = new ConnectionSettings(List.of(new ConnectionSettings.Endpoint("127.0.0.1",
                    closedPort), settings.endpoints().getFirst()), "orders", "walstream", "secret", "test",
                    TlsMode.DISABLE, Optional.empty(), Duration.ofSeconds(5));

            try (ReplicationConnection connection = ReplicationConnection.open(twoServers)) {
                assertThat(connection.backendPid()).isEqualTo(9);
            }
            server.awaitEnd();
        }
    }

    @Test
    void requiredTlsRefusesAServerWithout() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            assertThat(conversation.input.readInt()).isEqualTo(8);
            assertThat(conversation.input.readInt()).isEqualTo(FrontendMessages.SSL_REQUEST_CODE);
            conversation.output.write('N');
            conversation.output.flush();
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings(TlsMode.REQUIRE)))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.UNABLE_TO_CONNECT))
                    .hasMessageContaining("does not accept TLS");
            server.awaitEnd();
        }
    }

    @Test
    void refusesBytesSentAfterTheTlsAnswer() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.input.readInt();
            conversation.input.readInt();
            // As a man in the middle would: the answer, then a message that skips TLS.
            conversation.output.write(bytes(new byte[] {'S', 'R', 0, 0, 0, 8}, conversation.intBytes(0)));
            conversation.output.flush();
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings(TlsMode.REQUIRE)))
                    .hasMessageContaining("injected");
            server.awaitEnd();
        }
    }

    @Test
    void refusesAMethodRequireAuthLeavesOutBeforeAnswering() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('R', bytes(intBytes(5), new byte[] {1, 2, 3, 4}));
            // The client hangs up instead of sending the hash.
            assertThat(conversation.readOrEnd()).isNull();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings(EnumSet.of(
                    AuthenticationMethod.SCRAM_SHA_256))))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.INVALID_AUTHORIZATION))
                    .hasMessageContaining("requireAuth");
            server.awaitEnd();
        }
    }

    @Test
    void refusesAServerThatAsksForNothingUnlessRequireAuthAllowsIt() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            // trust in pg_hba.conf, or a man in the middle that skips authentication.
            conversation.ready(3);
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings(EnumSet.of(
                    AuthenticationMethod.SCRAM_SHA_256, AuthenticationMethod.MD5))))
                    .hasMessageContaining("no authentication at all");
            server.awaitEnd();
        }
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.ready(3);
            conversation.readOrEnd();
        })) {
            try (ReplicationConnection connection = ReplicationConnection.open(server.settings(EnumSet.of(
                    AuthenticationMethod.NONE)))) {
                assertThat(connection.backendPid()).isEqualTo(3);
            }
            server.awaitEnd();
        }
    }

    @Test
    void triesTheNextServerWhenOneRefuses() throws Exception {
        try (FakeServer shuttingDown = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('E', "SFATAL\0C57P03\0Mthe database system is shutting down\0\0"
                    .getBytes(StandardCharsets.UTF_8));
        });
                FakeServer healthy = FakeServer.start(conversation -> {
                    conversation.readStartup();
                    conversation.ready(11);
                    conversation.readOrEnd();
                })) {
            ConnectionSettings twoServers = new ConnectionSettings(List.of(
                    shuttingDown.settings().endpoints().getFirst(), healthy.settings().endpoints().getFirst()),
                    "orders", "walstream", "secret", "test", TlsMode.DISABLE, Optional.empty(), Duration.ofSeconds(5));

            try (ReplicationConnection connection = ReplicationConnection.open(twoServers)) {
                assertThat(connection.backendPid()).isEqualTo(11);
            }
            shuttingDown.awaitEnd();
            healthy.awaitEnd();
        }
    }

    @Test
    void refusesASecondScramExchange() throws Exception {
        byte[] offer = bytes(intBytes(10), "SCRAM-SHA-256\0\0".getBytes(StandardCharsets.UTF_8));
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('R', offer);
            conversation.read();
            // Each exchange makes the client hash the password again: a server could ask forever.
            conversation.send('R', offer);
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.PROTOCOL_VIOLATION))
                    .hasMessageContaining("A second SASL exchange");
            server.awaitEnd();
        }
    }

    @Test
    void reportsATruncatedMessageAsAProtocolViolation() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.send('R', intBytes(0));
            conversation.send('K', new byte[] {0, 1});
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.PROTOCOL_VIOLATION))
                    .hasMessageContaining("'K' message shorter");
            server.awaitEnd();
        }
    }

    @Test
    void refusesALargeMessageBeforeTheServerIsReady() throws Exception {
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            // Only the header: a client that believed it would make room for 512 MiB.
            conversation.output.write('S');
            conversation.output.writeInt(512 << 20);
            conversation.output.flush();
            conversation.readOrEnd();
        })) {
            assertThatThrownBy(() -> ReplicationConnection.open(server.settings()))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(Failures.CONNECTION_FAILURE))
                    .hasMessageContaining("allowed now");
            server.awaitEnd();
        }
    }

    @Test
    void closingWaitsABoundedTimeForAServerThatNeverEndsTheCopy() throws Exception {
        List<Character> received = new CopyOnWriteArrayList<>();
        try (FakeServer server = FakeServer.start(conversation -> {
            conversation.readStartup();
            conversation.ready(5);
            conversation.read();
            conversation.send('W', new byte[] {0, 0, 0});
            // Reads CopyDone and Terminate, and never answers.
            for (Message message = conversation.readOrEnd(); message != null; message = conversation.readOrEnd()) {
                received.add(message.type());
            }
        })) {
            ReplicationConnection connection = ReplicationConnection.open(server.settings());
            connection.startLogicalReplication("orders_slot", 0, Map.of());
            long started = System.nanoTime();

            connection.close();

            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(8));
            server.awaitEnd();
        }
        assertThat(received).containsExactly('c', 'X');
    }

    @FunctionalInterface
    interface Script {
        void run(Conversation conversation) throws Exception;
    }

    record Message(char type, byte[] body) {
        long longAt(int offset) {
            long value = 0;
            for (int i = 0; i < 8; i++) {
                value = value << 8 | (body[offset + i] & 0xFF);
            }
            return value;
        }
    }

    static final class Conversation {

        final DataInputStream input;
        final DataOutputStream output;

        Conversation(Socket socket) throws IOException {
            input = new DataInputStream(socket.getInputStream());
            output = new DataOutputStream(socket.getOutputStream());
        }

        Map<String, String> readStartup() throws IOException {
            int length = input.readInt();
            byte[] body = new byte[length - 4];
            input.readFully(body);
            Map<String, String> parameters = new LinkedHashMap<>();
            String[] parts = new String(body, 4, body.length - 5, StandardCharsets.UTF_8).split("\0");
            for (int i = 0; i + 1 < parts.length; i += 2) {
                parameters.put(parts[i], parts[i + 1]);
            }
            return parameters;
        }

        Message read() throws IOException {
            char type = (char) input.readUnsignedByte();
            byte[] body = new byte[input.readInt() - 4];
            input.readFully(body);
            return new Message(type, body);
        }

        // The next message, or null once the client closed the connection.
        Message readOrEnd() {
            try {
                return read();
            } catch (IOException e) {
                return null;
            }
        }

        void send(char type, byte[] body) throws IOException {
            output.write(type);
            output.writeInt(body.length + 4);
            output.write(body);
            output.flush();
        }

        // Authentication succeeded, then the parameters, the key and ready.
        void ready(int pid) throws IOException {
            send('R', intBytes(0));
            send('S', "server_version\u000017.2 (Debian 17.2-1)\0".getBytes(StandardCharsets.UTF_8));
            send('K', bytes(intBytes(pid), intBytes(77)));
            send('Z', new byte[] {'I'});
        }

        byte[] intBytes(int value) {
            return ReplicationConnectionTest.intBytes(value);
        }
    }

    static final class FakeServer implements AutoCloseable {

        private final ServerSocket socket;
        private final CompletableFuture<Void> end = new CompletableFuture<>();

        private FakeServer(Script script) throws IOException {
            socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            Thread.ofPlatform().daemon().start(() -> {
                try (Socket client = socket.accept()) {
                    script.run(new Conversation(client));
                    end.complete(null);
                } catch (Throwable e) {
                    end.completeExceptionally(e);
                }
            });
        }

        static FakeServer start(Script script) throws IOException {
            return new FakeServer(script);
        }

        ConnectionSettings settings() {
            return settings(TlsMode.DISABLE);
        }

        ConnectionSettings settings(TlsMode tls) {
            return new ConnectionSettings(List.of(new ConnectionSettings.Endpoint("127.0.0.1", socket.getLocalPort())),
                    "orders", "walstream", "secret", "test", tls, Optional.empty(), Duration.ofSeconds(5));
        }

        ConnectionSettings settings(Set<AuthenticationMethod> allowed) {
            ConnectionSettings plain = settings();
            return new ConnectionSettings(plain.endpoints(), plain.database(), plain.user(), plain.password(),
                    plain.applicationName(), plain.tlsMode(), plain.rootCertificate(), plain.connectTimeout(), allowed);
        }

        // Rethrows what the script failed with, assertions included.
        void awaitEnd() throws Exception {
            end.get(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    private static byte[] xLogData(long walStart, byte[] data) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write('w');
        writeLong(out, walStart);
        writeLong(out, walStart + data.length);
        writeLong(out, 0);
        out.writeBytes(data);
        return out.toByteArray();
    }

    private static byte[] keepalive(long walEnd, boolean replyRequested) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write('k');
        writeLong(out, walEnd);
        writeLong(out, 0);
        out.write(replyRequested ? 1 : 0);
        return out.toByteArray();
    }

    private static byte[] dataRow(String... values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(values.length);
        for (String value : values) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.write(0);
            out.write(0);
            out.write(0);
            out.write(bytes.length);
            out.writeBytes(bytes);
        }
        return out.toByteArray();
    }

    private static void writeLong(ByteArrayOutputStream out, long value) {
        for (int shift = 56; shift >= 0; shift -= 8) {
            out.write((int) (value >>> shift));
        }
    }

    private static byte[] bytes(byte[] first, byte[] second) {
        byte[] joined = new byte[first.length + second.length];
        System.arraycopy(first, 0, joined, 0, first.length);
        System.arraycopy(second, 0, joined, first.length, second.length);
        return joined;
    }

    private static byte[] intBytes(int value) {
        return new byte[] {(byte) (value >>> 24), (byte) (value >>> 16), (byte) (value >>> 8), (byte) value};
    }

    private static String cString(byte[] body) {
        return new String(body, 0, body.length - 1, StandardCharsets.UTF_8);
    }
}
