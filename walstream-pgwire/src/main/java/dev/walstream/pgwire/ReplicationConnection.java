package dev.walstream.pgwire;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLException;

/**
 * A replication connection to PostgreSQL ({@code replication=database}), speaking the wire
 * protocol itself on Netty: TLS, the startup message, SCRAM-SHA-256 or MD5 authentication,
 * {@code IDENTIFY_SYSTEM}, then {@code START_REPLICATION} and the copy in both directions it
 * opens, with its {@code XLogData}, primary keepalive and standby status update messages.
 *
 * <p>One thread uses it, apart from {@link #abort()}, which any thread may call. Netty's single
 * event loop thread only frames what arrives; see {@link Inbox}.
 */
public final class ReplicationConnection implements AutoCloseable {

    // The largest message the server sends: PostgreSQL allocates at most 1 GiB for one.
    static final int MAX_MESSAGE_BYTES = (1 << 30) + (1 << 16);
    // How long a stop waits for the server to end the copy before closing the socket anyway.
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    // How long a command (IDENTIFY_SYSTEM, START_REPLICATION) may take to answer.
    private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(30);
    // How often reading sends a status update by itself, as pgjdbc does: the server learns the
    // client is alive even while one transaction takes long to process and nothing is confirmed.
    private static final long STATUS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);
    // A primary keepalive: 'k', the end of the server's WAL, its clock, whether to answer now.
    private static final int KEEPALIVE_BYTES = 1 + 8 + 8 + 1;
    // How many keepalives and notices one read handles before returning, so a server that sends
    // nothing else, fast, cannot keep the caller from checking whether to stop.
    private static final int MAX_OTHER_MESSAGES_PER_READ = 1024;
    // The protocol's clock starts on 2000-01-01, 946,684,800 seconds after the Unix epoch.
    private static final long MICROS_FROM_1970_TO_2000 = 946_684_800_000_000L;

    private enum State { READY, STREAMING, CLOSED }

    private final EventLoopGroup group;
    private final Channel channel;
    private final Inbox inbox;
    private final Map<String, String> parameters;
    private final int backendPid;
    private volatile State state = State.READY;
    private long received;
    private long confirmed;
    private long lastStatusNanos = System.nanoTime();

    private ReplicationConnection(EventLoopGroup group, Channel channel, Inbox inbox, Map<String, String> parameters,
            int backendPid) {
        this.group = group;
        this.channel = channel;
        this.inbox = inbox;
        this.parameters = Collections.unmodifiableMap(parameters);
        this.backendPid = backendPid;
    }

    /**
     * Connects and authenticates, trying each server in turn until one accepts the connection,
     * as pgjdbc does: a server that cannot be reached, or that refuses (one shutting down in a
     * failover, a wrong password), is skipped.
     *
     * @throws SQLException the last server's failure, with the others' suppressed: SQLSTATE
     *     {@code 08001} if it could not be reached, or the server's own if it refused
     */
    public static ReplicationConnection open(ConnectionSettings settings) throws SQLException, InterruptedException {
        Objects.requireNonNull(settings, "settings");
        SslContext tls = settings.tlsMode().attempted() ? tlsContext(settings) : null;
        List<SQLException> failures = new ArrayList<>();
        for (ConnectionSettings.Endpoint endpoint : settings.endpoints()) {
            try {
                return open(settings, endpoint, tls);
            } catch (SQLException e) {
                failures.add(e);
            }
        }
        SQLException last = failures.removeLast();
        failures.forEach(last::addSuppressed);
        throw last;
    }

    private static ReplicationConnection open(ConnectionSettings settings, ConnectionSettings.Endpoint endpoint,
            SslContext tls) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + settings.connectTimeout().toNanos();
        EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, new DefaultThreadFactory("walstream-pgwire", true),
                NioIoHandler.newFactory());
        Channel channel = null;
        try {
            Inbox inbox = new Inbox();
            FrameDecoder frames = new FrameDecoder();
            TlsNegotiator negotiator = tls == null ? null : new TlsNegotiator(tls, endpoint, settings.tlsMode());
            ChannelFuture connected = new Bootstrap()
                    .group(group)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) Math.min(Integer.MAX_VALUE,
                            settings.connectTimeout().toMillis()))
                    // Lets the operating system notice a dead peer that would otherwise look like an idle stream.
                    .option(ChannelOption.SO_KEEPALIVE, true)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel socket) {
                            if (negotiator != null) {
                                socket.pipeline().addLast(negotiator);
                            }
                            socket.pipeline().addLast(frames, inbox);
                        }
                    })
                    .connect(endpoint.host(), endpoint.port());
            channel = connected.channel();
            if (!connected.await(remainingNanos(deadline), TimeUnit.NANOSECONDS) || !connected.isSuccess()) {
                throw Failures.unableToConnect("Cannot connect to " + endpoint + ": "
                        + (connected.cause() == null ? "timed out" : connected.cause().getMessage()), connected.cause());
            }
            if (negotiator != null) {
                channel.writeAndFlush(FrontendMessages.sslRequest());
                negotiate(negotiator, endpoint, deadline);
            }
            Map<String, String> startup = new LinkedHashMap<>();
            startup.put("user", settings.user());
            startup.put("database", settings.database());
            startup.put("replication", "database");
            startup.put("application_name", settings.applicationName());
            startup.put("client_encoding", "UTF8");
            channel.writeAndFlush(FrontendMessages.startup(startup));
            boolean verifiedTls = negotiator != null && negotiator.encrypted().getNow(false)
                    && settings.tlsMode().verifiesCertificate();
            Startup outcome = authenticate(new Authenticator(channel, settings, verifiedTls), inbox, deadline);
            frames.allowLargeMessages();
            return new ReplicationConnection(group, channel, inbox, outcome.parameters(), outcome.backendPid());
        } catch (SQLException | InterruptedException | RuntimeException e) {
            if (channel != null) {
                channel.close();
            }
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            throw e;
        }
    }

    private static void negotiate(TlsNegotiator negotiator, ConnectionSettings.Endpoint endpoint, long deadline)
            throws SQLException, InterruptedException {
        try {
            negotiator.encrypted().get(remainingNanos(deadline), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw Failures.unableToConnect("TLS with " + endpoint + " failed: " + cause.getMessage(), cause);
        } catch (TimeoutException e) {
            throw Failures.unableToConnect("TLS with " + endpoint + " did not finish in time", e);
        }
    }

    private record Startup(Map<String, String> parameters, int backendPid) {}

    // Answers the server's authentication requests, then reads its parameters and key until it is ready.
    private static Startup authenticate(Authenticator authenticator, Inbox inbox, long deadline)
            throws SQLException, InterruptedException {
        Map<String, String> parameters = new LinkedHashMap<>();
        int backendPid = 0;
        while (true) {
            BackendMessage message = backend(inbox.take(deadline, "authenticating"));
            ByteBuffer body = message.buffer();
            try {
                switch (message.type()) {
                    case 'R' -> authenticator.answer(body);
                    case 'S' -> parameters.put(BackendMessage.cString(body), BackendMessage.cString(body));
                    case 'K' -> backendPid = body.getInt();
                    case 'Z' -> {
                        if (!authenticator.authenticated()) {
                            throw Failures.protocol("ready before authentication");
                        }
                        return new Startup(parameters, backendPid);
                    }
                    case 'E' -> throw Failures.serverError(message.body());
                    // Notices, and NegotiateProtocolVersion, which only concerns options this client never asks for.
                    case 'N', 'v' -> { }
                    default -> throw Failures.protocol("'" + message.type() + "' during the startup");
                }
            } catch (BufferUnderflowException | IndexOutOfBoundsException e) {
                throw truncated(message);
            }
        }
    }

    /** The server's process id, as {@code pg_stat_replication} and {@code pg_replication_slots} show it. */
    public int backendPid() {
        return backendPid;
    }

    /** The parameters the server reported at startup, such as {@code server_version}. */
    public Map<String, String> parameters() {
        return parameters;
    }

    /** The server's major version, such as 17, from its {@code server_version} parameter. */
    public int serverMajorVersion() throws SQLException {
        String version = parameters.getOrDefault("server_version", "");
        int end = 0;
        while (end < version.length() && Character.isDigit(version.charAt(end))) {
            end++;
        }
        if (end == 0) {
            throw Failures.protocol("a server_version of '" + version + "'");
        }
        return Integer.parseInt(version.substring(0, end));
    }

    /** Runs {@code IDENTIFY_SYSTEM}. */
    public SystemIdentity identifySystem() throws SQLException, InterruptedException {
        List<String[]> rows = query("IDENTIFY_SYSTEM");
        if (rows.size() != 1 || rows.getFirst().length < 4) {
            throw Failures.protocol("an IDENTIFY_SYSTEM answer of " + rows.size() + " rows");
        }
        String[] row = rows.getFirst();
        try {
            return new SystemIdentity(row[0], Integer.parseInt(row[1]), Lsns.parse(row[2]), Optional.ofNullable(row[3]));
        } catch (IllegalArgumentException e) {
            throw Failures.protocol("an IDENTIFY_SYSTEM answer of " + Arrays.toString(row));
        }
    }

    /**
     * Starts streaming from a logical slot. Once it returns, {@link #readPending()} reads the
     * stream.
     *
     * @param slot the slot's name
     * @param startLsn where to start; {@code 0} resumes from the slot's confirmed position
     * @param options the output plugin's options, in order, such as {@code proto_version}
     * @throws SQLException with the server's SQLSTATE if it refused, such as {@code 42704} for a
     *     slot that does not exist or {@code 55006} for one in use
     */
    public void startLogicalReplication(String slot, long startLsn, Map<String, String> options)
            throws SQLException, InterruptedException {
        requireState(State.READY);
        StringBuilder command = new StringBuilder("START_REPLICATION SLOT ").append(identifier(slot))
                .append(" LOGICAL ").append(Lsns.format(startLsn));
        if (!options.isEmpty()) {
            command.append(" (");
            String separator = "";
            for (Map.Entry<String, String> option : options.entrySet()) {
                command.append(separator).append(identifier(option.getKey())).append(' ')
                        .append(literal(option.getValue()));
                separator = ", ";
            }
            command.append(')');
        }
        send(FrontendMessages.query(command.toString()));
        long deadline = System.nanoTime() + COMMAND_TIMEOUT.toNanos();
        SQLException refused = null;
        while (true) {
            BackendMessage message = backend(inbox.take(deadline, "starting replication"));
            switch (message.type()) {
                case 'W' -> {
                    if (refused != null) {
                        throw refused;
                    }
                    state = State.STREAMING;
                    return;
                }
                case 'E' -> refused = Failures.serverError(message.body());
                case 'Z' -> {
                    if (refused == null) {
                        throw Failures.protocol("ready without starting the copy");
                    }
                    throw refused;
                }
                case 'N' -> { }
                default -> throw Failures.protocol("'" + message.type() + "' while starting replication");
            }
        }
    }

    /**
     * The next {@code XLogData} that has arrived, or null when none has, or when only keepalives
     * and notices came for a while: never waits. Answers a keepalive that asks for it with a
     * status update.
     *
     * @throws SQLException with SQLSTATE {@code 08006} if the connection ended, or the server's own
     *     if it reported an error
     */
    public XLogData readPending() throws SQLException {
        requireState(State.STREAMING);
        if (System.nanoTime() - lastStatusNanos >= STATUS_INTERVAL_NANOS) {
            sendStatusIfWritable();
        }
        for (int others = 0; others < MAX_OTHER_MESSAGES_PER_READ; others++) {
            Object next = inbox.poll();
            if (next == null) {
                return null;
            }
            if (next instanceof XLogData data) {
                if (Long.compareUnsigned(data.walStart(), received) > 0) {
                    received = data.walStart();
                }
                return data;
            }
            BackendMessage message = (BackendMessage) next;
            switch (message.type()) {
                case 'd' -> {
                    ByteBuffer body = message.buffer();
                    if (body.remaining() < KEEPALIVE_BYTES || body.get() != 'k') {
                        throw Failures.protocol("a copy message that is neither XLogData nor a keepalive");
                    }
                    body.getLong();
                    body.getLong();
                    boolean replyRequested = body.get() != 0;
                    if (replyRequested) {
                        sendStatusIfWritable();
                    }
                }
                case 'E' -> throw Failures.serverError(message.body());
                case 'c' -> throw Failures.connectionFailure("The server ended the replication stream", null);
                case 'N' -> { }
                default -> throw Failures.protocol("'" + message.type() + "' while streaming");
            }
        }
        return null;
    }

    /**
     * Waits until {@link #readPending()} may have something to return, at most {@code nanos}:
     * returns as soon as a message arrives, so an idle reader need not sleep in slices.
     */
    public void awaitMessage(long nanos) throws InterruptedException {
        requireState(State.STREAMING);
        inbox.awaitMessage(nanos);
    }

    /**
     * Records that everything up to {@code lsn} was processed, for the next status update. Only
     * moves forward.
     */
    public void confirm(long lsn) {
        if (Long.compareUnsigned(lsn, confirmed) > 0) {
            confirmed = lsn;
        }
    }

    /**
     * Sends a standby status update: the position received as written, and the confirmed one as
     * flushed and applied, which is what lets the slot advance.
     *
     * @throws SQLException with SQLSTATE {@code 08006} if the connection is closed
     */
    public void sendStatus() throws SQLException {
        requireState(State.STREAMING);
        long written = Long.compareUnsigned(received, confirmed) > 0 ? received : confirmed;
        long clientTime = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()) - MICROS_FROM_1970_TO_2000;
        send(FrontendMessages.standbyStatus(written, confirmed, confirmed, clientTime));
        lastStatusNanos = System.nanoTime();
    }

    // The updates reading sends by itself, skipped while the server is not reading what was sent:
    // a server asking for replies it never reads would otherwise fill the client's memory.
    private void sendStatusIfWritable() throws SQLException {
        if (channel.isWritable()) {
            sendStatus();
        }
    }

    /**
     * Ends the copy, waiting up to 5 seconds for the server to end its side, then ends the session
     * and closes the socket. Never fails: a connection that broke is just closed.
     */
    @Override
    public void close() {
        if (state == State.CLOSED) {
            return;
        }
        try {
            if (channel.isActive()) {
                if (state == State.STREAMING) {
                    channel.writeAndFlush(FrontendMessages.copyDone());
                    awaitEndOfCopy();
                }
                channel.writeAndFlush(FrontendMessages.terminate()).await(1, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            shutDown();
        }
    }

    /** Closes the socket at once, without telling the server. Safe from any thread. */
    public void abort() {
        shutDown();
    }

    // Reads, and drops, what the server still sends until it is ready again: its last XLogData,
    // its own CopyDone, the command's completion.
    private void awaitEndOfCopy() throws InterruptedException {
        long deadline = System.nanoTime() + CLOSE_TIMEOUT.toNanos();
        try {
            while (!(inbox.take(deadline, "ending the copy") instanceof BackendMessage message
                    && message.type() == 'Z')) {
                // Dropped: the caller stopped reading.
            }
        } catch (SQLException e) {
            // Timed out or closed: the socket is closed next anyway.
        }
    }

    private void shutDown() {
        state = State.CLOSED;
        channel.close();
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
    }

    // A simple query's rows, as text (null for NULL).
    private List<String[]> query(String sql) throws SQLException, InterruptedException {
        requireState(State.READY);
        send(FrontendMessages.query(sql));
        long deadline = System.nanoTime() + COMMAND_TIMEOUT.toNanos();
        List<String[]> rows = new ArrayList<>();
        SQLException failed = null;
        while (true) {
            BackendMessage message = backend(inbox.take(deadline, "running " + sql));
            switch (message.type()) {
                case 'D' -> {
                    try {
                        rows.add(dataRow(message.buffer()));
                    } catch (BufferUnderflowException | IndexOutOfBoundsException e) {
                        throw truncated(message);
                    }
                }
                case 'E' -> failed = Failures.serverError(message.body());
                case 'Z' -> {
                    if (failed != null) {
                        throw failed;
                    }
                    return rows;
                }
                case 'T', 'C', 'I', 'N' -> { }
                default -> throw Failures.protocol("'" + message.type() + "' in the answer to " + sql);
            }
        }
    }

    private static String[] dataRow(ByteBuffer body) {
        String[] row = new String[body.getShort() & 0xFFFF];
        for (int i = 0; i < row.length; i++) {
            int length = body.getInt();
            if (length >= 0) {
                row[i] = new String(body.array(), body.position(), length, StandardCharsets.UTF_8);
                body.position(body.position() + length);
            }
        }
        return row;
    }

    private void send(ByteBuf message) throws SQLException {
        if (!channel.isActive()) {
            message.release();
            throw Failures.connectionFailure("The connection to the server is closed", null);
        }
        channel.writeAndFlush(message);
    }

    private void requireState(State expected) {
        if (state != expected) {
            throw new IllegalStateException("The connection is " + state + ", not " + expected);
        }
    }

    private static BackendMessage backend(Object message) throws SQLException {
        if (message instanceof BackendMessage backend) {
            return backend;
        }
        throw Failures.protocol("XLogData outside a copy");
    }

    private static SQLException truncated(BackendMessage message) {
        return Failures.protocol("a '" + message.type() + "' message shorter than its contents say");
    }

    private static long remainingNanos(long deadline) {
        return Math.max(0, deadline - System.nanoTime());
    }

    // A quoted identifier of the replication grammar.
    static String identifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    // A quoted string of the replication grammar, where a backslash is just a backslash.
    static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static SslContext tlsContext(ConnectionSettings settings) throws SQLException {
        TlsMode mode = settings.tlsMode();
        try {
            SslContextBuilder builder = SslContextBuilder.forClient()
                    .sslProvider(SslProvider.JDK)
                    .protocols("TLSv1.3", "TLSv1.2")
                    // Netty checks the name by default; only verify-full asks for it.
                    .endpointIdentificationAlgorithm(mode.verifiesHostName() ? "HTTPS" : null);
            if (mode.verifiesCertificate()) {
                builder.trustManager(settings.rootCertificate().orElseThrow().toFile());
            } else {
                builder.trustManager(InsecureTrustManagerFactory.INSTANCE);
            }
            return builder.build();
        } catch (SSLException | IllegalArgumentException e) {
            throw Failures.unableToConnect("Cannot read the root certificate "
                    + settings.rootCertificate().map(Object::toString).orElse("") + ": " + e.getMessage(), e);
        }
    }
}
