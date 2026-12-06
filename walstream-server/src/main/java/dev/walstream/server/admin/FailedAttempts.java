package dev.walstream.server.admin;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Counts the requests that came with a wrong admin token, per client, and tells when a client sent
 * more than {@value #MAX_FAILURES} within a {@link #WINDOW}, so its further wrong tokens are answered
 * 429 with how long to wait. The right token is never refused: other processes on the same host
 * share its address, and must not be able to lock the operator out. Guessing stays out of reach
 * because the token is long ({@code AdminSettings.MIN_TOKEN_LENGTH}); the count makes repeated
 * wrong tokens visible and tells a misconfigured client to stop.
 *
 * <p>An IPv6 client is counted by its /64 network, which one host can fill with addresses. Memory
 * is bounded: past {@value #MAX_TRACKED} clients, the one that failed least recently is forgotten.
 * Thread-safe.
 */
final class FailedAttempts {

    static final int MAX_FAILURES = 5;
    static final Duration WINDOW = Duration.ofMinutes(1);
    static final int MAX_TRACKED = 1_024;

    private static final int IPV6_NETWORK_BYTES = 8;

    private final Clock clock;
    // In order of the last failure, so the eldest is the one to forget.
    private final Map<InetAddress, Window> windows = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<InetAddress, Window> eldest) {
            return size() > MAX_TRACKED;
        }
    };

    FailedAttempts(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Counts a request from {@code client} with a wrong or missing token.
     *
     * @return how long until its window ends, if this failure is beyond {@value #MAX_FAILURES}
     *     within it; empty otherwise
     */
    synchronized Optional<Duration> failed(InetAddress client) {
        Instant now = clock.instant();
        InetAddress key = key(client);
        Window window = windows.get(key);
        if (window == null || window.expired(now)) {
            window = new Window(now);
        }
        window.failures++;
        windows.put(key, window);
        if (window.failures <= MAX_FAILURES) {
            return Optional.empty();
        }
        return Optional.of(Duration.between(now, window.start.plus(WINDOW)));
    }

    /** Forgets the failures of {@code client}, which just sent the right token. */
    synchronized void succeeded(InetAddress client) {
        windows.remove(key(client));
    }

    // The address itself, or for IPv6 its /64 network.
    private static InetAddress key(InetAddress client) {
        if (!(client instanceof Inet6Address)) {
            return client;
        }
        byte[] network = Arrays.copyOf(client.getAddress(), 16);
        Arrays.fill(network, IPV6_NETWORK_BYTES, network.length, (byte) 0);
        try {
            return InetAddress.getByAddress(network);
        } catch (UnknownHostException e) {
            throw new IllegalStateException("16 bytes are always an IPv6 address", e);
        }
    }

    private static final class Window {

        final Instant start;
        int failures;

        Window(Instant start) {
            this.start = start;
        }

        boolean expired(Instant now) {
            return !now.isBefore(start.plus(WINDOW));
        }
    }
}
