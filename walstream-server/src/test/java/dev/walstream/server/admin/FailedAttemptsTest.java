package dev.walstream.server.admin;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

class FailedAttemptsTest {

    private final MutableClock clock = new MutableClock(Instant.parse("2026-11-30T12:00:00Z"));
    private final FailedAttempts attempts = new FailedAttempts(clock);

    @Test
    void aFailureBeyondTheLimitSaysHowLongUntilTheWindowEnds() throws Exception {
        InetAddress client = InetAddress.getByName("192.0.2.1");
        failTimes(client, FailedAttempts.MAX_FAILURES);
        clock.advance(Duration.ofSeconds(20));

        assertThat(attempts.failed(client)).contains(FailedAttempts.WINDOW.minusSeconds(20));
        assertThat(attempts.failed(InetAddress.getByName("192.0.2.2"))).isEmpty();
        clock.advance(FailedAttempts.WINDOW);
        assertThat(attempts.failed(client)).isEmpty();
    }

    @Test
    void theRightTokenForgetsTheFailures() throws Exception {
        InetAddress client = InetAddress.getByName("192.0.2.1");
        failTimes(client, FailedAttempts.MAX_FAILURES);

        attempts.succeeded(client);

        assertThat(attempts.failed(client)).isEmpty();
    }

    @Test
    void concurrentFailuresAreAllCounted() throws Exception {
        InetAddress client = InetAddress.getByName("192.0.2.1");
        int requests = 50;
        List<Callable<Optional<Duration>>> failures = new ArrayList<>();
        for (int i = 0; i < requests; i++) {
            failures.add(() -> attempts.failed(client));
        }

        long overTheLimit;
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            overTheLimit = executor.invokeAll(failures).stream().map(FailedAttemptsTest::result)
                    .filter(Optional::isPresent).count();
        }

        assertThat(overTheLimit).isEqualTo(requests - FailedAttempts.MAX_FAILURES);
    }

    @Test
    void anIpv6ClientIsCountedByItsNetwork() throws Exception {
        for (int i = 0; i < FailedAttempts.MAX_FAILURES; i++) {
            attempts.failed(InetAddress.getByName("2001:db8:0:1::" + (i + 1)));
        }

        assertThat(attempts.failed(InetAddress.getByName("2001:db8:0:1::ff"))).isPresent();
        assertThat(attempts.failed(InetAddress.getByName("2001:db8:0:2::1"))).isEmpty();
    }

    @Test
    void pastTheTrackedClientsTheLeastRecentlyFailedIsForgotten() throws Exception {
        InetAddress first = InetAddress.getByName("10.1.0.1");
        failTimes(first, FailedAttempts.MAX_FAILURES);
        for (int i = 0; i < FailedAttempts.MAX_TRACKED; i++) {
            attempts.failed(InetAddress.getByAddress(new byte[] {10, 0, (byte) (i >> 8), (byte) i}));
        }

        assertThat(attempts.failed(first)).as("forgotten, so counted afresh").isEmpty();
        assertThat(attempts.failed(InetAddress.getByName("10.2.0.1"))).isEmpty();
    }

    private void failTimes(InetAddress client, int times) {
        for (int i = 0; i < times; i++) {
            assertThat(attempts.failed(client)).isEmpty();
        }
    }

    private static Optional<Duration> result(Future<Optional<Duration>> future) {
        try {
            return future.get();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static final class MutableClock extends Clock {

        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
