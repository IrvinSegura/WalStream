package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class SilenceWatchTest {

    private final AtomicLong now = new AtomicLong(1_000);

    @Test
    void expiresOnceNothingWasHeardForTheLimit() {
        SilenceWatch watch = new SilenceWatch(100, now::get);

        now.addAndGet(99);
        assertThat(watch.expired()).isFalse();
        now.addAndGet(1);
        assertThat(watch.expired()).isTrue();
    }

    @Test
    void hearingSomethingStartsTheSilenceOver() {
        SilenceWatch watch = new SilenceWatch(100, now::get);

        now.addAndGet(90);
        watch.heard();
        now.addAndGet(90);

        assertThat(watch.expired()).isFalse();
    }

    @Test
    void neverExpiresWithoutALimit() {
        SilenceWatch watch = new SilenceWatch(0, now::get);

        now.addAndGet(Long.MAX_VALUE / 2);

        assertThat(watch.expired()).isFalse();
    }

    @Test
    void worksAcrossTheClockWrappingAround() {
        now.set(Long.MAX_VALUE - 10);
        SilenceWatch watch = new SilenceWatch(100, now::get);

        now.addAndGet(50); // wraps to a negative value
        assertThat(watch.expired()).isFalse();
        now.addAndGet(50);
        assertThat(watch.expired()).isTrue();
    }

    @Test
    void rejectsANegativeLimit() {
        assertThatIllegalArgumentException().isThrownBy(() -> new SilenceWatch(-1, now::get));
        SourceConfig config = new SourceConfig("jdbc:postgresql://localhost:5432/db", "walstream", "secret",
                "walstream_slot", "walstream_pub");
        assertThatIllegalArgumentException().isThrownBy(() -> new ReplicationSource(config, Duration.ofSeconds(-1)));
    }

    @Test
    void onlyAConnectionFailureMeansTheServerCannotBeReached() {
        assertThat(ReplicationSource.unreachable(new SQLException("timed out", "08001"))).isTrue();
        assertThat(ReplicationSource.unreachable(new SQLException("connection reset", "08006"))).isTrue();
        assertThat(ReplicationSource.unreachable(new SQLException("no state"))).isTrue();
        // The server answered: whatever it refused says nothing about the replication connection.
        assertThat(ReplicationSource.unreachable(new SQLException("too many clients", "53300"))).isFalse();
        assertThat(ReplicationSource.unreachable(new SQLException("password authentication failed", "28P01")))
                .isFalse();
    }
}
