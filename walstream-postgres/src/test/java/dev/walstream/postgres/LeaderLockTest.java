package dev.walstream.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** What the leader lock decides without a database; HighAvailabilityIT covers the rest. */
class LeaderLockTest {

    private static final SourceConfig SOURCE =
            new SourceConfig("jdbc:postgresql://localhost:5432/shop", "walstream", "secret", "orders_slot", "pub");

    @Test
    void theKeyIsFixedForASlot() {
        // A literal, so a change to how it is derived, which would split instances of different
        // versions between two locks, fails here.
        assertThat(LeaderLock.key("orders_slot")).isEqualTo(-5_130_554_190_517_621_890L);
        assertThat(LeaderLock.key("orders_slot")).isNotEqualTo(LeaderLock.key("billing_slot"));
    }

    @Test
    void needsACheckIntervalOfAtLeastASecond() {
        assertThatIllegalArgumentException().isThrownBy(() -> new LeaderLock(SOURCE, Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> new LeaderLock(SOURCE, Duration.ofMillis(500)));
    }

    @Test
    void neverHeldBeforeItIsTaken() throws SQLException {
        try (LeaderLock lock = new LeaderLock(SOURCE, Duration.ofSeconds(1))) {
            assertThat(lock.isHeld()).isFalse();
        }
    }
}
