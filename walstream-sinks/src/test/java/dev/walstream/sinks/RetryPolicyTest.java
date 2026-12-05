package dev.walstream.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(10, Duration.ofMillis(200), Duration.ofSeconds(30));

    @Test
    void theDelayDoublesUpToTheMaximum() {
        // With the highest draw, the delay is the whole base.
        assertThat(policy.delayAfter(1, 0.999_999)).isCloseTo(Duration.ofMillis(200), Duration.ofMillis(1));
        assertThat(policy.delayAfter(2, 0.999_999)).isCloseTo(Duration.ofMillis(400), Duration.ofMillis(1));
        assertThat(policy.delayAfter(4, 0.999_999)).isCloseTo(Duration.ofMillis(1600), Duration.ofMillis(1));
        assertThat(policy.delayAfter(20, 0.999_999)).isCloseTo(Duration.ofSeconds(30), Duration.ofMillis(1));
        assertThat(policy.delayAfter(Integer.MAX_VALUE, 0.999_999)).isCloseTo(Duration.ofSeconds(30), Duration.ofMillis(1));
    }

    @Test
    void jitterKeepsTheDelayBetweenHalfAndAllOfIt() {
        assertThat(policy.delayAfter(2, 0)).isEqualTo(Duration.ofMillis(200));
        assertThat(policy.delayAfter(2, 0.5)).isEqualTo(Duration.ofMillis(300));
        for (int i = 0; i < 100; i++) {
            assertThat(policy.delayAfter(3)).isBetween(Duration.ofMillis(400), Duration.ofMillis(800));
        }
    }

    @Test
    void noneNeverWaits() {
        assertThat(RetryPolicy.NONE.maxAttempts()).isEqualTo(1);
        assertThat(RetryPolicy.NONE.delayAfter(1)).isZero();
    }

    @Test
    void rejectsInvalidSettings() {
        assertThatIllegalArgumentException().isThrownBy(() -> new RetryPolicy(0, Duration.ZERO, Duration.ZERO));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RetryPolicy(3, Duration.ofSeconds(2), Duration.ofSeconds(1)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RetryPolicy(3, Duration.ofSeconds(-1), Duration.ofSeconds(1)));
        assertThatIllegalArgumentException().isThrownBy(() -> policy.delayAfter(0));
    }
}
