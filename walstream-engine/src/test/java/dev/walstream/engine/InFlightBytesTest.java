package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class InFlightBytesTest {

    private static final Duration SHORT = Duration.ofMillis(20);
    private static final Duration LONG = Duration.ofSeconds(10);

    @Test
    void takesWhatFitsAndWaitsForTheRest() throws Exception {
        InFlightBytes inFlight = new InFlightBytes(100);

        assertThat(inFlight.acquire(60, SHORT)).isTrue();
        assertThat(inFlight.acquire(30, SHORT)).isTrue();
        assertThat(inFlight.acquire(20, SHORT)).isFalse();
        assertThat(inFlight.used()).isEqualTo(90);

        inFlight.release(60);
        assertThat(inFlight.acquire(20, SHORT)).isTrue();
        assertThat(inFlight.used()).isEqualTo(50);
    }

    @Test
    void oneLargerThanTheBudgetGoesThroughWhenNothingIsInFlight() throws Exception {
        InFlightBytes inFlight = new InFlightBytes(100);

        assertThat(inFlight.acquire(500, SHORT)).isTrue();
        assertThat(inFlight.acquire(1, SHORT)).isFalse();
        inFlight.release(500);
        assertThat(inFlight.acquire(1, SHORT)).isTrue();
    }

    @Test
    void aReleaseWakesAWaitingAcquire() throws Exception {
        InFlightBytes inFlight = new InFlightBytes(100);
        assertThat(inFlight.acquire(100, SHORT)).isTrue();

        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> {
            try {
                return inFlight.acquire(50, LONG);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        });
        TimeUnit.MILLISECONDS.sleep(50);
        assertThat(waiting).isNotDone();
        inFlight.release(100);

        assertThat(waiting.get(LONG.toSeconds(), TimeUnit.SECONDS)).isTrue();
        assertThat(inFlight.used()).isEqualTo(50);
    }

    @Test
    void noBudgetNeverWaits() throws Exception {
        InFlightBytes inFlight = new InFlightBytes(0);

        assertThat(inFlight.acquire(Long.MAX_VALUE / 2, SHORT)).isTrue();
        assertThat(inFlight.acquire(Long.MAX_VALUE / 4, SHORT)).isTrue();
        assertThatIllegalArgumentException().isThrownBy(() -> new InFlightBytes(-1));
    }
}
