package dev.walstream.server.config;

import java.time.Duration;
import java.util.Objects;

/**
 * Whether this instance shares its slot with others, one leading and the rest waiting (ADR-0015).
 *
 * @param enabled whether to wait for the leader lock before streaming, and to stop when it is lost
 * @param checkInterval how often a standby tries to take the lock and the leader checks it, each
 *     try or check timing out after as long
 */
public record HighAvailabilitySettings(boolean enabled, Duration checkInterval) {

    public static final Duration DEFAULT_CHECK_INTERVAL = Duration.ofSeconds(5);
    public static final Duration MIN_CHECK_INTERVAL = Duration.ofSeconds(1);
    public static final Duration MAX_CHECK_INTERVAL = Duration.ofMinutes(1);
    /** Off: the instance streams right away, alone. */
    public static final HighAvailabilitySettings OFF = new HighAvailabilitySettings(false, DEFAULT_CHECK_INTERVAL);

    public HighAvailabilitySettings {
        Objects.requireNonNull(checkInterval, "checkInterval");
        if (checkInterval.compareTo(MIN_CHECK_INTERVAL) < 0 || checkInterval.compareTo(MAX_CHECK_INTERVAL) > 0) {
            throw new IllegalArgumentException("the check interval must be from " + MIN_CHECK_INTERVAL.toSeconds()
                    + "s to " + MAX_CHECK_INTERVAL.toSeconds() + "s, got " + checkInterval);
        }
    }
}
