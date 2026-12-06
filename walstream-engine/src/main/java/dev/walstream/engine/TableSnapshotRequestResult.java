package dev.walstream.engine;

import java.util.Objects;

/**
 * What became of a request for an on-demand table snapshot.
 *
 * @param outcome whether it started, and if not, why
 * @param message for people: what happened, or what to do about it
 */
public record TableSnapshotRequestResult(Outcome outcome, String message) {

    /** Whether a requested table snapshot started. */
    public enum Outcome {
        /** It runs; its progress shows in {@link CaptureStatus#tableSnapshot()}. */
        STARTED,
        /** The engine is not streaming: starting, taking its initial snapshot, or stopped. */
        NOT_STREAMING,
        /** Another table snapshot is running. */
        BUSY,
        /** The table cannot be read this way (see the message). */
        REFUSED,
        /** The source database could not be asked. */
        UNAVAILABLE
    }

    public TableSnapshotRequestResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(message, "message");
    }
}
