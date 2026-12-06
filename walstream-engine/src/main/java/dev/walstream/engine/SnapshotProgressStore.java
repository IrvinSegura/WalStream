package dev.walstream.engine;

import java.io.IOException;
import java.util.Optional;

/**
 * Keeps {@link SnapshotProgress} across restarts. Saving replaces what was there, whole or not at
 * all: a crash in the middle leaves the previous progress.
 */
public interface SnapshotProgressStore {

    /** The progress saved last; empty if none, or since it was cleared. */
    Optional<SnapshotProgress> load() throws IOException;

    /** Replaces the progress with {@code progress}, durably. */
    void save(SnapshotProgress progress) throws IOException;

    /** Every snapshot finished: forgets the progress. */
    void clear() throws IOException;
}
