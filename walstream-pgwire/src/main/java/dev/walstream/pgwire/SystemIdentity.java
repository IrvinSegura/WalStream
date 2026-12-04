package dev.walstream.pgwire;

import java.util.Objects;
import java.util.Optional;

/**
 * What {@code IDENTIFY_SYSTEM} answers.
 *
 * @param systemId the cluster's unique identifier
 * @param timeline the current timeline
 * @param flushLsn the position up to which the server has flushed its WAL
 * @param database the database connected to; empty on a physical replication connection
 */
public record SystemIdentity(String systemId, int timeline, long flushLsn, Optional<String> database) {

    public SystemIdentity {
        Objects.requireNonNull(systemId, "systemId");
        Objects.requireNonNull(database, "database");
    }
}
