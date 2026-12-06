package dev.walstream.testkit;

import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * A throwaway PostgreSQL with logical replication enabled, the same version as the compose file.
 *
 * <p>Keep the image and settings in line with {@code deploy/docker-compose.yml} and
 * {@code deploy/postgres/postgresql.conf}. {@code max_slot_wal_keep_size} is left at its default
 * (no limit) on purpose, so tests see the warning {@code init} prints for it. The slot and WAL
 * sender limits are higher than there because every test in a run creates its own slot in one
 * container.
 *
 * <p>Its default user is a superuser, which can create publications and slots. Its port is
 * published on the loopback interface only.
 */
public final class LogicalPostgresContainer extends PostgreSQLContainer {

    // Pinned by digest, the same as deploy/docker-compose.yml, where Dependabot updates it;
    // LogicalPostgresContainerTest fails when the two differ.
    public static final String IMAGE =
            "postgres:18-alpine@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71";

    public LogicalPostgresContainer() {
        // A digest hides the plain name Testcontainers checks the image against.
        super(DockerImageName.parse(IMAGE).asCompatibleSubstituteFor("postgres"));
        withCommand("postgres",
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=64",
                "-c", "max_wal_senders=64",
                "-c", "fsync=off");
        LoopbackPorts.bindToLoopback(this);
    }
}
