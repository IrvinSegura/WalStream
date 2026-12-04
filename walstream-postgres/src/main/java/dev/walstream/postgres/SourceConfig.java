package dev.walstream.postgres;

import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Where and how WalStream reads changes.
 *
 * @param jdbcUrl a {@code jdbc:postgresql:} URL of the source database, without credentials
 * @param user a role with the {@code REPLICATION} attribute
 * @param password the role's password; never printed
 * @param slot the logical replication slot that remembers the position
 * @param publication the publication that lists the streamed tables
 * @param replicationClient which client streams from the slot
 */
public record SourceConfig(String jdbcUrl, String user, String password, String slot, String publication,
        ReplicationClient replicationClient) {

    /** The role the CLI and the configuration connect as unless told otherwise. */
    public static final String DEFAULT_USER = "walstream";
    /** The environment variable the password is read from unless told otherwise. */
    public static final String DEFAULT_PASSWORD_ENV = "WALSTREAM_DB_PASSWORD";
    /** The slot streamed unless told otherwise. */
    public static final String DEFAULT_SLOT = "walstream_slot";
    /** The publication read unless told otherwise. */
    public static final String DEFAULT_PUBLICATION = "walstream_pub";

    // Lowercase only for both: PostgreSQL requires it for slot names, and pgoutput lowercases the
    // publication names it receives, so a mixed-case publication would be created but never read.
    private static final Pattern SLOT_NAME = Pattern.compile("[a-z0-9_]{1,63}");
    private static final Pattern PUBLICATION_NAME = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    public SourceConfig {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Objects.requireNonNull(user, "user");
        Objects.requireNonNull(password, "password");
        Objects.requireNonNull(slot, "slot");
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(replicationClient, "replicationClient");
        PostgresUrl.requireUsable(jdbcUrl);
        if (!SLOT_NAME.matcher(slot).matches()) {
            throw new IllegalArgumentException(
                    "Invalid slot name '" + slot + "': use 1 to 63 lowercase letters, digits or '_'");
        }
        if (!PUBLICATION_NAME.matcher(publication).matches()) {
            throw new IllegalArgumentException("Invalid publication name '" + publication
                    + "': use a lowercase letter or '_' followed by up to 62 lowercase letters, digits or '_'");
        }
        if (replicationClient == ReplicationClient.NATIVE) {
            // Refuses, while the configuration loads, a URL the native client would read differently.
            NativeConnectionSettings.of(jdbcUrl, user, password);
        }
    }

    /** Streamed with pgjdbc's replication client. */
    public SourceConfig(String jdbcUrl, String user, String password, String slot, String publication) {
        this(jdbcUrl, user, password, slot, publication, ReplicationClient.PGJDBC);
    }

    /** The same source, streamed with {@code client}. */
    public SourceConfig withReplicationClient(ReplicationClient client) {
        return new SourceConfig(jdbcUrl, user, password, slot, publication, client);
    }

    /**
     * The source database's name, from the JDBC URL; without one there, the user name, which is
     * the database PostgreSQL connects to by default.
     */
    public String database() {
        return PostgresUrl.databaseOrUser(jdbcUrl, user);
    }

    /** The hosts the JDBC URL names, in order: pgjdbc tries the next one when one is down. */
    public List<String> hosts() {
        return PostgresUrl.hosts(jdbcUrl);
    }

    /** Whether the connection is encrypted and the server verified: see {@link PostgresUrl#verifiesServer}. */
    public boolean verifiesServer() {
        return PostgresUrl.verifiesServer(jdbcUrl);
    }

    /** Leaves the password out, so the config can be logged. */
    @Override
    public String toString() {
        return "SourceConfig[jdbcUrl=" + jdbcUrl + ", user=" + user + ", slot=" + slot
                + ", publication=" + publication + ", replicationClient=" + replicationClient + "]";
    }
}
