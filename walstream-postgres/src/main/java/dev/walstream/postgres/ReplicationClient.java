package dev.walstream.postgres;

import java.util.Locale;

/**
 * Which client speaks the replication protocol for the stream. Slots, publications, snapshots
 * and every query go through pgjdbc either way.
 */
public enum ReplicationClient {

    /** pgjdbc's replication API. */
    PGJDBC,
    /**
     * WalStream's own, written on Netty ({@code walstream-pgwire}). It reads the same JDBC URL,
     * but supports only password authentication (SCRAM-SHA-256, MD5) and server certificates:
     * see {@link NativeConnectionSettings}.
     */
    NATIVE;

    /** The name configuration files and command lines use: {@code pgjdbc} or {@code native}. */
    public String configName() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * The client a configuration names, by {@link #configName()}.
     *
     * @throws IllegalArgumentException naming the choices, if {@code name} is none of them
     */
    public static ReplicationClient fromConfigName(String name) {
        for (ReplicationClient client : values()) {
            if (client.configName().equals(name)) {
                return client;
            }
        }
        throw new IllegalArgumentException("must be pgjdbc or native");
    }
}
