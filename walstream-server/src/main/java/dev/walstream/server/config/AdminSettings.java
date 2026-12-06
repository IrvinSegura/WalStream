package dev.walstream.server.config;

import java.util.List;
import java.util.Objects;

/**
 * The admin API and metrics endpoint.
 *
 * @param enabled whether to serve them at all
 * @param host the address to listen on; {@code 127.0.0.1} keeps them on this machine
 * @param port the port to listen on; 0 for any free one
 * @param tokenEnv the environment variable that holds the bearer token the endpoints that change
 *     something require; while it is not set, they answer 403
 * @param allowedHosts the {@code Host} names it answers besides loopback ones, as clients reach it;
 *     needed to answer anything but loopback names on a loopback address, and recommended on any
 *     other, where without them it answers any name
 */
public record AdminSettings(boolean enabled, String host, int port, String tokenEnv, List<String> allowedHosts) {

    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 8090;
    public static final String DEFAULT_TOKEN_ENV = "WALSTREAM_ADMIN_TOKEN";
    /** The shortest admin token accepted: {@code openssl rand -hex 16} gives one. */
    public static final int MIN_TOKEN_LENGTH = 32;
    /** The fewest distinct characters an admin token may have, so a repeated one is refused. */
    public static final int MIN_TOKEN_DISTINCT_CHARACTERS = 8;

    public AdminSettings {
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(tokenEnv, "tokenEnv");
        allowedHosts = List.copyOf(allowedHosts);
    }
}
