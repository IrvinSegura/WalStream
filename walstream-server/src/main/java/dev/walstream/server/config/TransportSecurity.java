package dev.walstream.server.config;

import dev.walstream.postgres.PostgresUrl;
import dev.walstream.postgres.SourceConfig;
import java.net.InetAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Finds the connections of a configuration that would cross a network unencrypted, or without
 * checking who answers: to the source database, or a jdbc sink's, without
 * {@code sslmode=verify-full}, to a webhook over {@code http}, to Redis over {@code redis} rather
 * than {@code rediss} or with a {@code verifyPeer} that does not check the server's name, to Kafka
 * without {@code tls: true}. A loopback host is never reported, since nothing between leaves the
 * machine, except a Kafka bootstrap server: the brokers it names may be elsewhere.
 */
final class TransportSecurity {

    private TransportSecurity() {}

    /** One sentence per such connection; empty when there is none. */
    static List<String> problems(SourceConfig source, List<SinkSettings> sinks) {
        List<String> problems = new ArrayList<>();
        if (!source.verifiesServer() && !source.hosts().stream().allMatch(TransportSecurity::isLoopback)) {
            problems.add("source.jdbcUrl connects to " + String.join(",", source.hosts())
                    + " without sslmode=verify-full: the changes and the password cross the network unprotected");
        }
        for (SinkSettings sink : sinks) {
            switch (sink) {
                case SinkSettings.Webhook webhook when insecure(webhook.url(), "https") -> problems.add("sink "
                        + sink.name() + " posts to " + webhook.url().getHost() + " over http: use https");
                case SinkSettings.RedisStream redis when insecure(redis.url(), "rediss") -> problems.add("sink "
                        + sink.name() + " connects to " + redis.url().getHost() + " without TLS: use rediss://");
                case SinkSettings.RedisStream redis when skipsPeerCheck(redis.url()) -> problems.add("sink "
                        + sink.name() + " connects to " + redis.url().getHost()
                        + " without checking its certificate and name: drop verifyPeer, or set it to FULL");
                case SinkSettings.Jdbc jdbc -> {
                    List<String> hosts = PostgresUrl.hosts(jdbc.url());
                    if (!PostgresUrl.verifiesServer(jdbc.url())
                            && !hosts.stream().allMatch(TransportSecurity::isLoopback)) {
                        problems.add("sink " + sink.name() + " connects to " + String.join(",", hosts)
                                + " without sslmode=verify-full: the events and the password cross the network"
                                + " unprotected");
                    }
                }
                // Even through a loopback bootstrap server: the client then connects to the addresses
                // the brokers advertise, which may be anywhere.
                case SinkSettings.Kafka kafka when !kafka.tls() -> problems.add("sink " + sink.name()
                        + " connects to " + String.join(",", kafka.bootstrapServers()) + " and the brokers they name"
                        + " without TLS: the events" + (kafka.saslMechanism().isPresent() ? " and the password" : "")
                        + " may cross the network unprotected; set tls: true");
                default -> {
                    // Local files and stdout cross no network.
                }
            }
        }
        return problems;
    }

    private static boolean insecure(URI url, String secureScheme) {
        String scheme = url.getScheme() == null ? "" : url.getScheme().toLowerCase(Locale.ROOT);
        return !scheme.equals(secureScheme) && !isLoopback(url.getHost());
    }

    // Lettuce reads verifyPeer from the URL's query: NONE (or false) checks nothing, CA not the
    // name. Absent, FULL or true check both.
    private static boolean skipsPeerCheck(URI url) {
        if (isLoopback(url.getHost()) || url.getRawQuery() == null) {
            return false;
        }
        for (String parameter : url.getRawQuery().split("&")) {
            int equals = parameter.indexOf('=');
            String name = equals < 0 ? parameter : parameter.substring(0, equals);
            String value = equals < 0 ? "" : parameter.substring(equals + 1);
            if (name.equalsIgnoreCase("verifyPeer") && !value.equalsIgnoreCase("FULL")
                    && !value.equalsIgnoreCase("true")) {
                return true;
            }
        }
        return false;
    }

    // By name only: resolving would make loading the configuration depend on DNS.
    static boolean isLoopback(String host) {
        if (host == null || host.isEmpty()) {
            return false;
        }
        String name = host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
        if (name.equalsIgnoreCase("localhost") || name.equals("::1")) {
            return true;
        }
        if (!name.matches("[0-9.]+")) {
            return false;
        }
        try {
            return InetAddress.ofLiteral(name).isLoopbackAddress();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
