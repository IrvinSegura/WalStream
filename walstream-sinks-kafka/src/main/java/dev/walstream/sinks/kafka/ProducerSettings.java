package dev.walstream.sinks.kafka;

import java.time.Duration;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.ProducerConfig;

/** The Kafka producer's settings for a sink: idempotent, acks from every in-sync replica, bounded waits. */
final class ProducerSettings {

    private static final Pattern HOST_AND_PORT = Pattern.compile("[^\\s,:/]+:\\d{1,5}");
    private static final Pattern IPV6_AND_PORT = Pattern.compile("\\[[0-9a-fA-F:.]+]:\\d{1,5}");
    // The most an idempotent producer may keep in flight and still keep records in order.
    private static final int MAX_IN_FLIGHT_REQUESTS = 5;

    private ProducerSettings() {}

    /**
     * The producer properties of sink {@code name}.
     *
     * @throws IllegalArgumentException naming the first invalid setting
     */
    static Properties of(String name, KafkaSink.Connection connection, String compression, Duration timeout) {
        if (timeout.isNegative() || timeout.isZero() || timeout.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("The Kafka timeout must be positive, got " + timeout);
        }
        if (connection.bootstrapServers().isEmpty()) {
            throw new IllegalArgumentException("Name at least one broker, as host:port");
        }
        for (String server : connection.bootstrapServers()) {
            if (!HOST_AND_PORT.matcher(server).matches() && !IPV6_AND_PORT.matcher(server).matches()) {
                throw new IllegalArgumentException("A broker is host:port, got '" + server + "'");
            }
        }
        int millis = Math.toIntExact(timeout.toMillis());
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", connection.bootstrapServers()));
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "walstream-" + name);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, MAX_IN_FLIGHT_REQUESTS);
        properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compression);
        // A batch is sent as a whole and then awaited, so lingering would only add latency.
        properties.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        // Half the timeout per request leaves the producer time to send a slow request once more;
        // Kafka wants delivery.timeout.ms >= linger.ms + request.timeout.ms.
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.max(1, millis / 2));
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, millis);
        // How long send() may block for metadata (a missing topic) or for room in the buffer.
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, millis);
        applySecurity(connection, properties);
        return properties;
    }

    private static void applySecurity(KafkaSink.Connection connection, Properties properties) {
        boolean sasl = connection.saslMechanism().isPresent();
        properties.put("security.protocol", (sasl ? "SASL_" : "") + (connection.tls() ? "SSL" : "PLAINTEXT"));
        if (connection.tls()) {
            // Kafka checks the broker's name against its certificate by default; said here so no
            // default can turn it off.
            properties.put("ssl.endpoint.identification.algorithm", "https");
            connection.caFile().ifPresent(file -> {
                properties.put("ssl.truststore.type", "PEM");
                properties.put("ssl.truststore.location", file.toAbsolutePath().toString());
            });
        } else if (connection.caFile().isPresent()) {
            throw new IllegalArgumentException("A CA file is only used with TLS");
        }
        if (!sasl) {
            if (connection.user().isPresent() || connection.password() != null) {
                throw new IllegalArgumentException("A user or password needs a SASL mechanism");
            }
            return;
        }
        String mechanism = connection.saslMechanism().get();
        if (!KafkaSink.SASL_MECHANISMS.contains(mechanism)) {
            throw new IllegalArgumentException("The SASL mechanism must be one of "
                    + KafkaSink.SASL_MECHANISMS.stream().sorted().toList() + ", got " + mechanism);
        }
        if (connection.user().isEmpty() || connection.password() == null) {
            throw new IllegalArgumentException("SASL " + mechanism + " needs a user and a password");
        }
        properties.put("sasl.mechanism", mechanism);
        properties.put("sasl.jaas.config", jaasConfig(mechanism, connection.user().get(), connection.password()));
    }

    // The JAAS line Kafka's login modules read the credentials from.
    static String jaasConfig(String mechanism, String user, char[] password) {
        String module = mechanism.equals("PLAIN")
                ? "org.apache.kafka.common.security.plain.PlainLoginModule"
                : "org.apache.kafka.common.security.scram.ScramLoginModule";
        return module + " required username=" + jaasQuoted(user) + " password=" + jaasQuoted(new String(password))
                + ";";
    }

    // A quoted JAAS value: a backslash escapes '"' and '\'. A line break would end the value.
    private static String jaasQuoted(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (Character.isISOControl(value.charAt(i))) {
                throw new IllegalArgumentException("A SASL user or password must not contain control characters");
            }
        }
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
