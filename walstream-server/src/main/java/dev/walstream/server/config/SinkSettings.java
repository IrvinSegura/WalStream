package dev.walstream.server.config;

import dev.walstream.core.schema.TableId;
import dev.walstream.sinks.RetryPolicy;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One sink of the configuration, checked but not opened: no file is created and nothing is
 * connected until {@link dev.walstream.server.WalStreamApplication} opens it. Secrets are named by
 * the environment variable that holds them, never held here.
 */
public sealed interface SinkSettings {

    /** The sink's name: unique, and used in positions, metrics, the admin API and a jdbc sink's offsets row. */
    String name();

    /** How the dispatcher delivers to it. */
    Delivery delivery();

    /**
     * How the dispatcher delivers to a sink; see {@link dev.walstream.sinks.SinkConfig}.
     *
     * @param partitions batches delivered at once, split by primary key
     * @param maxBatchSize the most events per call; 0 for no limit
     * @param retryPolicy how retryable failures are retried
     * @param deadLetterPath the JSON Lines file undeliverable events go to; without one, such a
     *     failure stops the stream
     * @param queueCapacity how many batches wait for each partition before the stream waits
     * @param maxGroupEvents the most events delivered in one group commit
     */
    record Delivery(int partitions, int maxBatchSize, RetryPolicy retryPolicy, Optional<Path> deadLetterPath,
            int queueCapacity, int maxGroupEvents) {

        public Delivery {
            Objects.requireNonNull(retryPolicy, "retryPolicy");
            Objects.requireNonNull(deadLetterPath, "deadLetterPath");
        }
    }

    /** One JSON line per event on standard output. */
    record Stdout(String name, Delivery delivery) implements SinkSettings {}

    /** One JSON line per event appended to {@code path}, forced to disk before confirming. */
    record JsonLinesFile(String name, Path path, Delivery delivery) implements SinkSettings {}

    /**
     * Batches POSTed to {@code url}, signed with HMAC-SHA256.
     *
     * @param secretEnv the environment variable that holds the signing secret
     * @param timeout how long one request may take in all
     */
    record Webhook(String name, URI url, String secretEnv, Duration timeout, Delivery delivery)
            implements SinkSettings {}

    /**
     * Events added to Redis streams.
     *
     * @param passwordEnv the environment variable that holds the password, if Redis needs one
     * @param stream the stream key template, such as {@code cdc.{schema}.{table}}
     * @param maxLength trim each stream to about this many entries; 0 never trims
     * @param timeout how long Redis may take to acknowledge a batch
     */
    record RedisStream(String name, URI url, Optional<String> passwordEnv, String stream, long maxLength,
            Duration timeout, Delivery delivery) implements SinkSettings {}

    /**
     * Events inserted into a PostgreSQL table, exactly once, with the sink's offset in the same
     * transaction.
     *
     * @param url the destination's JDBC URL, without a password
     * @param user the user, if not in the URL
     * @param passwordEnv the environment variable that holds the password, if one is needed
     * @param events the table the events go to
     * @param offsets the table the sink's offset goes to
     * @param timeout how long connecting, waiting for the offsets row's lock, and each statement may take
     */
    record Jdbc(String name, String url, Optional<String> user, Optional<String> passwordEnv, TableId events,
            TableId offsets, Duration timeout, Delivery delivery) implements SinkSettings {}

    /**
     * Events published to Kafka topics, keyed by row.
     *
     * @param bootstrapServers {@code host:port} of one or more brokers
     * @param tls whether to encrypt the connection and check the brokers' certificates and names
     * @param caFile the PEM file of the certificates to trust; empty for the JVM's own
     * @param saslMechanism how to authenticate, if at all
     * @param user the SASL user
     * @param passwordEnv the environment variable that holds the SASL password
     * @param topic the topic template, such as {@code cdc.{schema}.{table}}
     * @param compression how the producer compresses batches of records
     * @param timeout how long Kafka may take to acknowledge a batch
     */
    record Kafka(String name, List<String> bootstrapServers, boolean tls, Optional<Path> caFile,
            Optional<String> saslMechanism, Optional<String> user, Optional<String> passwordEnv, String topic,
            String compression, Duration timeout, Delivery delivery) implements SinkSettings {

        public Kafka {
            bootstrapServers = List.copyOf(bootstrapServers);
        }
    }
}
