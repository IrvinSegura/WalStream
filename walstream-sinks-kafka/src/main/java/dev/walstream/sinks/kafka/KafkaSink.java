package dev.walstream.sinks.kafka;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.NameTemplate;
import dev.walstream.sinks.json.ChangeEventJson;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Publishes each change event as a Kafka record, one topic per table by default, at least once.
 *
 * <p>The value is the event in the {@link ChangeEventJson} format, the key its row's primary key
 * as JSON (its table's name when the key is incomplete or the whole row), and the headers {@code walstream.id},
 * {@code walstream.op} and {@code walstream.table}. ADR-0016 explains the topics, the delivery
 * and the failures.
 *
 * <p>Thread-safe, so it can be partitioned: the partitions share one producer.
 */
public final class KafkaSink implements Sink {

    /** The topic template used when none is given: one topic per table. */
    public static final String DEFAULT_TOPIC = "walstream.{schema}.{table}";
    /** The compression used when none is given. */
    public static final String DEFAULT_COMPRESSION = "none";
    /** The SASL mechanisms the sink can authenticate with, by name. */
    public static final Set<String> SASL_MECHANISMS = Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");
    /** The compression codecs Kafka can apply to a batch of records, by name. */
    public static final Set<String> COMPRESSION_TYPES = Set.of("none", "gzip", "snappy", "lz4", "zstd");

    static final String ID_HEADER = "walstream.id";
    static final String OPERATION_HEADER = "walstream.op";
    static final String TABLE_HEADER = "walstream.table";
    // Kafka's longest topic name.
    private static final int MAX_TOPIC_LENGTH = 249;
    private static final Pattern TOPIC_NAME = Pattern.compile("[a-zA-Z0-9._-]+");
    // The producer gives up on a record itself after the timeout; waiting a bit longer lets its
    // own failure, which says why, arrive first.
    private static final Duration ACKNOWLEDGEMENT_MARGIN = Duration.ofSeconds(5);

    private final String name;
    private final NameTemplate topics;
    private final Duration timeout;
    private final Producer<byte[], byte[]> producer;

    KafkaSink(String name, String topic, Duration timeout, Producer<byte[], byte[]> producer) {
        this.name = Objects.requireNonNull(name, "name");
        this.topics = topicTemplate(Objects.requireNonNull(topic, "topic"));
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    /**
     * How to reach Kafka.
     *
     * @param bootstrapServers {@code host:port} of one or more brokers
     * @param tls whether to encrypt the connection and check the brokers' certificates and names
     * @param caFile the PEM file of the certificates to trust; empty for the JVM's own
     * @param saslMechanism {@code PLAIN}, {@code SCRAM-SHA-256} or {@code SCRAM-SHA-512}; empty for
     *     no authentication
     * @param user the SASL user; needed with a mechanism
     * @param password the SASL password, read from the environment by the caller; needed with a
     *     mechanism. Never printed
     */
    public record Connection(List<String> bootstrapServers, boolean tls, Optional<Path> caFile,
            Optional<String> saslMechanism, Optional<String> user, char[] password) {

        public Connection {
            bootstrapServers = List.copyOf(bootstrapServers);
            Objects.requireNonNull(caFile, "caFile");
            Objects.requireNonNull(saslMechanism, "saslMechanism");
            Objects.requireNonNull(user, "user");
            password = password == null ? null : password.clone();
        }

        /** Leaves the password out. */
        @Override
        public String toString() {
            return "Connection[bootstrapServers=" + bootstrapServers + ", tls=" + tls + ", caFile=" + caFile
                    + ", saslMechanism=" + saslMechanism + ", user=" + user + "]";
        }
    }

    /**
     * Creates the producer. Nothing is sent until the first batch, so an unreachable cluster shows
     * as retryable failures of the first deliveries.
     *
     * @param name the sink's name; the producer's client id is {@code walstream-<name>}
     * @param connection the brokers, TLS and SASL
     * @param topic the topic template, with {@code {db}}, {@code {schema}} and {@code {table}}
     *     placeholders
     * @param compression one of {@link #COMPRESSION_TYPES}
     * @param timeout how long Kafka may take to acknowledge a batch
     * @throws IllegalArgumentException if a setting is invalid
     */
    public static KafkaSink open(String name, Connection connection, String topic, String compression,
            Duration timeout) {
        requireUsable(name, connection, topic, compression, timeout);
        return new KafkaSink(name, topic, timeout, new KafkaProducer<>(
                ProducerSettings.of(name, connection, compression, timeout), new ByteArraySerializer(),
                new ByteArraySerializer()));
    }

    /**
     * Checks every setting {@link #open} would, without creating a producer.
     *
     * @throws IllegalArgumentException naming the first invalid setting
     */
    public static void requireUsable(String name, Connection connection, String topic, String compression,
            Duration timeout) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(compression, "compression");
        Objects.requireNonNull(timeout, "timeout");
        requireUsableTopicTemplate(topic);
        if (!COMPRESSION_TYPES.contains(compression)) {
            throw new IllegalArgumentException("The compression must be one of " + COMPRESSION_TYPES.stream().sorted()
                    .toList() + ", got " + compression);
        }
        ProducerSettings.of(name, connection, compression, timeout);
    }

    /**
     * Checks that a topic template makes valid topic names for ordinary schema and table names.
     *
     * @throws IllegalArgumentException if it does not
     */
    public static void requireUsableTopicTemplate(String template) {
        String sample = topicTemplate(template).withEveryPlaceholderAs("x");
        if (template.isBlank() || !TOPIC_NAME.matcher(sample).matches() || sample.equals(".")
                || sample.equals("..")) {
            throw new IllegalArgumentException("The topic '" + template + "' must be made of ASCII letters, digits,"
                    + " '.', '_', '-' and the placeholders {db}, {schema} and {table}");
        }
        if (sample.length() > MAX_TOPIC_LENGTH) {
            throw new IllegalArgumentException("The topic '" + template + "' is longer than Kafka's "
                    + MAX_TOPIC_LENGTH + " characters before any name is filled in");
        }
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Sends every event of {@code batch} and waits until Kafka acknowledged them all.
     *
     * @throws SinkException retryable when Kafka may accept the batch later (a timeout, a broker
     *     or partition leader that is down, too few in-sync replicas); fatal when the producer
     *     cannot go on (authentication, authorization, an unsupported broker); otherwise not
     *     retryable (a record too large, an invalid topic, a topic name too long). Records sent
     *     before the failure may already be in Kafka; none sent after it
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; nothing is sent
     */
    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        // Every record is built before anything is sent, so an invalid event sends nothing.
        List<ProducerRecord<byte[], byte[]>> records = new ArrayList<>(batch.events().size());
        for (ChangeEvent event : batch.events()) {
            records.add(toRecord(event));
        }
        long deadline = System.nanoTime() + timeout.plus(ACKNOWLEDGEMENT_MARGIN).toNanos();
        List<Future<RecordMetadata>> acknowledgements = new ArrayList<>(records.size());
        try {
            for (ProducerRecord<byte[], byte[]> record : records) {
                if (System.nanoTime() - deadline > 0) {
                    throw new TimeoutException();
                }
                Future<RecordMetadata> acknowledgement = producer.send(record);
                // send() reports most of its failures (no metadata in time, no room in the buffer, a
                // record too large) as a future that already failed rather than by throwing. Stopping
                // at the first keeps a later change of a row from reaching Kafka before an earlier one.
                if (acknowledgement.isDone()) {
                    acknowledgement.get();
                }
                acknowledgements.add(acknowledgement);
            }
            for (Future<RecordMetadata> acknowledgement : acknowledgements) {
                acknowledgement.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } catch (ExecutionException e) {
            throw failure(e.getCause() == null ? e : e.getCause());
        } catch (TimeoutException e) {
            throw SinkException.retryable("Kafka did not acknowledge the batch of sink " + name + " within "
                    + timeout.plus(ACKNOWLEDGEMENT_MARGIN), e);
        } catch (InterruptedException | InterruptException e) {
            Thread.currentThread().interrupt();
            throw new SinkException("Sink " + name + " was interrupted", e);
        } catch (KafkaException | IllegalStateException e) {
            // send() itself threw: the producer is closed, or in a state it cannot leave.
            throw failure(e);
        }
    }

    // Sorts a failure of the producer by what retrying can do about it.
    SinkException failure(Throwable cause) {
        String message = "Kafka rejected the batch of sink " + name + ": " + cause.getClass().getSimpleName()
                + (cause.getMessage() == null ? "" : ": " + cause.getMessage());
        return switch (kind(cause)) {
            case RETRYABLE -> SinkException.retryable(message, cause);
            case FATAL -> SinkException.fatal(message, cause);
            case BATCH -> new SinkException(message, cause);
        };
    }

    /** What a producer failure means for the batch and the sink. */
    enum FailureKind {
        /** It may pass by itself: deliver the batch again. */
        RETRYABLE,
        /** The batch itself was refused: dead-letter it. */
        BATCH,
        /** The producer cannot deliver anything until restarted: stop the stream. */
        FATAL
    }

    static FailureKind kind(Throwable cause) {
        if (cause instanceof RetriableException) {
            return FailureKind.RETRYABLE;
        }
        if (cause instanceof AuthenticationException || cause instanceof AuthorizationException
                || cause instanceof UnsupportedVersionException) {
            return FailureKind.FATAL;
        }
        if ((cause instanceof KafkaException && !(cause instanceof ApiException))
                || cause instanceof IllegalStateException) {
            // Not an answer from a broker: the producer itself is closed or in a state it cannot leave.
            return FailureKind.FATAL;
        }
        return FailureKind.BATCH;
    }

    /** Flushes what is buffered, for at most the timeout, then closes the producer. */
    @Override
    public void close() {
        producer.close(timeout);
    }

    private ProducerRecord<byte[], byte[]> toRecord(ChangeEvent event) {
        StringWriter value = new StringWriter();
        ChangeEventJson.write(event, value);
        List<Header> headers = List.of(
                header(ID_HEADER, event.id().toString()),
                header(OPERATION_HEADER, event.operation().code()),
                header(TABLE_HEADER, event.source().table().toString()));
        return new ProducerRecord<>(topicFor(topics, event), null, null, key(event),
                value.toString().getBytes(StandardCharsets.UTF_8), headers);
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * The record key of {@code event}: its primary key as a JSON object, or its table's name when
     * the key is missing or incomplete, or is the whole row ({@code REPLICA IDENTITY FULL}), whose
     * every change would make a new key and so land in another partition.
     */
    static byte[] key(ChangeEvent event) {
        if (event.key().isEmpty() || !event.keyComplete() || event.keyIsWholeRow()) {
            return event.source().table().toString().getBytes(StandardCharsets.UTF_8);
        }
        return ChangeEventJson.keyJson(event.key()).getBytes(StandardCharsets.UTF_8);
    }

    /** The topic of {@code event}: {@code template} with its placeholders filled. */
    static String topicFor(String template, ChangeEvent event) {
        return topicFor(topicTemplate(template), event);
    }

    private static String topicFor(NameTemplate template, ChangeEvent event) {
        String topic = template.fill(event);
        if (topic.length() > MAX_TOPIC_LENGTH) {
            // Refused by Kafka anyway, as a failure of the batch; said here with the table's name.
            throw new IllegalArgumentException("The topic of table " + event.source().table() + " would be "
                    + topic.length() + " characters long; Kafka allows " + MAX_TOPIC_LENGTH);
        }
        return topic;
    }

    // Kafka allows only ASCII letters, digits, '.', '_' and '-' in a topic name: the names filled in
    // keep letters, digits and '_', and write every other byte as '-' and two hex digits.
    private static NameTemplate topicTemplate(String template) {
        return new NameTemplate(template, NameTemplate::isWordCharacter, '-');
    }
}
