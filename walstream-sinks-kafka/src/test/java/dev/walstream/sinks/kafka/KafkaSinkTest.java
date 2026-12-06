package dev.walstream.sinks.kafka;

import static dev.walstream.sinks.TestEvents.inserts;
import static dev.walstream.sinks.TestEvents.transaction;
import static dev.walstream.sinks.TestEvents.truncate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.schema.TableId;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.TestEvents;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What the sink sends and decides without a broker; KafkaSinkIT covers the rest. */
class KafkaSinkTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final KafkaSink.Connection PLAINTEXT_CONNECTION = connection(List.of("localhost:9092"), false,
            Optional.empty(), Optional.empty(), Optional.empty(), null);

    @Test
    void sendsEachEventKeyedByItsRowWithItsIdInAHeader() throws Exception {
        MockProducer<byte[], byte[]> producer = producer(true);
        KafkaSink sink = new KafkaSink("orders", KafkaSink.DEFAULT_TOPIC, TIMEOUT, producer);

        sink.deliver(inserts(7, 1, 2));

        List<ProducerRecord<byte[], byte[]>> sent = producer.history();
        assertThat(sent).hasSize(2);
        assertThat(sent).allSatisfy(record -> assertThat(record.topic()).isEqualTo("walstream.public.items"));
        assertThat(text(sent.get(0).key())).isEqualTo("{\"id\":1}");
        assertThat(text(sent.get(1).key())).isEqualTo("{\"id\":2}");
        assertThat(text(sent.get(0).value())).startsWith("{\"id\":\"0/700:0\",\"op\":\"c\"");
        assertThat(text(sent.get(0).headers().lastHeader(KafkaSink.ID_HEADER).value())).isEqualTo("0/700:0");
        assertThat(text(sent.get(1).headers().lastHeader(KafkaSink.OPERATION_HEADER).value())).isEqualTo("c");
        assertThat(text(sent.get(1).headers().lastHeader(KafkaSink.TABLE_HEADER).value())).isEqualTo("public.items");
    }

    @Test
    void aRowKeepsItsKeyWhenItsPrimaryKeyIsTheKey() {
        assertThat(text(KafkaSink.key(TestEvents.update(7, 0, 1, Optional.empty())))).isEqualTo("{\"id\":1}");
        // A change of the primary key is published under the new key.
        assertThat(text(KafkaSink.key(TestEvents.update(7, 0, 2, Optional.of(1L))))).isEqualTo("{\"id\":2}");
    }

    @Test
    void anEventWithoutAUsableKeyIsKeyedByItsTable() {
        ChangeEvent insert = TestEvents.insert(7, 0, 1);
        ChangeEvent incomplete = new ChangeEvent(insert.id(), insert.operation(), insert.source(), insert.key(),
                insert.before(), insert.after(), insert.schemaVersion(), false);
        // With REPLICA IDENTITY FULL the key is the whole row, so it changes with every update.
        ChangeEvent wholeRow = new ChangeEvent(insert.id(), insert.operation(), insert.source(), insert.key(),
                insert.before(), insert.after(), insert.schemaVersion(), true, List.of(), true);

        assertThat(text(KafkaSink.key(truncate(3, 0)))).isEqualTo("public.items");
        assertThat(text(KafkaSink.key(incomplete))).isEqualTo("public.items");
        assertThat(text(KafkaSink.key(wholeRow))).isEqualTo("public.items");
    }

    @Test
    void fillsTheTopicSoThatNoTwoTablesShareOne() {
        assertThat(KafkaSink.topicFor("cdc.{db}.{schema}.{table}", event(new TableId("a.b", "c-d"))))
                .isEqualTo("cdc.db.a-2Eb.c-2Dd");
        assertThat(KafkaSink.topicFor("cdc.{schema}.{table}", event(new TableId("a", "b.c"))))
                .isEqualTo("cdc.a.b-2Ec");
        assertThat(KafkaSink.topicFor("{table}", event(new TableId("public", "café")))).isEqualTo("caf-C3-A9");
        assertThatIllegalArgumentException().isThrownBy(() -> KafkaSink.topicFor("{table}",
                event(new TableId("public", "x".repeat(250))))).withMessageContaining("Kafka allows 249");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "cdc/{table}", "cdc {table}", ".", "..", "{table}:x"})
    void rejectsTopicsKafkaWouldRefuse(String template) {
        assertThatIllegalArgumentException().isThrownBy(() -> KafkaSink.requireUsableTopicTemplate(template));
    }

    @Test
    void rejectsATopicTooLongForAnyTable() {
        assertThatIllegalArgumentException().isThrownBy(() -> KafkaSink.requireUsableTopicTemplate(
                "x".repeat(250) + ".{table}")).withMessageContaining("longer than Kafka's 249");
    }

    @Test
    void theProducerIsIdempotentAndWaitsForEveryReplica() {
        Properties properties = ProducerSettings.of("orders", PLAINTEXT_CONNECTION, "zstd", TIMEOUT);

        assertThat(properties).containsEntry("acks", "all").containsEntry("enable.idempotence", true)
                .containsEntry("client.id", "walstream-orders").containsEntry("compression.type", "zstd")
                .containsEntry("delivery.timeout.ms", 5000).containsEntry("request.timeout.ms", 2500)
                .containsEntry("max.block.ms", 5000).containsEntry("security.protocol", "PLAINTEXT");
    }

    @Test
    void tlsAndSaslMakeSaslSslWithEscapedCredentials() {
        KafkaSink.Connection connection = connection(List.of("kafka-1:9093", "kafka-2:9093"), true,
                Optional.of(Path.of("ca.pem")), Optional.of("SCRAM-SHA-512"), Optional.of("walstream"),
                "pa\"ss\\word".toCharArray());

        Properties properties = ProducerSettings.of("orders", connection, "none", TIMEOUT);

        assertThat(properties).containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsEntry("ssl.endpoint.identification.algorithm", "https")
                .containsEntry("ssl.truststore.type", "PEM")
                .containsEntry("bootstrap.servers", "kafka-1:9093,kafka-2:9093");
        assertThat(properties.getProperty("sasl.jaas.config")).isEqualTo(
                "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"walstream\""
                        + " password=\"pa\\\"ss\\\\word\";");
        assertThat(connection.toString()).doesNotContain("word");
    }

    static Stream<Arguments> unusableSettings() {
        return Stream.of(
                Arguments.of(connection(List.of(), false, Optional.empty(), Optional.empty(), Optional.empty(), null),
                        "none", "at least one broker"),
                Arguments.of(connection(List.of("kafka"), false, Optional.empty(), Optional.empty(), Optional.empty(),
                        null), "none", "host:port"),
                Arguments.of(connection(List.of("k:1"), false, Optional.empty(), Optional.of("GSSAPI"),
                        Optional.of("u"), "p".toCharArray()), "none", "SASL mechanism"),
                Arguments.of(connection(List.of("k:1"), false, Optional.empty(), Optional.of("PLAIN"),
                        Optional.of("u"), null), "none", "needs a user and a password"),
                Arguments.of(connection(List.of("k:1"), false, Optional.empty(), Optional.empty(), Optional.of("u"),
                        "p".toCharArray()), "none", "needs a SASL"),
                Arguments.of(connection(List.of("k:1"), false, Optional.of(Path.of("ca.pem")), Optional.empty(),
                        Optional.empty(), null), "none", "only used with TLS"),
                // A line break would end the JAAS value, and what follows would be read as more options.
                Arguments.of(connection(List.of("k:1"), false, Optional.empty(), Optional.of("PLAIN"),
                        Optional.of("u"), "p\" debug=\"true\n".toCharArray()), "none", "control characters"),
                Arguments.of(PLAINTEXT_CONNECTION, "brotli", "compression"));
    }

    @ParameterizedTest
    @MethodSource("unusableSettings")
    void rejectsSettingsThatCannotWork(KafkaSink.Connection connection, String compression, String message) {
        assertThatIllegalArgumentException().isThrownBy(() -> KafkaSink.requireUsable("o", connection,
                KafkaSink.DEFAULT_TOPIC, compression, TIMEOUT)).withMessageContaining(message);
    }

    static Stream<Arguments> failures() {
        return Stream.of(
                Arguments.of(new TimeoutException("no ack"), KafkaSink.FailureKind.RETRYABLE),
                Arguments.of(new NotEnoughReplicasException("1 of 3"), KafkaSink.FailureKind.RETRYABLE),
                Arguments.of(new RecordTooLargeException("big"), KafkaSink.FailureKind.BATCH),
                Arguments.of(new InvalidTopicException("collides"), KafkaSink.FailureKind.BATCH),
                Arguments.of(new TopicAuthorizationException("no"), KafkaSink.FailureKind.FATAL),
                Arguments.of(new AuthenticationException("bad password"), KafkaSink.FailureKind.FATAL),
                Arguments.of(new UnsupportedVersionException("old broker"), KafkaSink.FailureKind.FATAL),
                // Not from a broker: the producer itself cannot go on.
                Arguments.of(new KafkaException("producer fenced"), KafkaSink.FailureKind.FATAL),
                Arguments.of(new IllegalStateException("closed"), KafkaSink.FailureKind.FATAL),
                Arguments.of(new IllegalArgumentException("odd"), KafkaSink.FailureKind.BATCH));
    }

    @ParameterizedTest
    @MethodSource("failures")
    void sortsFailuresByWhatRetryingCanDo(Throwable failure, KafkaSink.FailureKind kind) {
        assertThat(KafkaSink.kind(failure)).isEqualTo(kind);
    }

    @Test
    void aTimeoutWaitingForAnAcknowledgementIsRetryable() {
        MockProducer<byte[], byte[]> producer = producer(false);
        KafkaSink sink = new KafkaSink("orders", KafkaSink.DEFAULT_TOPIC, TIMEOUT, producer);
        Thread.ofVirtual().start(() -> {
            long giveUp = System.nanoTime() + TIMEOUT.toNanos();
            while (!producer.errorNext(new TimeoutException("broker down")) && System.nanoTime() < giveUp) {
                Thread.onSpinWait();
            }
        });

        assertThatThrownBy(() -> sink.deliver(inserts(7, 1))).isInstanceOfSatisfying(SinkException.class,
                failure -> {
                    assertThat(failure.retryable()).isTrue();
                    assertThat(failure).hasMessageContaining("sink orders").hasMessageContaining("broker down");
                });
    }

    @Test
    void aRecordRefusedAtOnceStopsTheBatchThere() {
        // send() reports a record too large, or a topic without metadata, as a future that already failed.
        FailingProducer producer = new FailingProducer(1, new RecordTooLargeException("too big"));
        KafkaSink sink = new KafkaSink("orders", KafkaSink.DEFAULT_TOPIC, TIMEOUT, producer);

        assertThatThrownBy(() -> sink.deliver(inserts(7, 1, 2, 3))).isInstanceOfSatisfying(SinkException.class,
                failure -> {
                    assertThat(failure.retryable()).isFalse();
                    assertThat(failure.fatal()).isFalse();
                });
        // The third change was never sent, so it cannot reach Kafka before the second.
        assertThat(producer.history()).hasSize(1);
    }

    @Test
    void anAuthorizationFailureStopsTheStream() {
        FailingProducer producer = new FailingProducer(0, new TopicAuthorizationException("no write"));
        KafkaSink sink = new KafkaSink("orders", KafkaSink.DEFAULT_TOPIC, TIMEOUT, producer);

        assertThatThrownBy(() -> sink.deliver(inserts(7, 1))).isInstanceOfSatisfying(SinkException.class,
                failure -> assertThat(failure.fatal()).isTrue());
    }

    @Test
    void aClosedProducerStopsTheStream() {
        MockProducer<byte[], byte[]> producer = producer(true);
        KafkaSink sink = new KafkaSink("orders", KafkaSink.DEFAULT_TOPIC, TIMEOUT, producer);
        sink.close();

        assertThatThrownBy(() -> sink.deliver(inserts(7, 1))).isInstanceOfSatisfying(SinkException.class,
                failure -> assertThat(failure.fatal()).isTrue());
    }

    @Test
    void anInvalidEventSendsNothing() {
        MockProducer<byte[], byte[]> producer = producer(true);
        KafkaSink sink = new KafkaSink("orders", "{table}", TIMEOUT, producer);
        ChangeEvent tooLong = event(new TableId("public", "x".repeat(250)));

        assertThatIllegalArgumentException().isThrownBy(() -> sink.deliver(
                transaction(7, List.of(TestEvents.insert(7, 0, 1), tooLong))));
        assertThat(producer.history()).isEmpty();
    }

    // Acknowledges every record at once, but fails the one at failAt as send() does: in the future it returns.
    private static final class FailingProducer extends MockProducer<byte[], byte[]> {

        private final int failAt;
        private final RuntimeException failure;
        private int sent;

        FailingProducer(int failAt, RuntimeException failure) {
            super(true, null, new ByteArraySerializer(), new ByteArraySerializer());
            this.failAt = failAt;
            this.failure = failure;
        }

        @Override
        public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record, Callback callback) {
            if (sent++ == failAt) {
                return CompletableFuture.failedFuture(failure);
            }
            return super.send(record, callback);
        }
    }

    private static KafkaSink.Connection connection(List<String> servers, boolean tls, Optional<Path> caFile,
            Optional<String> mechanism, Optional<String> user, char[] password) {
        return new KafkaSink.Connection(servers, tls, caFile, mechanism, user, password);
    }

    private static MockProducer<byte[], byte[]> producer(boolean autoComplete) {
        return new MockProducer<>(autoComplete, null, new ByteArraySerializer(), new ByteArraySerializer());
    }

    private static ChangeEvent event(TableId table) {
        ChangeEvent insert = TestEvents.insert(7, 0, 1);
        SourceInfo source = insert.source();
        return new ChangeEvent(insert.id(), insert.operation(), new SourceInfo(source.database(), table,
                source.commitLsn(), source.xid(), source.commitTime(), false), insert.key(), insert.before(),
                insert.after(), insert.schemaVersion());
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
