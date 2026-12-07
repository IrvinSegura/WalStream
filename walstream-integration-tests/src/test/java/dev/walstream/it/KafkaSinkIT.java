package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.PASSWORD_ENV;
import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static dev.walstream.sinks.TestEvents.inserts;
import static dev.walstream.sinks.TestEvents.transaction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.ColumnValue;
import dev.walstream.core.event.Row;
import dev.walstream.core.spi.SinkException;
import dev.walstream.server.WalStreamApplication;
import dev.walstream.server.config.ConfigLoader;
import dev.walstream.sinks.TestEvents;
import dev.walstream.sinks.kafka.KafkaSink;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.kafka.KafkaContainer;

/** The Kafka sink against a real broker, alone and behind {@code walstream run}. */
@Timeout(180)
class KafkaSinkIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);
    // Topics are created by the tests, so a missing one shows as the failure it is.
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    @TempDir
    Path directory;

    @BeforeAll
    static void startKafka() {
        KAFKA.start();
    }

    @AfterAll
    static void stopKafka() {
        KAFKA.stop();
    }

    @Test
    void publishesEachEventKeyedByRowInCommitOrder() throws Exception {
        createTopics("orders.public.items");
        try (KafkaSink sink = open("orders.{schema}.{table}", Duration.ofSeconds(10))) {
            sink.deliver(inserts(1, 1, 2, 3));
            sink.deliver(transaction(2, List.of(TestEvents.update(2, 0, 2, Optional.empty()))));
        }

        List<ConsumerRecord<byte[], byte[]>> records = consume("orders.public.items", 4);
        assertThat(records).extracting(record -> header(record, "walstream.id"))
                .containsExactlyInAnyOrder("0/100:0", "0/100:1", "0/100:2", "0/200:0");
        // Row 2's insert and update share a key, so a partition, in commit order.
        List<String> row2 = records.stream().filter(record -> text(record.key()).equals("{\"id\":2}"))
                .map(record -> header(record, "walstream.op")).toList();
        assertThat(row2).containsExactly("c", "u");
        assertThat(text(records.getFirst().value())).contains("\"source\":{\"database\":\"db\"");
    }

    // snappy and lz4 load native code on first use, so a codec upgrade only shows here.
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    void eachCompressionCodecRoundTrips(String compression) throws Exception {
        String topic = "codec." + compression;
        createTopics(topic);
        try (KafkaSink sink = open(topic, compression, Duration.ofSeconds(10))) {
            sink.deliver(inserts(1, 1, 2));
        }

        List<ConsumerRecord<byte[], byte[]>> records = consume(topic, 2);
        assertThat(records).extracting(record -> text(record.key()))
                .containsExactlyInAnyOrder("{\"id\":1}", "{\"id\":2}");
    }

    @Test
    void aMissingTopicIsRetryableAndFailsTheBatchOnce() throws Exception {
        try (KafkaSink sink = open("absent.{table}", Duration.ofSeconds(2))) {
            long started = System.nanoTime();
            // Each send() waits for the topic's metadata; the batch must not wait once per record.
            assertThatThrownBy(() -> sink.deliver(inserts(1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
                    .isInstanceOfSatisfying(SinkException.class, failure -> assertThat(failure.retryable()).isTrue());
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(4));
        }
    }

    @Test
    void aRecordTooLargeGoesToTheDeadLetterQueue() throws Exception {
        createTopics("large.public.items");
        SequencedMap<String, ColumnValue> values = new LinkedHashMap<>();
        values.put("id", new ColumnValue.IntegerValue(1));
        values.put("body", new ColumnValue.TextValue("x".repeat(2_000_000)));
        ChangeEvent insert = TestEvents.insert(1, 0, 1);
        ChangeEvent large = new ChangeEvent(insert.id(), insert.operation(), insert.source(), insert.key(),
                Optional.empty(), Optional.of(Row.of(values)), 1);

        try (KafkaSink sink = open("large.{schema}.{table}", Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> sink.deliver(transaction(1, List.of(large))))
                    .isInstanceOfSatisfying(SinkException.class, failure -> {
                        assertThat(failure.retryable()).isFalse();
                        assertThat(failure.fatal()).isFalse();
                        assertThat(failure).hasMessageContaining("RecordTooLargeException");
                    });
        }
    }

    @Test
    void walStreamRunPublishesTheChangesOfAPublishedTable() throws Exception {
        publishedTable("kafka_items", "id int PRIMARY KEY, name text", "kafka_pub", "kafka_slot");
        createTopics("cdc.public.kafka_items");
        Path config = directory.resolve("walstream.yml");
        Files.writeString(config, """
                source:
                  jdbcUrl: "%s"
                  user: %s
                  passwordEnv: %s
                  slot: kafka_slot
                  publication: kafka_pub
                sinks:
                  - name: bus
                    type: kafka
                    bootstrapServers: ["%s"]
                    topic: cdc.{schema}.{table}
                    compression: zstd
                admin:
                  enabled: false
                """.formatted(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), PASSWORD_ENV,
                KAFKA.getBootstrapServers()), StandardCharsets.UTF_8);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try (WalStreamApplication application = WalStreamApplication.open(ConfigLoader.load(config, System::getenv),
                new PrintWriter(new StringWriter()), new PrintWriter(new StringWriter()), System::getenv)) {
            Future<?> running = thread.submit(() -> {
                application.run();
                return null;
            });
            execute("INSERT INTO kafka_items VALUES (1, 'one'), (2, 'two')", "UPDATE kafka_items SET name = 'uno'"
                    + " WHERE id = 1");

            List<ConsumerRecord<byte[], byte[]>> records = consume("cdc.public.kafka_items", 3);
            assertThat(records).extracting(record -> header(record, "walstream.op")).containsOnly("c", "u");
            assertThat(records).filteredOn(record -> text(record.key()).equals("{\"id\":1}"))
                    .extracting(record -> header(record, "walstream.op")).containsExactly("c", "u");

            application.stop();
            running.get(30, TimeUnit.SECONDS);
        } finally {
            thread.shutdownNow();
        }
    }

    private static KafkaSink open(String topic, Duration timeout) {
        return open(topic, "none", timeout);
    }

    private static KafkaSink open(String topic, String compression, Duration timeout) {
        return KafkaSink.open("it", new KafkaSink.Connection(List.of(KAFKA.getBootstrapServers()), false,
                Optional.empty(), Optional.empty(), Optional.empty(), null), topic, compression, timeout);
    }

    private static void createTopics(String... topics) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers()))) {
            admin.createTopics(Arrays.stream(topics).map(topic -> new NewTopic(topic, 3, (short) 1))
                    .toList()).all().get(30, TimeUnit.SECONDS);
        }
    }

    // Every record of the topic, once there are at least `count`; in order within each partition.
    private static List<ConsumerRecord<byte[], byte[]>> consume(String topic, int count) {
        Map<String, Object> settings = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest", ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(settings, new ByteArrayDeserializer(),
                new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
            await().atMost(AWAIT_TIMEOUT).until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
                return records.size() >= count;
            });
            return records;
        }
    }

    private static String header(ConsumerRecord<byte[], byte[]> record, String name) {
        return text(record.headers().lastHeader(name).value());
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
