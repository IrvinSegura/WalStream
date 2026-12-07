package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.config;
import static dev.walstream.it.PostgresFixture.confirmedFlush;
import static dev.walstream.it.PostgresFixture.execute;
import static dev.walstream.it.PostgresFixture.publishedTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureEngine;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.redis.RedisStreamSink;
import dev.walstream.testkit.LoopbackPorts;
import dev.walstream.testkit.RecordingSink;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.api.StatefulRedisConnection;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/** Changes streamed into Redis, one stream per table, with the changes of each row in order. */
@Timeout(120)
class RedisStreamSinkIT {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    // Pinned by digest. Dependabot does not read Java constants: bump the tag and digest by hand.
    private static final String REDIS_IMAGE =
            "redis:8-alpine@sha256:5af80107c1eeecb484a2269b80a26d12bfa6521787da4663bd9f19f60a163483";
    private static final GenericContainer<?> REDIS =
            LoopbackPorts.bindToLoopback(new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE)).withExposedPorts(6379));

    @BeforeAll
    static void startRedis() {
        REDIS.start();
    }

    @AfterAll
    static void stopRedis() {
        REDIS.stop();
    }

    @Test
    void addsEveryChangeToItsTablesStreamInRowOrder() throws Exception {
        publishedTable("redis_items", "id int PRIMARY KEY, qty int", "redis_pub", "redis_slot");
        List<String> statements = new ArrayList<>();
        for (int id = 1; id <= 20; id++) {
            statements.add("INSERT INTO redis_items VALUES (" + id + ", 0)");
        }
        for (int round = 1; round <= 3; round++) {
            statements.add("UPDATE redis_items SET qty = " + round);
        }
        statements.add("DELETE FROM redis_items WHERE id <= 5");
        execute(statements.toArray(String[]::new));
        URI uri = URI.create("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        RecordingSink recorder = new RecordingSink("recorder");

        try (RedisStreamSink redis = RedisStreamSink.connect("redis", uri, null, "cdc.{schema}.{table}", 0,
                Duration.ofSeconds(5))) {
            SinkConfig redisConfig = new SinkConfig(redis, 4, 0, RetryPolicy.NONE, Optional.empty());
            EngineRunner runner = EngineRunner.start(new CaptureEngine(config("redis_slot", "redis_pub"),
                    List.of(redisConfig, SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, true, 0)));
            try {
                await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && recorder.transactions().size() == 24);
                Lsn last = recorder.transactions().getLast().endLsn();
                await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("redis_slot").equals(last));
            } finally {
                runner.stop();
            }
        }

        RedisClient client = RedisClient.create(uri.toString());
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            List<StreamMessage<String, String>> entries =
                    connection.sync().xrange("cdc.public.redis_items", Range.create("-", "+"));
            // 20 inserts, 3 updates of 20 rows, 5 deletes.
            assertThat(entries).hasSize(20 + 60 + 5);
            StreamMessage<String, String> first = entries.getFirst();
            assertThat(first.getBody()).containsKeys("id", "op", "table", "event")
                    .containsEntry("table", "public.redis_items");
            assertThat(first.getBody().get("event")).startsWith("{\"id\":\"" + first.getBody().get("id") + "\"");
            // Partitioned by key: the entries of one row keep commit order (ids grow with it).
            for (int id = 1; id <= 20; id++) {
                String row = "\"key\":{\"id\":" + id + "}";
                List<String> ops = entries.stream().filter(entry -> entry.getBody().get("event").contains(row))
                        .map(entry -> entry.getBody().get("op")).toList();
                assertThat(ops).as("row %d", id).isEqualTo(id <= 5 ? List.of("c", "u", "u", "u", "d")
                        : List.of("c", "u", "u", "u"));
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    void aBatchThatCannotAllBeAddedAddsNothingAndIsAddedWholeOnceItCan() throws Exception {
        publishedTable("redis_atomic_a", "id int PRIMARY KEY", "redis_atomic_pub", "redis_atomic_slot");
        execute("CREATE TABLE redis_atomic_b (id int PRIMARY KEY)",
                "ALTER PUBLICATION redis_atomic_pub ADD TABLE redis_atomic_b",
                // One transaction, one batch: the first table's entry comes first.
                "WITH a AS (INSERT INTO redis_atomic_a VALUES (1)) INSERT INTO redis_atomic_b VALUES (1)");
        URI uri = URI.create("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        RedisClient client = RedisClient.create(uri.toString());
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            // The second table's stream key holds a string, so XADD to it would fail.
            connection.sync().set("cdc.public.redis_atomic_b", "not a stream");

            try (RedisStreamSink redis = RedisStreamSink.connect("redis", uri, null, "cdc.{schema}.{table}", 0,
                    Duration.ofSeconds(5))) {
                CaptureEngine failing = new CaptureEngine(config("redis_atomic_slot", "redis_atomic_pub"),
                        List.of(new SinkConfig(redis, 1, 0, RetryPolicy.NONE, Optional.empty())),
                        CaptureOptions.of(Lsn.ZERO, true, 0));
                assertThatThrownBy(failing::run).hasStackTraceContaining("WRONGTYPE");
            }
            assertThat(connection.sync().exists("cdc.public.redis_atomic_a")).as("nothing of the batch").isZero();

            connection.sync().del("cdc.public.redis_atomic_b");
            RecordingSink recorder = new RecordingSink("recorder");
            try (RedisStreamSink redis = RedisStreamSink.connect("redis", uri, null, "cdc.{schema}.{table}", 0,
                    Duration.ofSeconds(5))) {
                EngineRunner runner = EngineRunner.start(new CaptureEngine(config("redis_atomic_slot", "redis_atomic_pub"),
                        List.of(SinkConfig.of(redis), SinkConfig.of(recorder)), CaptureOptions.of(Lsn.ZERO, true, 0)));
                try {
                    await().atMost(AWAIT_TIMEOUT).until(() -> runner.running() && recorder.transactions().size() == 1);
                    Lsn last = recorder.transactions().getLast().endLsn();
                    await().atMost(AWAIT_TIMEOUT).until(() -> confirmedFlush("redis_atomic_slot").equals(last));
                } finally {
                    runner.stop();
                }
            }
            assertThat(connection.sync().xlen("cdc.public.redis_atomic_a")).isEqualTo(1);
            assertThat(connection.sync().xlen("cdc.public.redis_atomic_b")).isEqualTo(1);
        } finally {
            client.shutdown();
        }
    }
}
