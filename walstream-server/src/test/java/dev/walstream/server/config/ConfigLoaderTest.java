package dev.walstream.server.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfigLoaderTest {

    private static final Path DIRECTORY = Path.of("/etc/walstream").toAbsolutePath();
    private static final Map<String, String> ENVIRONMENT = Map.of(
            "WALSTREAM_DB_PASSWORD", "db-password",
            "HOOK_SECRET", "a-webhook-secret-of-32-bytes!!!!",
            "WALSTREAM_MASK_KEY", "a-masking-key-of-at-least-16-bytes",
            "REDIS_PASSWORD", "redis-password");

    private static final String MINIMAL = """
            source:
              jdbcUrl: jdbc:postgresql://localhost:5433/pricemonitor
            sinks:
              - name: console
                type: stdout
            """;

    @Test
    void choosesTheReplicationClient() {
        assertThat(parse(MINIMAL).source().replicationClient()).isEqualTo(ReplicationClient.PGJDBC);
        String nativeClient = MINIMAL.replace("  jdbcUrl:", "  replicationClient: native\n  jdbcUrl:");
        assertThat(parse(nativeClient).source().replicationClient()).isEqualTo(ReplicationClient.NATIVE);
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  replicationClient: netty\n  jdbcUrl:"),
                "source.replicationClient: must be pgjdbc or native");
        // A URL setting the native client cannot honor is refused, not ignored.
        assertInvalid(nativeClient.replace("/pricemonitor", "/pricemonitor?sslcert=client.crt"),
                "does not support client certificates");
    }

    @Test
    void fillsInDefaultsForAMinimalConfiguration() {
        WalStreamConfig config = parse(MINIMAL);

        assertThat(config.source().jdbcUrl()).isEqualTo("jdbc:postgresql://localhost:5433/pricemonitor");
        assertThat(config.source().user()).isEqualTo("walstream");
        assertThat(config.source().password()).isEqualTo("db-password");
        assertThat(config.source().slot()).isEqualTo("walstream_slot");
        assertThat(config.source().publication()).isEqualTo("walstream_pub");
        CaptureOptions capture = config.capture();
        assertThat(capture.confirm()).isTrue();
        assertThat(capture.initialSnapshot()).isFalse();
        assertThat(capture.heartbeatInterval()).isEqualTo(Duration.ofSeconds(30));
        assertThat(capture.int8AsString()).isFalse();
        assertThat(capture.maxTransactionBytes()).isEqualTo(CaptureOptions.DEFAULT_MAX_TRANSACTION_BYTES);
        assertThat(capture.snapshotReaders()).isEqualTo(1);
        assertThat(config.transformer().isIdentity()).isTrue();
        assertThat(config.sinks()).containsExactly(new SinkSettings.Stdout("console",
                delivery(1, 0, RetryPolicy.NONE, Optional.empty())));
        assertThat(config.admin()).isEqualTo(new AdminSettings(true, "127.0.0.1", 8090, "WALSTREAM_ADMIN_TOKEN", List.of()));
        assertThat(config.highAvailability()).isEqualTo(HighAvailabilitySettings.OFF);
        assertThat(config.insecureTransports()).isEmpty();
    }

    @Test
    void readsHighAvailability() {
        assertThat(parse(MINIMAL + "highAvailability: { enabled: true }\n").highAvailability())
                .isEqualTo(new HighAvailabilitySettings(true, Duration.ofSeconds(5)));
        assertThat(parse(MINIMAL + "highAvailability: { checkInterval: 2s }\n").highAvailability())
                .isEqualTo(new HighAvailabilitySettings(true, Duration.ofSeconds(2)));
        assertThat(parse(MINIMAL + "highAvailability: { enabled: false }\n").highAvailability().enabled()).isFalse();
        assertInvalid(MINIMAL + "highAvailability: { checkInterval: 500ms }\n",
                "highAvailability.checkInterval: the check interval must be from 1s to 60s");
        assertInvalid(MINIMAL + "highAvailability: { checkInterval: 2m }\n", "must be from 1s to 60s");
        assertInvalid(MINIMAL + "highAvailability: { leaseTime: 2s }\n", "leaseTime: unknown key");
    }

    @Test
    void readsEveryOption() {
        WalStreamConfig config = parse("""
                source:
                  jdbcUrl: jdbc:postgresql://db:5432/shop
                  user: cdc
                  passwordEnv: WALSTREAM_DB_PASSWORD
                  slot: shop_slot
                  publication: shop_pub
                  snapshot: initial
                  snapshotReaders: 4
                  heartbeat:
                    interval: 10s
                  maxTransactionBytes: 1048576
                pipeline:
                  int8AsString: true
                  excludeTables: [public.audit_log]
                  excludeColumns:
                    - table: public.users
                      columns: [internal_notes]
                  masking:
                    - table: public.users
                      columns: [email, phone]
                    - table: public.users
                      columns: [ssn]
                      strategy: redact
                  renameTables:
                    - from: public.users
                      to: crm.customers
                  renameColumns:
                    - table: public.users
                      from: email
                      to: mail
                sinks:
                  - name: hooks
                    type: webhook
                    url: https://hooks.example.com/changes
                    secretEnv: HOOK_SECRET
                    timeout: 5s
                    partitions: 4
                    maxBatchSize: 200
                    retry: { maxAttempts: 10, initialDelay: 200ms, maxDelay: 30s }
                    deadLetter: { path: dlq/hooks.jsonl }
                    queueCapacity: 64
                    maxGroupEvents: 500
                  - name: cache
                    type: redis-stream
                    url: redis://localhost:6379/0
                    passwordEnv: REDIS_PASSWORD
                    stream: "cdc.{table}"
                    maxLength: 100000
                  - name: archive
                    type: file
                    path: /var/lib/walstream/events.jsonl
                admin:
                  host: 0.0.0.0
                  port: 9090
                  tokenEnv: ADMIN_TOKEN
                  allowedHosts: [walstream.internal]
                """);

        assertThat(config.source().slot()).isEqualTo("shop_slot");
        assertThat(config.capture().initialSnapshot()).isTrue();
        assertThat(config.capture().heartbeatInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(config.capture().maxTransactionBytes()).isEqualTo(1_048_576);
        assertThat(config.capture().snapshotReaders()).isEqualTo(4);
        assertThat(config.capture().int8AsString()).isTrue();
        assertThat(config.transformer().tables()).contains(new TableId("public", "users"),
                new TableId("public", "audit_log"));
        assertThat(config.sinks()).containsExactly(
                new SinkSettings.Webhook("hooks", URI.create("https://hooks.example.com/changes"), "HOOK_SECRET",
                        Duration.ofSeconds(5), new SinkSettings.Delivery(4, 200,
                                new RetryPolicy(10, Duration.ofMillis(200), Duration.ofSeconds(30)),
                                Optional.of(DIRECTORY.resolve("dlq/hooks.jsonl")), 64, 500)),
                new SinkSettings.RedisStream("cache", URI.create("redis://localhost:6379/0"),
                        Optional.of("REDIS_PASSWORD"), "cdc.{table}", 100_000, Duration.ofSeconds(10),
                        delivery(1, ConfigLoader.NETWORK_SINK_MAX_BATCH_SIZE, RetryPolicy.NONE, Optional.empty())),
                new SinkSettings.JsonLinesFile("archive", Path.of("/var/lib/walstream/events.jsonl").toAbsolutePath(),
                        delivery(1, 0, RetryPolicy.NONE, Optional.empty())));
        assertThat(config.admin()).isEqualTo(new AdminSettings(true, "0.0.0.0", 9090, "ADMIN_TOKEN", List.of("walstream.internal")));
        // db:5432 without sslmode=verify-full: warned about, not refused.
        assertThat(config.insecureTransports()).singleElement().asString().contains("source.jdbcUrl", "db");
    }

    @Test
    void heartbeatsCanBeTurnedOff() {
        WalStreamConfig config = parse(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 0s }\n  jdbcUrl:"));

        assertThat(config.capture().heartbeatInterval()).isZero();
    }

    @Test
    void readsTheSilenceTimeoutAndDefaultsItToFiveMinutes() {
        WalStreamConfig config = parse(MINIMAL.replace("  jdbcUrl:",
                "  heartbeat: { interval: 10s, silenceTimeout: 1m }\n  jdbcUrl:"));

        assertThat(config.capture().silenceTimeout()).isEqualTo(Duration.ofMinutes(1));
        assertThat(parse(MINIMAL).capture().silenceTimeout()).isEqualTo(Duration.ofMinutes(5));
        // Longer than the default timeout: both are checked together, whatever the order.
        assertThat(parse(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { silenceTimeout: 30m, interval: 10m }\n  jdbcUrl:"))
                .capture().silenceTimeout()).isEqualTo(Duration.ofMinutes(30));
        // An interval set alone, too long for the default timeout, stretches it, as files written before silenceTimeout expect.
        assertThat(parse(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 10m }\n  jdbcUrl:"))
                .capture().silenceTimeout()).isEqualTo(Duration.ofMinutes(20));
        // 0s turns the check off.
        assertThat(parse(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 10s, silenceTimeout: 0s }\n  jdbcUrl:"))
                .capture().silenceTimeout()).isZero();
    }

    @Test
    void namesThePathOfAnUnknownKey() {
        assertInvalid(MINIMAL.replace("type: stdout", "type: stdout\n    partitons: 2"),
                "sinks[0].partitons: unknown key");
        assertInvalid(MINIMAL + "extra: 1\n", "extra: unknown key");
    }

    @Test
    void refusesDeliveryOptionsOnStdout() {
        assertInvalid(MINIMAL.replace("type: stdout", "type: stdout\n    deadLetter: { path: dlq.jsonl }"),
                "sinks[0].deadLetter: unknown key");
        assertInvalid(MINIMAL.replace("type: stdout", "type: stdout\n    partitions: 2"),
                "sinks[0].partitions: unknown key");
    }

    @Test
    void anIncrementalSnapshotKeepsItsProgressInAFile() {
        String incremental = MINIMAL.replace("pricemonitor\n", "pricemonitor\n  snapshot: incremental\n");

        assertInvalid(incremental, "source.snapshot: incremental needs source.snapshotProgressFile");
        WalStreamConfig config = parse(incremental.replace("snapshot: incremental",
                "snapshot: incremental\n  snapshotProgressFile: state/snapshot.progress"));
        assertThat(config.capture().initialSnapshot()).isTrue();
        assertThat(config.capture().incrementalSnapshot()).isTrue();
        assertThat(config.capture().snapshotProgressFile()).contains(DIRECTORY.resolve("state/snapshot.progress"));
        assertThat(parse(MINIMAL).capture().snapshotProgressFile()).isEmpty();
        assertInvalid(MINIMAL.replace("pricemonitor\n", "pricemonitor\n  snapshot: sometimes\n"),
                "must be initial, incremental or never");
    }

    @Test
    void refusesAShortAdminToken() {
        Map<String, String> environment = new java.util.HashMap<>(ENVIRONMENT);
        environment.put("WALSTREAM_ADMIN_TOKEN", "too-short");

        assertThatThrownBy(() -> ConfigLoader.parse(MINIMAL, environment::get, DIRECTORY))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("admin.tokenEnv: the token in WALSTREAM_ADMIN_TOKEN needs at least 32");
        environment.put("WALSTREAM_ADMIN_TOKEN", "ab".repeat(20));
        assertThatThrownBy(() -> ConfigLoader.parse(MINIMAL, environment::get, DIRECTORY))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("needs at least 8 different characters");
    }

    @Test
    void rejectsInvalidValues() {
        assertInvalid(MINIMAL.replace("type: stdout", "type: pulsar"), "sinks[0].type: unknown sink type 'pulsar'");
        assertInvalid(MINIMAL.replace("type: stdout", "type: file\n    path: out.jsonl\n    partitions: 0"),
                "sinks[0].partitions: must be between 1 and 256");
        assertInvalid(MINIMAL.replace("type: stdout", "type: file\n    path: out.jsonl\n    retry: { initialDelay: soon }"),
                "sinks[0].retry.initialDelay: 'soon' is not a duration");
        assertInvalid(MINIMAL.replace("name: console", "name: has spaces"), "sinks[0].name: use 1 to 64");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  snapshot: always\n  jdbcUrl:"),
                "source.snapshot: must be initial, incremental or never");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 10ms }\n  jdbcUrl:"),
                "source.heartbeat: the interval must be 0s");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 13h }\n  jdbcUrl:"),
                "source.heartbeat: the interval must be 0s (no heartbeats) or from 1s to 12h");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { interval: 30s, silenceTimeout: 45s }\n  jdbcUrl:"),
                "source.heartbeat: The silence timeout must be 0 (no limit) or at least twice the heartbeat interval");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { intervall: 5s }\n  jdbcUrl:"),
                "source.heartbeat");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { silenceTimeout: -5s }\n  jdbcUrl:"),
                "source.heartbeat");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  slot: Mixed\n  jdbcUrl:"), "source: Invalid slot name");
    }

    @Test
    void rejectsTwoSinksWithTheSameNameAndNoSinksAtAll() {
        assertInvalid(MINIMAL + "  - name: console\n    type: stdout\n", "sinks[1].name: another sink is already named");
        assertInvalid(MINIMAL.substring(0, MINIMAL.indexOf("sinks:")) + "sinks: []\n", "sinks: list at least one sink");
    }

    @Test
    void requiresEverySecretInTheEnvironment() {
        assertThatThrownBy(() -> ConfigLoader.parse(MINIMAL, Map.<String, String>of()::get, DIRECTORY))
                .isInstanceOf(ConfigException.class)
                .hasMessage("source.passwordEnv: set the environment variable WALSTREAM_DB_PASSWORD");
        assertInvalid(MINIMAL.replace("type: stdout", "type: webhook\n    url: https://h.example\n"
                + "    secretEnv: MISSING_SECRET"), "sinks[0].secretEnv: set the environment variable MISSING_SECRET");
        assertInvalid(MINIMAL + "pipeline:\n  maskKeyEnv: NO_KEY\n  masking:\n    - table: public.users\n"
                + "      columns: [email]\n", "pipeline.maskKeyEnv: set the environment variable NO_KEY");
    }

    @Test
    void rejectsContradictoryPipelineRules() {
        assertInvalid(MINIMAL + """
                pipeline:
                  excludeColumns:
                    - table: public.users
                      columns: [email]
                  masking:
                    - table: public.users
                      columns: [email]
                      strategy: redact
                """, "pipeline:");
    }

    @Test
    void rejectsDuplicateKeysAndMalformedYaml() {
        assertInvalid(MINIMAL + "source:\n  jdbcUrl: x\n", "invalid YAML");
        assertInvalid("source: [", "invalid YAML");
        assertInvalid("- just a list", "must be a YAML mapping");
    }

    @Test
    void namesTheFileInEveryError(@TempDir Path directory) throws IOException {
        Path file = directory.resolve("walstream.yml");
        Files.writeString(file, MINIMAL.replace("type: stdout", "type: nope"), StandardCharsets.UTF_8);

        assertThatThrownBy(() -> ConfigLoader.load(file, ENVIRONMENT::get))
                .isInstanceOf(ConfigException.class)
                .hasMessageStartingWith(file + ": sinks[0].type");
        assertThatThrownBy(() -> ConfigLoader.load(directory.resolve("missing.yml"), ENVIRONMENT::get))
                .hasMessageEndingWith("missing.yml: no such file");
    }

    @Test
    void resolvesRelativePathsAgainstTheFilesDirectory(@TempDir Path directory) throws IOException {
        Path file = directory.resolve("walstream.yml");
        Files.writeString(file, MINIMAL.replace("type: stdout", "type: file\n    path: out/events.jsonl"),
                StandardCharsets.UTF_8);

        WalStreamConfig config = ConfigLoader.load(file, ENVIRONMENT::get);

        assertThat(((SinkSettings.JsonLinesFile) config.sinks().getFirst()).path())
                .isEqualTo(directory.toAbsolutePath().resolve("out/events.jsonl"));
    }

    @Test
    void parsesDurations() {
        assertThat(Durations.parse("250ms")).isEqualTo(Duration.ofMillis(250));
        assertThat(Durations.parse("30s")).isEqualTo(Duration.ofSeconds(30));
        assertThat(Durations.parse("5m")).isEqualTo(Duration.ofMinutes(5));
        assertThat(Durations.parse("1h")).isEqualTo(Duration.ofHours(1));
        assertThatThrownBy(() -> Durations.parse("-1s")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Durations.parse("PT30S")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void loadsTheDemoConfiguration() {
        WalStreamConfig config = ConfigLoader.load(Path.of("../deploy/walstream.yml"), demoEnvironment()::get);

        assertThat(config.source().slot()).isEqualTo("demo_slot");
        assertThat(config.sinks()).extracting(SinkSettings::name).containsExactly("console", "archive");
    }

    @Test
    void loadsTheReadmeExample() throws IOException {
        String readme = Files.readString(Path.of("../README.md"), StandardCharsets.UTF_8).replace("\r\n", "\n");
        int start = readme.indexOf("```yaml\nsource:");
        assertThat(start).as("the README's configuration example").isNotNegative();
        String yaml = readme.substring(readme.indexOf('\n', start) + 1, readme.indexOf("```", start + 3));

        WalStreamConfig config = ConfigLoader.parse(yaml, demoEnvironment()::get, DIRECTORY);

        assertThat(config.sinks()).extracting(SinkSettings::name).containsExactly("archive", "billing", "bus", "cache",
                "warehouse");
    }

    // ENVIRONMENT, plus the variables the demo and the README name.
    private static Map<String, String> demoEnvironment() {
        Map<String, String> environment = new HashMap<>(ENVIRONMENT);
        environment.put("WALSTREAM_ADMIN_TOKEN", "an-admin-token-of-at-least-32-bytes!!");
        environment.put("BILLING_WEBHOOK_SECRET", "a-billing-secret-of-at-least-32-bytes");
        environment.put("WAREHOUSE_DB_PASSWORD", "warehouse-password");
        environment.put("KAFKA_PASSWORD", "kafka-password");
        return environment;
    }

    @Test
    void saysWhatReplacedAKeyOfAnEarlierVersion() {
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  queueCapacity: 8\n  jdbcUrl:"),
                "source.queueCapacity: moved to each sink: sinks[].queueCapacity");
        assertInvalid(MINIMAL.replace("  jdbcUrl:", "  heartbeat: { timeout: 1m }\n  jdbcUrl:"),
                "source.heartbeat.timeout: renamed silenceTimeout");
        assertInvalid(MINIMAL.replace("type: stdout", "type: redis-stream\n    uri: redis://localhost:6379"),
                "sinks[0].uri: renamed url");
    }

    @Test
    void stdoutTakesAQueueCapacityAndAGroupLimit() {
        WalStreamConfig config = parse(MINIMAL.replace("type: stdout",
                "type: stdout\n    queueCapacity: 4\n    maxGroupEvents: 100"));

        assertThat(config.sinks().getFirst().delivery().queueCapacity()).isEqualTo(4);
        assertThat(config.sinks().getFirst().delivery().maxGroupEvents()).isEqualTo(100);
        assertInvalid(MINIMAL.replace("type: stdout", "type: stdout\n    queueCapacity: 0"),
                "sinks[0].queueCapacity: must be between 1 and");
    }

    @Test
    void requireTlsRefusesWhatWouldOnlyBeWarnedAbout() {
        String remote = """
                source:
                  jdbcUrl: jdbc:postgresql://db.example.com:5432/shop
                sinks:
                  - name: hooks
                    type: webhook
                    url: http://hooks.example.com/changes
                    secretEnv: HOOK_SECRET
                  - name: cache
                    type: redis-stream
                    url: redis://cache.example.com:6379
                """;

        assertThat(parse(remote).insecureTransports()).hasSize(3);
        assertInvalid(remote + "requireTls: true\n", "requireTls: is on, but source.jdbcUrl");
        String secured = remote.replace("/shop", "/shop?sslmode=verify-full").replace("http://", "https://")
                .replace("redis://", "rediss://");
        assertThat(ConfigLoader.parse(secured + "requireTls: true\n", ENVIRONMENT::get, DIRECTORY)
                .insecureTransports()).isEmpty();
        // TLS that checks nothing is no better than none.
        assertThat(parse(secured.replace("/shop?sslmode=verify-full",
                "/shop?sslmode=verify-full&sslfactory=org.postgresql.ssl.NonValidatingFactory")
                .replace(":6379", ":6379?verifyPeer=NONE")).insecureTransports())
                .hasSize(2)
                .anySatisfy(problem -> assertThat(problem).contains("source.jdbcUrl"))
                .anySatisfy(problem -> assertThat(problem).contains("verifyPeer"));
        assertThat(parse(secured.replace(":6379", ":6379?verifyPeer=FULL")).insecureTransports()).isEmpty();
        // Nothing leaves the machine: no TLS needed.
        assertThat(parse(remote.replace("db.example.com", "127.0.0.1").replace("hooks.example.com", "localhost")
                .replace("cache.example.com", "[::1]")).insecureTransports()).isEmpty();
    }

    @Test
    void readsAJdbcSinkWithItsDefaults() {
        WalStreamConfig config = parse(MINIMAL.replace("type: stdout",
                "type: jdbc\n    url: jdbc:postgresql://localhost:5432/warehouse"));

        assertThat(config.sinks()).containsExactly(new SinkSettings.Jdbc("console",
                "jdbc:postgresql://localhost:5432/warehouse", Optional.empty(), Optional.empty(),
                new TableId("public", "walstream_events"), new TableId("public", "walstream_offsets"),
                Duration.ofSeconds(10), delivery(1, 0, ConfigLoader.JDBC_SINK_RETRY, Optional.empty())));
    }

    @Test
    void readsEveryOptionOfAJdbcSink() {
        WalStreamConfig config = parse(MINIMAL.replace("type: stdout", """
                type: jdbc
                    url: jdbc:postgresql://localhost:5432/warehouse
                    user: loader
                    passwordEnv: WALSTREAM_DB_PASSWORD
                    eventsTable: cdc.events
                    offsetsTable: cdc.offsets
                    timeout: 3s
                    retry: { maxAttempts: 5 }""").replace("\n        ", "\n    "));

        SinkSettings.Jdbc jdbc = (SinkSettings.Jdbc) config.sinks().getFirst();
        assertThat(jdbc.user()).contains("loader");
        assertThat(jdbc.passwordEnv()).contains("WALSTREAM_DB_PASSWORD");
        assertThat(jdbc.events()).isEqualTo(new TableId("cdc", "events"));
        assertThat(jdbc.offsets()).isEqualTo(new TableId("cdc", "offsets"));
        assertThat(jdbc.timeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(jdbc.delivery().maxBatchSize()).isZero();
        assertThat(jdbc.delivery().retryPolicy().maxAttempts()).isEqualTo(5);
    }

    @Test
    void rejectsAJdbcSinkItCouldNotDeliverExactlyOnce() {
        String jdbc = "type: jdbc\n    url: jdbc:postgresql://localhost:5432/warehouse";

        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    partitions: 2"),
                "sinks[0].partitions: a jdbc sink skips what it already holds by offset");
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "?password=secret"), "sinks[0].url: Do not put the password");
        assertInvalid(MINIMAL.replace("type: stdout", "type: jdbc\n    url: jdbc:mysql://localhost/warehouse"),
                "sinks[0].url: The JDBC URL must start with jdbc:postgresql:");
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    eventsTable: public.walstream_offsets"),
                "sinks[0].offsetsTable: must differ from eventsTable");
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    eventsTable: a.b.c"),
                "sinks[0].eventsTable: Invalid table");
        // Each source transaction is one destination transaction.
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    maxBatchSize: 500"), "sinks[0].maxBatchSize");
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    passwordEnv: MISSING"),
                "sinks[0].passwordEnv: set the environment variable MISSING");
        assertInvalid(MINIMAL.replace("type: stdout", jdbc + "\n    stream: x"), "sinks[0].stream");
    }

    @Test
    void warnsAboutAJdbcSinkThatCrossesTheNetworkWithoutVerifyFull() {
        String remote = MINIMAL.replace("type: stdout", "type: jdbc\n    url: jdbc:postgresql://dw.example.com/warehouse");

        assertThat(parse(remote).insecureTransports()).singleElement().asString()
                .contains("sink console", "dw.example.com", "sslmode=verify-full");
        assertThat(parse(remote.replace("/warehouse", "/warehouse?sslmode=verify-full")).insecureTransports()).isEmpty();
        assertInvalid(remote + "requireTls: true\n", "requireTls: is on, but sink console");
    }

    @Test
    void readsAKafkaSinkWithItsDefaults() {
        WalStreamConfig config = parse(MINIMAL.replace("type: stdout",
                "type: kafka\n    bootstrapServers: [localhost:9092]"));

        assertThat(config.sinks()).containsExactly(new SinkSettings.Kafka("console", List.of("localhost:9092"), false,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), "walstream.{schema}.{table}",
                "none", Duration.ofSeconds(10),
                delivery(1, ConfigLoader.NETWORK_SINK_MAX_BATCH_SIZE, RetryPolicy.NONE, Optional.empty())));
        // Even on loopback: the brokers it names may be elsewhere.
        assertThat(config.insecureTransports()).hasSize(1);
    }

    @Test
    void readsEveryOptionOfAKafkaSink() {
        WalStreamConfig config = parse(MINIMAL.replace("type: stdout", """
                type: kafka
                    bootstrapServers: [kafka-1.example.com:9093, kafka-2.example.com:9093]
                    tls: true
                    caFile: certs/ca.pem
                    sasl: { mechanism: SCRAM-SHA-512, user: walstream, passwordEnv: REDIS_PASSWORD }
                    topic: cdc.{schema}.{table}
                    compression: zstd
                    timeout: 30s
                    partitions: 4""").replace("\n        ", "\n    "));

        assertThat(config.sinks()).containsExactly(new SinkSettings.Kafka("console",
                List.of("kafka-1.example.com:9093", "kafka-2.example.com:9093"), true,
                Optional.of(DIRECTORY.resolve("certs/ca.pem")), Optional.of("SCRAM-SHA-512"), Optional.of("walstream"),
                Optional.of("REDIS_PASSWORD"), "cdc.{schema}.{table}", "zstd", Duration.ofSeconds(30),
                delivery(4, ConfigLoader.NETWORK_SINK_MAX_BATCH_SIZE, RetryPolicy.NONE, Optional.empty())));
        assertThat(config.insecureTransports()).isEmpty();
    }

    @Test
    void rejectsAKafkaSinkThatCouldNotWork() {
        String kafka = "type: kafka\n    bootstrapServers: [localhost:9092]";

        assertInvalid(MINIMAL.replace("type: stdout", "type: kafka"), "sinks[0].bootstrapServers");
        assertInvalid(MINIMAL.replace("type: stdout", "type: kafka\n    bootstrapServers: [kafka]"),
                "sinks[0]: A broker is host:port");
        assertInvalid(MINIMAL.replace("type: stdout", kafka + "\n    topic: cdc/{table}"), "sinks[0]: The topic");
        assertInvalid(MINIMAL.replace("type: stdout", kafka + "\n    compression: brotli"), "compression must be one of");
        assertInvalid(MINIMAL.replace("type: stdout", kafka + "\n    sasl: { mechanism: GSSAPI, user: u,"
                + " passwordEnv: REDIS_PASSWORD }"), "SASL mechanism must be one of");
        assertInvalid(MINIMAL.replace("type: stdout", kafka + "\n    sasl: { mechanism: PLAIN, user: u,"
                + " passwordEnv: MISSING }"), "sinks[0].sasl.passwordEnv: set the environment variable MISSING");
        assertInvalid(MINIMAL.replace("type: stdout", kafka + "\n    url: x"), "sinks[0].url");
    }

    @Test
    void warnsAboutAKafkaSinkThatCrossesTheNetworkWithoutTls() {
        String remote = MINIMAL.replace("type: stdout", "type: kafka\n    bootstrapServers: [kafka.example.com:9092]"
                + "\n    sasl: { mechanism: PLAIN, user: u, passwordEnv: REDIS_PASSWORD }");

        assertThat(parse(remote).insecureTransports()).singleElement().asString()
                .contains("sink console", "kafka.example.com:9092", "the events and the password", "tls: true");
        assertThat(parse(remote.replace("    sasl:", "    tls: true\n    sasl:")).insecureTransports()).isEmpty();
        // A loopback bootstrap server may name brokers elsewhere.
        assertThat(parse(remote.replace("kafka.example.com:9092", "'[::1]:9092'")).insecureTransports()).hasSize(1);
        assertInvalid(remote + "requireTls: true\n", "requireTls: is on, but sink console");
    }

    // With the default queue capacity and group limit.
    private static SinkSettings.Delivery delivery(int partitions, int maxBatchSize, RetryPolicy retry,
            Optional<Path> deadLetterPath) {
        return new SinkSettings.Delivery(partitions, maxBatchSize, retry, deadLetterPath,
                SinkConfig.DEFAULT_QUEUE_CAPACITY, SinkConfig.DEFAULT_MAX_GROUP_EVENTS);
    }

    private static WalStreamConfig parse(String yaml) {
        return ConfigLoader.parse(yaml, ENVIRONMENT::get, DIRECTORY);
    }

    private static void assertInvalid(String yaml, String message) {
        assertThatThrownBy(() -> parse(yaml)).isInstanceOf(ConfigException.class).hasMessageContaining(message);
    }
}
