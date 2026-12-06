package dev.walstream.server.config;

import dev.walstream.core.Lsn;
import dev.walstream.core.schema.TableId;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.pipeline.Masking;
import dev.walstream.postgres.ReplicationClient;
import dev.walstream.postgres.SourceConfig;
import dev.walstream.sinks.RetryPolicy;
import dev.walstream.sinks.SinkConfig;
import dev.walstream.sinks.jdbc.JdbcSink;
import dev.walstream.sinks.kafka.KafkaSink;
import dev.walstream.sinks.redis.RedisStreamSink;
import dev.walstream.sinks.webhook.HmacSigner;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * Reads {@code walstream.yml} into a {@link WalStreamConfig}, checking everything that can be
 * checked without connecting anywhere: every key is known, every value valid, every secret set in
 * the environment. Relative paths are relative to the file's directory.
 *
 * <p>Secrets are never written in the file: it names the environment variables that hold them
 * ({@code passwordEnv}, {@code secretEnv}, {@code maskKeyEnv}, {@code tokenEnv}).
 */
public final class ConfigLoader {

    /** A configuration larger than this is surely not one. */
    static final long MAX_FILE_BYTES = 1024 * 1024;

    static final String DEFAULT_MASK_KEY_ENV = Masking.DEFAULT_KEY_ENV;
    static final Duration DEFAULT_SINK_TIMEOUT = Duration.ofSeconds(10);
    // A network sink's timeout covers one call: a transaction of millions of rows in one call
    // would never fit, and would fail again on every restart.
    static final int NETWORK_SINK_MAX_BATCH_SIZE = 500;
    // A jdbc sink without retries would dead-letter a batch over a one-second network blip, and
    // the next delivery would move its offset past it: its destination would never get it.
    static final RetryPolicy JDBC_SINK_RETRY = new RetryPolicy(10, Duration.ofSeconds(1), Duration.ofMinutes(1));
    private static final int MAX_RETRY_ATTEMPTS = 1000;
    private static final int MAX_QUEUE_CAPACITY = 100_000;
    private static final int MAX_PORT = 65_535;

    private static final YAMLMapper YAML = YAMLMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();

    private final Function<String, String> environment;
    private final Path directory;

    private ConfigLoader(Function<String, String> environment, Path directory) {
        this.environment = environment;
        this.directory = directory;
    }

    /**
     * Reads and checks the configuration in {@code file}.
     *
     * @param environment looks up environment variables; {@code System::getenv} outside tests
     * @throws ConfigException naming the file, the path of the bad value and what is wrong with it
     */
    public static WalStreamConfig load(Path file, Function<String, String> environment) {
        String text = read(file);
        Path directory = file.toAbsolutePath().getParent();
        try {
            return parse(text, environment, directory);
        } catch (ConfigException e) {
            throw new ConfigException(file + ": " + e.getMessage(), e);
        }
    }

    /** Reads and checks a configuration given as text; relative paths resolve against {@code directory}. */
    static WalStreamConfig parse(String text, Function<String, String> environment, Path directory) {
        JsonNode tree;
        try {
            tree = YAML.readTree(text);
        } catch (JacksonException e) {
            throw new ConfigException("invalid YAML: " + e.getOriginalMessage());
        }
        ConfigNode root = ConfigNode.root(tree).allowOnly("source", "pipeline", "sinks", "admin", "highAvailability",
                "requireTls");
        return new ConfigLoader(environment, directory).config(root);
    }

    private static String read(Path file) {
        try {
            if (!Files.isRegularFile(file)) {
                throw new ConfigException(file + ": no such file");
            }
            if (Files.size(file) > MAX_FILE_BYTES) {
                throw new ConfigException(file + ": larger than " + MAX_FILE_BYTES + " bytes");
            }
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new ConfigException(file + ": cannot read it: " + e.getMessage(), e);
        }
    }

    private WalStreamConfig config(ConfigNode root) {
        ConfigNode source = root.mapping("source")
                .allowOnly(Map.of("queueCapacity", "moved to each sink: sinks[].queueCapacity"),
                        "jdbcUrl", "user", "passwordEnv", "slot", "publication", "snapshot", "snapshotReaders", "snapshotProgressFile", "heartbeat",
                        "maxTransactionBytes", "streamInProgress", "replicationClient");
        Optional<ConfigNode> pipeline = root.optionalMapping("pipeline");
        EventTransformer transformer = pipeline.map(this::transformer).orElse(EventTransformer.NONE);
        boolean int8AsString = pipeline.map(node -> node.bool("int8AsString", false)).orElse(false);
        SourceConfig sourceConfig = sourceConfig(source);
        List<SinkSettings> sinks = sinks(root);
        List<String> insecure = TransportSecurity.problems(sourceConfig, sinks);
        if (root.bool("requireTls", false) && !insecure.isEmpty()) {
            throw root.error("requireTls", "is on, but " + String.join("; ", insecure));
        }
        return new WalStreamConfig(sourceConfig, captureOptions(source).withInt8AsString(int8AsString),
                transformer, sinks, checkToken(admin(root.optionalMapping("admin")), root.optionalMapping("admin")),
                highAvailability(root.optionalMapping("highAvailability")), insecure);
    }

    private SourceConfig sourceConfig(ConfigNode source) {
        String password = secret(source, "passwordEnv", SourceConfig.DEFAULT_PASSWORD_ENV);
        ReplicationClient client;
        try {
            client = ReplicationClient.fromConfigName(
                    source.string("replicationClient", ReplicationClient.PGJDBC.configName()));
        } catch (IllegalArgumentException e) {
            throw source.error("replicationClient", e.getMessage());
        }
        try {
            return new SourceConfig(source.string("jdbcUrl"), source.string("user", SourceConfig.DEFAULT_USER), password,
                    source.string("slot", SourceConfig.DEFAULT_SLOT),
                    source.string("publication", SourceConfig.DEFAULT_PUBLICATION), client);
        } catch (IllegalArgumentException e) {
            throw source.error(e.getMessage());
        }
    }

    private CaptureOptions captureOptions(ConfigNode source) {
        String snapshot = source.string("snapshot", "never");
        boolean initialSnapshot = switch (snapshot) {
            case "initial", "incremental" -> true;
            case "never" -> false;
            default -> throw source.error("snapshot", "must be initial, incremental or never");
        };
        boolean incrementalSnapshot = snapshot.equals("incremental");
        Optional<Path> progressFile = source.optionalString("snapshotProgressFile")
                .map(ignored -> path(source, "snapshotProgressFile"));
        if (incrementalSnapshot && progressFile.isEmpty()) {
            throw source.error("snapshot", "incremental needs source.snapshotProgressFile, to resume from");
        }
        Optional<ConfigNode> heartbeat = source.optionalMapping("heartbeat")
                .map(node -> node.allowOnly(Map.of("timeout", "renamed silenceTimeout"), "interval", "silenceTimeout"));
        Duration heartbeatInterval = heartbeat
                .map(node -> node.duration("interval", CaptureOptions.DEFAULT_HEARTBEAT_INTERVAL))
                .orElse(CaptureOptions.DEFAULT_HEARTBEAT_INTERVAL);
        if (!heartbeatInterval.isZero() && (heartbeatInterval.compareTo(CaptureOptions.MIN_HEARTBEAT_INTERVAL) < 0
                || heartbeatInterval.compareTo(CaptureOptions.MAX_HEARTBEAT_INTERVAL) > 0)) {
            throw source.error("heartbeat", "the interval must be 0s (no heartbeats) or from "
                    + CaptureOptions.MIN_HEARTBEAT_INTERVAL.toSeconds() + "s to "
                    + CaptureOptions.MAX_HEARTBEAT_INTERVAL.toHours() + "h");
        }
        Duration defaultTimeout = CaptureOptions.defaultSilenceTimeout(heartbeatInterval);
        Duration silenceTimeout = heartbeat
                .map(node -> node.duration("silenceTimeout", defaultTimeout))
                .orElse(defaultTimeout);
        long maxTransactionBytes = source.number("maxTransactionBytes", CaptureOptions.DEFAULT_MAX_TRANSACTION_BYTES,
                0, Long.MAX_VALUE);
        // `run` always confirms: it is how the slot advances and a restart resumes.
        CaptureOptions options;
        try {
            options = CaptureOptions.of(Lsn.ZERO, true, 0).withHeartbeat(heartbeatInterval, silenceTimeout);
        } catch (IllegalArgumentException e) {
            throw source.error("heartbeat", e.getMessage());
        }
        int snapshotReaders = (int) source.number("snapshotReaders", 1, 1, CaptureOptions.MAX_SNAPSHOT_READERS);
        return options.toBuilder()
                .initialSnapshot(initialSnapshot)
                .incrementalSnapshot(incrementalSnapshot)
                .snapshotProgressFile(progressFile)
                .maxTransactionBytes(maxTransactionBytes)
                .snapshotReaders(snapshotReaders)
                .streamInProgress(source.bool("streamInProgress", false))
                .build();
    }

    private EventTransformer transformer(ConfigNode pipeline) {
        pipeline.allowOnly("excludeTables", "excludeColumns", "masking", "maskKeyEnv", "renameTables",
                "renameColumns", "int8AsString");
        try {
            return transformerRules(pipeline);
        } catch (IllegalArgumentException e) {
            throw pipeline.error(e.getMessage());
        }
    }

    // The builder rejects contradictory rules, either as they are added or when built.
    private EventTransformer transformerRules(ConfigNode pipeline) {
        EventTransformer.Builder builder = EventTransformer.builder();
        for (String table : pipeline.optionalStrings("excludeTables")) {
            builder.excludeTable(table(pipeline, "excludeTables", table));
        }
        for (ConfigNode rule : pipeline.mappings("excludeColumns")) {
            rule.allowOnly("table", "columns");
            builder.excludeColumns(table(rule, "table", rule.string("table")), rule.strings("columns"));
        }
        // One hash strategy for every rule, made only if a rule names it: it needs the key.
        Masking[] hash = new Masking[1];
        for (ConfigNode rule : pipeline.mappings("masking")) {
            rule.allowOnly("table", "columns", "strategy");
            Masking masking;
            try {
                masking = Masking.byName(rule.string("strategy", Masking.HASH),
                        () -> hash[0] != null ? hash[0] : (hash[0] = hashMasking(pipeline)));
            } catch (IllegalArgumentException e) {
                throw rule.error("strategy", "must be " + Masking.HASH + " or " + Masking.REDACT);
            }
            builder.maskColumns(table(rule, "table", rule.string("table")), rule.strings("columns"), masking);
        }
        for (ConfigNode rule : pipeline.mappings("renameTables")) {
            rule.allowOnly("from", "to");
            builder.renameTable(table(rule, "from", rule.string("from")), table(rule, "to", rule.string("to")));
        }
        for (ConfigNode rule : pipeline.mappings("renameColumns")) {
            rule.allowOnly("table", "from", "to");
            builder.renameColumn(table(rule, "table", rule.string("table")), rule.string("from"), rule.string("to"));
        }
        return builder.build();
    }

    private Masking hashMasking(ConfigNode pipeline) {
        byte[] key = secret(pipeline, "maskKeyEnv", DEFAULT_MASK_KEY_ENV).getBytes(StandardCharsets.UTF_8);
        try {
            return Masking.hmacSha256(key);
        } catch (IllegalArgumentException e) {
            throw pipeline.error("maskKeyEnv", e.getMessage());
        }
    }

    private List<SinkSettings> sinks(ConfigNode root) {
        List<ConfigNode> nodes = root.mappings("sinks");
        if (nodes.isEmpty()) {
            throw root.error("sinks", "list at least one sink");
        }
        Set<String> names = new HashSet<>();
        List<SinkSettings> sinks = new ArrayList<>();
        for (ConfigNode node : nodes) {
            String name = node.string("name");
            if (!SinkConfig.isValidName(name)) {
                throw node.error("name", "use 1 to 64 letters, digits, '_', '.' or '-', starting with a letter"
                        + " or digit");
            }
            if (!names.add(name)) {
                throw node.error("name", "another sink is already named " + name);
            }
            sinks.add(sink(node, name));
        }
        return sinks;
    }

    private SinkSettings sink(ConfigNode node, String name) {
        String type = node.string("type");
        List<String> delivery = List.of("name", "type", "partitions", "maxBatchSize", "retry", "deadLetter",
                "queueCapacity", "maxGroupEvents");
        return switch (type) {
            case "stdout" -> {
                // One writer, in commit order: there is nothing to partition, retry or dead-letter,
                // and a closed output must stop the stream rather than fill a dead letter queue.
                node.allowOnly("name", "type", "queueCapacity", "maxGroupEvents");
                yield new SinkSettings.Stdout(name, delivery(node, 0));
            }
            case "file" -> {
                node.allowOnly(keys(delivery, "path"));
                yield new SinkSettings.JsonLinesFile(name, path(node, "path"), delivery(node, 0));
            }
            case "webhook" -> webhook(node.allowOnly(keys(delivery, "url", "secretEnv", "timeout")), name);
            case "redis-stream" -> redisStream(
                    node.allowOnly(Map.of("uri", "renamed url, as for webhooks"),
                            keys(delivery, "url", "passwordEnv", "stream", "maxLength", "timeout")), name);
            // No maxBatchSize: each source transaction is one destination transaction.
            case "jdbc" -> jdbc(node.allowOnly(keys(delivery.stream().filter(key -> !key.equals("maxBatchSize"))
                    .toList(), "url", "user", "passwordEnv", "eventsTable", "offsetsTable", "timeout")), name);
            case "kafka" -> kafka(node.allowOnly(keys(delivery, "bootstrapServers", "tls", "caFile", "sasl", "topic",
                    "compression", "timeout")), name);
            default -> throw node.error("type", "unknown sink type '" + type
                    + "'; use stdout, file, webhook, redis-stream, jdbc or kafka");
        };
    }

    private SinkSettings.Webhook webhook(ConfigNode node, String name) {
        String secretEnv = node.string("secretEnv");
        byte[] secret = secret(node, "secretEnv", secretEnv).getBytes(StandardCharsets.UTF_8);
        if (secret.length < HmacSigner.MIN_SECRET_BYTES) {
            throw node.error("secretEnv", "the secret in " + secretEnv + " needs at least "
                    + HmacSigner.MIN_SECRET_BYTES + " bytes");
        }
        return new SinkSettings.Webhook(name, uri(node, "url"), secretEnv,
                positive(node, "timeout", DEFAULT_SINK_TIMEOUT), delivery(node, NETWORK_SINK_MAX_BATCH_SIZE));
    }

    private SinkSettings.RedisStream redisStream(ConfigNode node, String name) {
        Optional<String> passwordEnv = node.optionalString("passwordEnv");
        passwordEnv.ifPresent(variable -> secret(node, "passwordEnv", variable));
        return new SinkSettings.RedisStream(name, uri(node, "url"), passwordEnv,
                node.string("stream", RedisStreamSink.DEFAULT_STREAM_KEY), node.number("maxLength", 0, 0, Long.MAX_VALUE),
                positive(node, "timeout", DEFAULT_SINK_TIMEOUT), delivery(node, NETWORK_SINK_MAX_BATCH_SIZE));
    }

    private SinkSettings.Jdbc jdbc(ConfigNode node, String name) {
        String url = node.string("url");
        try {
            JdbcSink.requireUsableUrl(url);
        } catch (IllegalArgumentException e) {
            throw node.error("url", e.getMessage());
        }
        Optional<String> passwordEnv = node.optionalString("passwordEnv");
        passwordEnv.ifPresent(variable -> secret(node, "passwordEnv", variable));
        SinkSettings.Delivery delivery = delivery(node, 0, JDBC_SINK_RETRY);
        if (delivery.partitions() != 1) {
            throw node.error("partitions", "a jdbc sink skips what it already holds by offset, so it needs the"
                    + " events in commit order: 1 partition");
        }
        TableId events = table(node, "eventsTable",
                node.string("eventsTable", JdbcSink.DEFAULT_EVENTS_TABLE.toString()));
        TableId offsets = table(node, "offsetsTable",
                node.string("offsetsTable", JdbcSink.DEFAULT_OFFSETS_TABLE.toString()));
        if (events.equals(offsets)) {
            throw node.error("offsetsTable", "must differ from eventsTable");
        }
        return new SinkSettings.Jdbc(name, url, node.optionalString("user"), passwordEnv, events, offsets,
                positive(node, "timeout", DEFAULT_SINK_TIMEOUT), delivery);
    }

    private SinkSettings.Kafka kafka(ConfigNode node, String name) {
        List<String> servers = node.strings("bootstrapServers");
        boolean tls = node.bool("tls", false);
        Optional<Path> caFile = node.optionalString("caFile").map(ignored -> path(node, "caFile"));
        Optional<ConfigNode> sasl = node.optionalMapping("sasl")
                .map(settings -> settings.allowOnly("mechanism", "user", "passwordEnv"));
        Optional<String> mechanism = sasl.map(settings -> settings.string("mechanism"));
        Optional<String> user = sasl.map(settings -> settings.string("user"));
        Optional<String> passwordEnv = sasl.map(settings -> settings.string("passwordEnv"));
        char[] password = sasl.map(settings -> secret(settings, "passwordEnv", settings.string("passwordEnv"))
                .toCharArray()).orElse(null);
        String topic = node.string("topic", KafkaSink.DEFAULT_TOPIC);
        String compression = node.string("compression", KafkaSink.DEFAULT_COMPRESSION);
        Duration timeout = positive(node, "timeout", DEFAULT_SINK_TIMEOUT);
        try {
            KafkaSink.requireUsable(name, new KafkaSink.Connection(servers, tls, caFile, mechanism, user, password),
                    topic, compression, timeout);
        } catch (IllegalArgumentException e) {
            throw node.error(e.getMessage());
        }
        return new SinkSettings.Kafka(name, servers, tls, caFile, mechanism, user, passwordEnv, topic, compression,
                timeout, delivery(node, NETWORK_SINK_MAX_BATCH_SIZE));
    }

    // maxBatchSize defaults to defaultMaxBatchSize; 0 delivers each transaction in one call.
    private SinkSettings.Delivery delivery(ConfigNode node, int defaultMaxBatchSize) {
        return delivery(node, defaultMaxBatchSize, RetryPolicy.NONE);
    }

    private SinkSettings.Delivery delivery(ConfigNode node, int defaultMaxBatchSize, RetryPolicy defaultRetry) {
        RetryPolicy retry = node.optionalMapping("retry").map(ConfigLoader::retryPolicy).orElse(defaultRetry);
        Optional<Path> deadLetter = node.optionalMapping("deadLetter")
                .map(dlq -> path(dlq.allowOnly("path"), "path"));
        return new SinkSettings.Delivery(node.integer("partitions", 1, 1, SinkConfig.MAX_PARTITIONS),
                node.integer("maxBatchSize", defaultMaxBatchSize, 0, Integer.MAX_VALUE), retry, deadLetter,
                node.integer("queueCapacity", SinkConfig.DEFAULT_QUEUE_CAPACITY, 1, MAX_QUEUE_CAPACITY),
                node.integer("maxGroupEvents", SinkConfig.DEFAULT_MAX_GROUP_EVENTS, 1, Integer.MAX_VALUE));
    }

    private static RetryPolicy retryPolicy(ConfigNode retry) {
        retry.allowOnly("maxAttempts", "initialDelay", "maxDelay");
        try {
            return new RetryPolicy(retry.integer("maxAttempts", 5, 1, MAX_RETRY_ATTEMPTS),
                    retry.duration("initialDelay", Duration.ofMillis(200)),
                    retry.duration("maxDelay", Duration.ofSeconds(30)));
        } catch (IllegalArgumentException e) {
            throw retry.error(e.getMessage());
        }
    }

    private static AdminSettings admin(Optional<ConfigNode> admin) {
        if (admin.isEmpty()) {
            return new AdminSettings(true, AdminSettings.DEFAULT_HOST, AdminSettings.DEFAULT_PORT,
                    AdminSettings.DEFAULT_TOKEN_ENV, List.of());
        }
        ConfigNode node = admin.get().allowOnly("enabled", "host", "port", "tokenEnv", "allowedHosts");
        return new AdminSettings(node.bool("enabled", true), node.string("host", AdminSettings.DEFAULT_HOST),
                node.integer("port", AdminSettings.DEFAULT_PORT, 0, MAX_PORT),
                node.string("tokenEnv", AdminSettings.DEFAULT_TOKEN_ENV), node.optionalStrings("allowedHosts"));
    }

    private static HighAvailabilitySettings highAvailability(Optional<ConfigNode> highAvailability) {
        if (highAvailability.isEmpty()) {
            return HighAvailabilitySettings.OFF;
        }
        ConfigNode node = highAvailability.get().allowOnly("enabled", "checkInterval");
        try {
            return new HighAvailabilitySettings(node.bool("enabled", true),
                    node.duration("checkInterval", HighAvailabilitySettings.DEFAULT_CHECK_INTERVAL));
        } catch (IllegalArgumentException e) {
            throw node.error("checkInterval", e.getMessage());
        }
    }

    // The token is optional (without it, pausing is off), but a short or repetitive one is a
    // mistake: nothing slows down whoever tries tokens, so only one too long to guess holds.
    private AdminSettings checkToken(AdminSettings admin, Optional<ConfigNode> node) {
        String token = environment.apply(admin.tokenEnv());
        if (!admin.enabled() || token == null || token.isEmpty()) {
            return admin;
        }
        String problem = null;
        if (token.length() < AdminSettings.MIN_TOKEN_LENGTH) {
            problem = "needs at least " + AdminSettings.MIN_TOKEN_LENGTH + " characters";
        } else if (token.chars().distinct().count() < AdminSettings.MIN_TOKEN_DISTINCT_CHARACTERS) {
            problem = "needs at least " + AdminSettings.MIN_TOKEN_DISTINCT_CHARACTERS + " different characters";
        }
        if (problem != null) {
            String message = "the token in " + admin.tokenEnv() + " " + problem
                    + "; generate one, such as with openssl rand -hex 24";
            throw node.map(settings -> settings.error("tokenEnv", message))
                    .orElseGet(() -> new ConfigException("admin.tokenEnv: " + message));
        }
        return admin;
    }

    // The value of the environment variable named under `key` (or `otherwise`), which must be set.
    private String secret(ConfigNode node, String key, String otherwise) {
        String variable = node.string(key, otherwise);
        String value = environment.apply(variable);
        if (value == null || value.isEmpty()) {
            throw node.error(key, "set the environment variable " + variable);
        }
        return value;
    }

    private Path path(ConfigNode node, String key) {
        try {
            return directory.resolve(node.string(key)).normalize();
        } catch (java.nio.file.InvalidPathException e) {
            throw node.error(key, e.getMessage());
        }
    }

    private static URI uri(ConfigNode node, String key) {
        try {
            return new URI(node.string(key));
        } catch (URISyntaxException e) {
            throw node.error(key, e.getMessage());
        }
    }

    private static Duration positive(ConfigNode node, String key, Duration otherwise) {
        Duration duration = node.duration(key, otherwise);
        if (duration.isZero()) {
            throw node.error(key, "must be more than 0");
        }
        return duration;
    }

    private static TableId table(ConfigNode node, String key, String name) {
        try {
            return TableId.parse(name);
        } catch (IllegalArgumentException e) {
            throw node.error(key, e.getMessage());
        }
    }

    private static String[] keys(List<String> common, String... specific) {
        List<String> all = new ArrayList<>(common);
        all.addAll(List.of(specific));
        return all.toArray(String[]::new);
    }
}
