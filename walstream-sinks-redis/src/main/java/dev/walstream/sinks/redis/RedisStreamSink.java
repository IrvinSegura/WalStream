package dev.walstream.sinks.redis;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.TransactionBatch;
import dev.walstream.core.spi.Sink;
import dev.walstream.core.spi.SinkException;
import dev.walstream.sinks.NameTemplate;
import dev.walstream.sinks.json.ChangeEventJson;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisBusyException;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandInterruptedException;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisLoadingException;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.RedisReadOnlyException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import java.io.StringWriter;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Adds each change event to a Redis stream ({@code XADD}), one stream per table by default.
 *
 * <p>Every entry has four fields: {@code id} (the event id, to drop duplicates by), {@code op},
 * {@code table} ({@code schema.table}) and {@code event} (the whole event, in the
 * {@link ChangeEventJson} format). Entry ids are Redis's own ({@code *}), so after a crash or a
 * retry the same event can be added twice; consumers drop duplicates by the {@code id} field.
 *
 * <p>A batch is added by one Lua script, which Redis runs atomically: either every entry of the
 * batch is added, in order, or none is. The script first checks that every key it writes to is a
 * stream or does not exist, so a key of another type fails the batch before anything is written.
 * A batch that timed out may still have been added; delivering it again then adds the whole batch
 * a second time, after the first copy, never part of it, so the entries of one row stay in commit
 * order even counting duplicates. Being one command, a batch also costs one network write rather
 * than one per entry. While the script runs, Redis serves nothing else: the batch size
 * ({@code maxBatchSize}) bounds how long that is.
 *
 * <p>The stream key is a template with {@code {db}}, {@code {schema}} and {@code {table}}
 * placeholders, such as {@code cdc.{schema}.{table}}. The names filled in keep letters, digits,
 * {@code _}, {@code $} and {@code -}, and percent-encode every other byte of their UTF-8 form
 * ({@code .} as {@code %2E}), so two tables never share a stream by accident: schema {@code a.b}
 * with table {@code c} is not schema {@code a} with table {@code b.c}. A stream can be capped at
 * about a maximum length ({@code MAXLEN ~}), trimming its oldest entries.
 *
 * <p>An entry is delivered once Redis acknowledged it: in its memory, and on its disk only as its
 * own persistence settings ({@code appendfsync}) say. Only a single Redis server, or a cluster
 * whose stream keys all hash to one slot: a script may only touch the keys of one slot.
 *
 * <p>Thread-safe, so it can be partitioned: the partitions share one connection, whose commands
 * are pipelined.
 */
public final class RedisStreamSink implements Sink {

    /** The stream key template used when none is given: one stream per table. */
    public static final String DEFAULT_STREAM_KEY = "walstream.{schema}.{table}";

    // KEYS: the stream of each entry, in order. ARGV[1]: the maximum length, 0 for none; then the
    // four field values of each entry. Loops instead of unpack(), which caps the number of values.
    // Each distinct key is checked once: a batch of one table repeats the same key.
    static final String ADD_BATCH = """
            local checked = {}
            for i = 1, #KEYS do
              local key = KEYS[i]
              if not checked[key] then
                checked[key] = true
                local kind = redis.call('TYPE', key)['ok']
                if kind ~= 'stream' and kind ~= 'none' then
                  return redis.error_reply('WRONGTYPE key ' .. key .. ' holds a ' .. kind .. ', not a stream')
                end
              end
            end
            local maxLength = ARGV[1]
            for i = 1, #KEYS do
              local a = 2 + (i - 1) * 4
              if maxLength ~= '0' then
                redis.call('XADD', KEYS[i], 'MAXLEN', '~', maxLength, '*',
                  'id', ARGV[a], 'op', ARGV[a + 1], 'table', ARGV[a + 2], 'event', ARGV[a + 3])
              else
                redis.call('XADD', KEYS[i], '*',
                  'id', ARGV[a], 'op', ARGV[a + 1], 'table', ARGV[a + 2], 'event', ARGV[a + 3])
              end
            end
            return #KEYS
            """;
    private static final String ADD_BATCH_SHA = sha1(ADD_BATCH);
    private static final int FIELDS_PER_ENTRY = 4;

    private final String name;
    private final NameTemplate streamKey;
    private final long maxLength;
    private final Duration timeout;
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;

    private RedisStreamSink(String name, String streamKey, long maxLength, Duration timeout, RedisClient client,
            StatefulRedisConnection<String, String> connection) {
        this.name = name;
        this.streamKey = streamKeyTemplate(streamKey);
        this.maxLength = maxLength;
        this.timeout = timeout;
        this.client = client;
        this.connection = connection;
    }

    /**
     * Connects to Redis.
     *
     * @param name the sink's name
     * @param uri {@code redis://host:port/db}, or {@code rediss://} for TLS; without credentials
     * @param password the password, or null for none; read from the environment by the caller
     * @param streamKey the stream key template; see the class description
     * @param maxLength trim each stream to about this many entries; 0 never trims
     * @param timeout how long Redis may take to acknowledge a batch
     * @throws IllegalArgumentException if the URI is not a redis URI, carries credentials, or the
     *     template is blank
     * @throws RedisException if Redis cannot be reached
     */
    public static RedisStreamSink connect(String name, URI uri, char[] password, String streamKey, long maxLength,
            Duration timeout) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(uri, "uri");
        Objects.requireNonNull(streamKey, "streamKey");
        Objects.requireNonNull(timeout, "timeout");
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!(scheme.equals("redis") || scheme.equals("rediss")) || uri.getHost() == null) {
            throw new IllegalArgumentException("A Redis URI looks like redis://host:6379/0 or rediss://...");
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("A Redis URI must not carry credentials; pass the password separately");
        }
        if (streamKey.isBlank()) {
            throw new IllegalArgumentException("The stream key must not be blank");
        }
        if (maxLength < 0) {
            throw new IllegalArgumentException("The maximum length must be 0 (no limit) or more, got " + maxLength);
        }
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("The Redis timeout must be positive, got " + timeout);
        }
        RedisURI.Builder redisUri = RedisURI.builder(RedisURI.create(uri)).withTimeout(timeout);
        if (password != null) {
            redisUri.withPassword(password.clone());
        }
        RedisClient client = RedisClient.create(redisUri.build());
        // While disconnected, fail at once instead of buffering without limit: a retry would
        // otherwise queue the batch again, and every copy would be sent on reconnect.
        client.setOptions(ClientOptions.builder()
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .build());
        try {
            return new RedisStreamSink(name, streamKey, maxLength, timeout, client, client.connect());
        } catch (RuntimeException e) {
            client.shutdown();
            throw e;
        }
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Adds every event of {@code batch}, all or none, and waits for Redis to acknowledge them.
     *
     * @throws SinkException retryable for timeouts and connection errors; not retryable when Redis
     *     rejects the batch (a key that is not a stream, say), in which case nothing was added
     * @throws IllegalArgumentException if a {@code json} value is not valid JSON; nothing is sent
     */
    @Override
    public void deliver(TransactionBatch batch) throws SinkException {
        List<ChangeEvent> events = batch.events();
        String[] keys = new String[events.size()];
        String[] values = new String[1 + FIELDS_PER_ENTRY * events.size()];
        values[0] = Long.toString(maxLength);
        // Every event is written before anything is sent, so an invalid one sends nothing.
        for (int i = 0; i < events.size(); i++) {
            ChangeEvent event = events.get(i);
            keys[i] = streamKey.fill(event);
            fields(event, values, 1 + FIELDS_PER_ENTRY * i);
        }
        RedisAsyncCommands<String, String> commands = connection.async();
        try {
            try {
                await(commands.evalsha(ADD_BATCH_SHA, ScriptOutputType.INTEGER, keys, values));
            } catch (RedisNoScriptException e) {
                // Redis restarted or flushed its scripts: EVAL sends the script and caches it again.
                // NOSCRIPT is returned before the script runs, so nothing was added.
                await(commands.eval(ADD_BATCH, ScriptOutputType.INTEGER, keys, values));
            }
        } catch (RedisCommandInterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SinkException("Sink " + name + " was interrupted", e);
        } catch (RedisCommandExecutionException e) {
            String message = "Redis rejected the batch of sink " + name + ": " + e.getMessage();
            // Loading, busy, read-only (a failover), out of memory: these pass by themselves.
            throw isTransient(e) ? SinkException.retryable(message, e) : new SinkException(message, e);
        } catch (RedisException e) {
            throw SinkException.retryable("Sink " + name + " could not reach Redis: " + e.getMessage(), e);
        }
    }

    // Waits for the script's answer; a timeout cancels it on this side (Redis may still run it).
    private void await(RedisFuture<Long> added) throws SinkException {
        if (!LettuceFutures.awaitAll(timeout, added)) {
            added.cancel(true);
            throw SinkException.retryable(
                    "Redis did not acknowledge the batch of sink " + name + " within " + timeout, null);
        }
    }

    /** Closes the connection and releases the client's threads. */
    @Override
    public void close() {
        try {
            connection.close();
        } finally {
            client.shutdown();
        }
    }

    /** The stream key of {@code event}: {@code template} with its placeholders filled. */
    static String streamKey(String template, ChangeEvent event) {
        return streamKeyTemplate(template).fill(event);
    }

    // Percent-encodes every byte but ASCII letters, digits, '_', '$' and '-'.
    private static NameTemplate streamKeyTemplate(String template) {
        return new NameTemplate(template, b -> NameTemplate.isWordCharacter(b) || b == '$' || b == '-', '%');
    }

    /** Whether Redis rejected a command for a reason that passes by itself. */
    static boolean isTransient(RedisCommandExecutionException e) {
        String message = e.getMessage() == null ? "" : e.getMessage();
        return e instanceof RedisLoadingException || e instanceof RedisBusyException
                || e instanceof RedisReadOnlyException || message.startsWith("MASTERDOWN")
                || message.startsWith("OOM") || message.startsWith("TRYAGAIN");
    }

    // The entry's four field values, in the order the script reads them, from values[at] on.
    private static void fields(ChangeEvent event, String[] values, int at) {
        StringWriter json = new StringWriter();
        ChangeEventJson.write(event, json);
        values[at] = event.id().toString();
        values[at + 1] = event.operation().code();
        values[at + 2] = event.source().table().toString();
        values[at + 3] = json.toString();
    }

    // The SHA-1 Redis names a script by, so EVALSHA can be tried before sending the script.
    private static String sha1(String script) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-1").digest(script.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-1", e);
        }
    }
}
