package dev.walstream.it;

import static org.awaitility.Awaitility.await;

import dev.walstream.core.Lsn;
import dev.walstream.postgres.RawMessage;
import dev.walstream.postgres.ReplicationSource;
import dev.walstream.postgres.SourceConfig;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/** Streams a slot on another thread and collects the raw messages until a condition holds. */
final class StreamCollector {

    private static final Duration MAX_WAIT = Duration.ofSeconds(30);
    private static final long STOP_WAIT_SECONDS = 10;

    /** A condition on the messages received so far; it may query the database. */
    @FunctionalInterface
    interface Condition {
        boolean holds(List<RawMessage> received) throws Exception;
    }

    private StreamCollector() {}

    /** Collects from the slot's confirmed position until {@code done} holds. */
    static List<RawMessage> collect(SourceConfig config, Condition done) throws Exception {
        return collect(config, (source, message) -> { }, done);
    }

    /**
     * Collects from the slot's confirmed position, letting {@code onMessage} act on each message
     * (for example confirm it), until {@code done} holds. The stream keeps running while it is
     * checked, so a confirmation has the time to be sent.
     */
    static List<RawMessage> collect(SourceConfig config, BiConsumer<ReplicationSource, RawMessage> onMessage,
            Condition done) throws Exception {
        List<RawMessage> received = new CopyOnWriteArrayList<>();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ReplicationSource source = new ReplicationSource(config)) {
            Future<?> streaming = executor.submit(() -> {
                source.stream(Lsn.ZERO, (message, control) -> {
                    received.add(message);
                    onMessage.accept(source, message);
                });
                return null;
            });
            await().atMost(MAX_WAIT).until(() -> {
                if (streaming.isDone()) {
                    streaming.get(); // Fails fast with the streaming error instead of timing out.
                }
                return done.holds(received);
            });
            source.stop();
            streaming.get(STOP_WAIT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
        return List.copyOf(received);
    }

    /** True once {@code count} transactions committed. */
    static Condition commits(int count) {
        return received -> received.stream().filter(message -> message.type() == 'C').count() >= count;
    }
}
