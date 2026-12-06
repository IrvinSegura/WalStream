package dev.walstream.cli;

import dev.walstream.core.Lsn;
import dev.walstream.engine.CaptureOptions;
import dev.walstream.postgres.SourceConfig;
import java.io.PrintWriter;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * What the streaming commands share: the banner, and stopping cleanly on Ctrl+C.
 */
final class StreamLoop {

    // The commands run with the default drain timeout: the engine's own drain, plus time to
    // confirm the last position and close the connection.
    private static final Duration SHUTDOWN_WAIT = CaptureOptions.DEFAULT_DRAIN_TIMEOUT.plusSeconds(2);

    /** Streaming work that blocks until it is stopped. */
    @FunctionalInterface
    interface Streaming {
        void run() throws SQLException, InterruptedException;
    }

    private StreamLoop() {}

    /** Prints which slot is streamed, and from where; {@code note} is added to the sentence. */
    static void printBanner(PrintWriter banner, SourceConfig config, Lsn startLsn, String note) {
        banner.printf("Streaming slot %s (publication %s) from %s%s. Press Ctrl+C to stop.%n",
                config.slot(), config.publication(), startLsn, note);
        banner.flush();
    }

    /**
     * Runs {@code streaming} on the calling thread. On Ctrl+C, calls {@code stop} and gives the
     * streaming a few seconds to finish cleanly before the JVM exits.
     */
    static void untilStopped(Runnable stop, Streaming streaming) throws SQLException, InterruptedException {
        try (ShutdownHook _ = ShutdownHook.install(stop)) {
            streaming.run();
        }
    }

    /**
     * Like {@link #untilStopped(Runnable, Streaming)}, and also closes {@code resources} after the
     * streaming, before letting the JVM exit on Ctrl+C.
     */
    static void untilStopped(Runnable stop, Streaming streaming, AutoCloseable resources) throws Exception {
        // Resources close in reverse order: `resources` first, then the hook lets the JVM exit.
        try (ShutdownHook _ = ShutdownHook.install(stop); resources) {
            streaming.run();
        }
    }

    /**
     * Calls {@code stop} on Ctrl+C, then holds the JVM's exit for a few seconds, until closed:
     * closing it says the streaming finished, and removes it when the JVM is not shutting down.
     */
    private static final class ShutdownHook implements AutoCloseable {

        private final CountDownLatch finished = new CountDownLatch(1);
        private final Thread thread;

        private ShutdownHook(Runnable stop) {
            thread = new Thread(() -> {
                stop.run();
                awaitQuietly(finished);
            }, "walstream-shutdown");
        }

        static ShutdownHook install(Runnable stop) {
            ShutdownHook hook = new ShutdownHook(stop);
            Runtime.getRuntime().addShutdownHook(hook.thread);
            return hook;
        }

        @Override
        public void close() {
            finished.countDown();
            try {
                Runtime.getRuntime().removeShutdownHook(thread);
            } catch (IllegalStateException shuttingDown) {
                // Removing fails while the JVM shuts down (Ctrl+C): the hook is already running.
            }
        }

        private static void awaitQuietly(CountDownLatch latch) {
            try {
                latch.await(SHUTDOWN_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
