package dev.walstream.it;

import dev.walstream.engine.CaptureEngine;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Runs a {@link CaptureEngine} on another thread, so a test can watch it from outside. */
final class EngineRunner {

    private static final long STOP_WAIT_SECONDS = 10;

    private final CaptureEngine engine;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final Future<?> result;

    private EngineRunner(CaptureEngine engine) {
        this.engine = engine;
        this.result = executor.submit(() -> {
            engine.run();
            return null;
        });
    }

    static EngineRunner start(CaptureEngine engine) {
        return new EngineRunner(engine);
    }

    /** True while the engine runs; if it stopped by itself, throws what it threw. */
    boolean running() throws Exception {
        if (result.isDone()) {
            result.get();
            return false;
        }
        return true;
    }

    /** Stops the engine, waits for it, and throws what it threw. */
    void stop() throws Exception {
        try {
            engine.stop();
            result.get(STOP_WAIT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }
}

