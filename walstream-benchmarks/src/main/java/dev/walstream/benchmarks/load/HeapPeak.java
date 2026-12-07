package dev.walstream.benchmarks.load;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;

/**
 * The most heap in use while it runs, as JFR sees it: the largest {@code heapUsed} of the
 * {@code jdk.GCHeapSummary} events, which every collection records before and after it runs, so
 * the peak is the heap just before the collection that found it fullest.
 */
final class HeapPeak implements AutoCloseable {

    private final Recording recording = new Recording();

    private HeapPeak() {
        recording.enable("jdk.GCHeapSummary");
        recording.setToDisk(true);
        recording.start();
    }

    /** Starts recording. */
    static HeapPeak start() {
        return new HeapPeak();
    }

    /** Stops recording and returns the peak, in bytes. */
    long stop() throws IOException {
        recording.stop();
        Path file = Files.createTempFile("walstream-heap", ".jfr");
        try {
            recording.dump(file);
            long peak = 0;
            for (RecordedEvent event : RecordingFile.readAllEvents(file)) {
                peak = Math.max(peak, event.getLong("heapUsed"));
            }
            return peak;
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @Override
    public void close() {
        recording.close();
    }
}
