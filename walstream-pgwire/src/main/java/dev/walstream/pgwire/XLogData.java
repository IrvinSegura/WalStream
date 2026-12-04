package dev.walstream.pgwire;

import java.util.Objects;

/**
 * One {@code XLogData} message of the replication stream: a chunk of WAL, or for a logical slot
 * one message of the output plugin.
 *
 * @param walStart the WAL position of the data ({@code 0} for messages not tied to a WAL record)
 * @param walEnd the end of the WAL the server has, when it sent this
 * @param sendTime when the server sent it, in microseconds since 2000-01-01 UTC
 * @param data the output plugin's message; owned by the receiver, not copied
 */
public record XLogData(long walStart, long walEnd, long sendTime, byte[] data) {

    public XLogData {
        Objects.requireNonNull(data, "data");
    }
}
