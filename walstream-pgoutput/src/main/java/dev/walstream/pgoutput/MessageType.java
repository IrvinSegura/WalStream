package dev.walstream.pgoutput;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/** The {@code pgoutput} message types, by the byte each message starts with. */
public enum MessageType {
    BEGIN('B', "Begin"),
    COMMIT('C', "Commit"),
    ORIGIN('O', "Origin"),
    RELATION('R', "Relation"),
    TYPE('Y', "Type"),
    INSERT('I', "Insert"),
    UPDATE('U', "Update"),
    DELETE('D', "Delete"),
    TRUNCATE('T', "Truncate"),
    MESSAGE('M', "Message"),
    /** Protocol 2: the start of a block of an in-progress transaction. */
    STREAM_START('S', "StreamStart"),
    /** Protocol 2: the end of that block. */
    STREAM_STOP('E', "StreamStop"),
    /** Protocol 2: an in-progress transaction committed. */
    STREAM_COMMIT('c', "StreamCommit"),
    /** Protocol 2: an in-progress transaction, or one of its subtransactions, aborted. */
    STREAM_ABORT('A', "StreamAbort");

    private static final Map<Character, MessageType> BY_MARKER = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(MessageType::marker, Function.identity()));

    private final char marker;
    private final String displayName;

    MessageType(char marker, String displayName) {
        this.marker = marker;
        this.displayName = displayName;
    }

    /** The byte the message starts with. */
    public char marker() {
        return marker;
    }

    /** The name PostgreSQL's documentation gives the message. */
    public String displayName() {
        return displayName;
    }

    /** The type a message starting with {@code marker} has; empty if none. */
    public static Optional<MessageType> of(char marker) {
        return Optional.ofNullable(BY_MARKER.get(marker));
    }
}
