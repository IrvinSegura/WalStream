package dev.walstream.pgwire;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

/**
 * The exceptions of this package. Every failure is an {@link SQLException} with a SQLSTATE, as
 * pgjdbc's are, so callers can sort them the same way whichever client they use.
 */
final class Failures {

    /** SQLSTATE sqlclient_unable_to_establish_sqlconnection: the next server may be tried. */
    static final String UNABLE_TO_CONNECT = "08001";
    /** SQLSTATE connection_failure: an established connection broke. */
    static final String CONNECTION_FAILURE = "08006";
    /** SQLSTATE protocol_violation. */
    static final String PROTOCOL_VIOLATION = "08P01";
    /** SQLSTATE invalid_authorization_specification. */
    static final String INVALID_AUTHORIZATION = "28000";

    private Failures() {}

    static SQLException unableToConnect(String message, Throwable cause) {
        return new SQLException(message, UNABLE_TO_CONNECT, cause);
    }

    static SQLException connectionFailure(String message, Throwable cause) {
        return new SQLException(message, CONNECTION_FAILURE, cause);
    }

    static SQLException protocol(String what) {
        return new SQLException("Unexpected message from the server: " + what, PROTOCOL_VIOLATION);
    }

    static SQLException authentication(String message) {
        return new SQLException(message, INVALID_AUTHORIZATION);
    }

    /**
     * The exception an {@code ErrorResponse} body describes: its message, detail and hint, and its
     * SQLSTATE.
     */
    static SQLException serverError(byte[] body) throws SQLException {
        Map<Character, String> fields = new HashMap<>();
        ByteBuffer buffer = ByteBuffer.wrap(body);
        while (buffer.hasRemaining()) {
            byte code = buffer.get();
            if (code == 0) {
                break;
            }
            fields.put((char) code, BackendMessage.cString(buffer));
        }
        StringBuilder message = new StringBuilder(fields.getOrDefault('V', fields.getOrDefault('S', "ERROR")))
                .append(": ").append(fields.getOrDefault('M', "(no message)"));
        if (fields.containsKey('D')) {
            message.append("\n  Detail: ").append(fields.get('D'));
        }
        if (fields.containsKey('H')) {
            message.append("\n  Hint: ").append(fields.get('H'));
        }
        return new SQLException(message.toString(), fields.get('C'));
    }
}
