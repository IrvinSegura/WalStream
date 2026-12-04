package dev.walstream.pgoutput;

/**
 * The bytes are not a valid {@code pgoutput} protocol 1 message: truncated, with an unknown
 * marker, or with bytes left over.
 *
 * <p>A conforming server never sends such a message, so this means a bug in the decoder or a
 * protocol version WalStream does not support. Skipping the message would lose a change, so the
 * stream must stop.
 */
public final class ProtocolException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ProtocolException(String message) {
        super(message);
    }

    public ProtocolException(String message, Throwable cause) {
        super(message, cause);
    }
}
