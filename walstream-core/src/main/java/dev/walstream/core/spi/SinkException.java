package dev.walstream.core.spi;

/**
 * A sink could not deliver a batch of events.
 *
 * <p>A <em>retryable</em> failure is one that may go away by itself, such as a timeout or an
 * HTTP 503: the same batch is delivered again after a pause. Any other failure, such as an
 * HTTP 400, would fail the same way every time, so the batch goes straight to the sink's dead
 * letter queue, or stops the stream when there is none. A <em>fatal</em> failure means the sink
 * cannot deliver anything any more, such as a file that may be damaged: it always stops the
 * stream, since dead-lettering every later batch would only move the stream past them. The
 * constructors make a failure that is neither; {@link #retryable(String, Throwable)} and
 * {@link #fatal(String, Throwable)} make the others.
 */
public class SinkException extends Exception {

    private static final long serialVersionUID = 1L;

    private final boolean retryable;
    private final boolean fatal;

    /** A failure that is not retryable. */
    public SinkException(String message) {
        this(message, null, false);
    }

    /** A failure that is not retryable. */
    public SinkException(String message, Throwable cause) {
        this(message, cause, false);
    }

    /**
     * @param cause what caused it; may be null
     * @param retryable whether delivering the same batch again may succeed
     */
    protected SinkException(String message, Throwable cause, boolean retryable) {
        this(message, cause, retryable, false);
    }

    /**
     * @param cause what caused it; may be null
     * @param retryable whether delivering the same batch again may succeed
     * @param fatal whether the sink cannot deliver anything any more
     */
    protected SinkException(String message, Throwable cause, boolean retryable, boolean fatal) {
        super(message, cause);
        this.retryable = retryable;
        this.fatal = fatal;
    }

    /**
     * A failure that may go away by itself, so the batch is delivered again.
     *
     * @param cause what caused it; may be null
     */
    public static SinkException retryable(String message, Throwable cause) {
        return new SinkException(message, cause, true);
    }

    /**
     * A failure after which the sink cannot deliver anything until restarted: the stream stops,
     * without retrying or dead-lettering.
     *
     * @param cause what caused it; may be null
     */
    public static SinkException fatal(String message, Throwable cause) {
        return new SinkException(message, cause, false, true);
    }

    /** Whether delivering the same batch again may succeed. */
    public boolean retryable() {
        return retryable;
    }

    /** Whether the sink cannot deliver anything any more, so the stream must stop. */
    public boolean fatal() {
        return fatal;
    }
}
