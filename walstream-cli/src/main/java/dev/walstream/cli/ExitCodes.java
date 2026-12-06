package dev.walstream.cli;

/** Process exit codes of the {@code walstream} command. */
final class ExitCodes {

    static final int OK = 0;
    /**
     * The database is reachable but not set up as needed, a database call failed, a sink, file or
     * port could not be opened, or a sink failed and stopped the stream.
     */
    static final int SETUP_ERROR = 1;
    /** Invalid options or arguments, for which picocli prints the usage, or an invalid configuration file. */
    static final int USAGE = 2;
    /** The output was closed (for example {@code dump | head}), so streaming stopped. */
    static final int OUTPUT_CLOSED = 3;
    /** An unexpected error: a bug, reported with its stack trace. */
    static final int INTERNAL_ERROR = 4;

    private ExitCodes() {}
}
