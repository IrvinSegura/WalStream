package dev.walstream.server.config;

import java.io.Serial;

/** The configuration file is missing, unreadable or invalid; the message says where and why. */
public final class ConfigException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    public ConfigException(String message) {
        super(message);
    }

    public ConfigException(String message, Throwable cause) {
        super(message, cause);
    }
}
