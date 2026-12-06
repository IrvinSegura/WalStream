package dev.walstream.cli;

import dev.walstream.postgres.SourceConfig;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/** Connection options shared by every command. */
final class ConnectionOptions {

    @Option(names = "--jdbc-url", defaultValue = "${env:WALSTREAM_JDBC_URL}",
            description = "Source database, such as jdbc:postgresql://localhost:5433/pricemonitor"
                    + " (or env WALSTREAM_JDBC_URL).")
    String jdbcUrl;

    @Option(names = "--user", defaultValue = SourceConfig.DEFAULT_USER,
            description = "Role with the REPLICATION attribute. Default: ${DEFAULT-VALUE}")
    String user;

    // The password is only read from the environment, so it stays out of the shell history.
    @Option(names = "--password-env", defaultValue = SourceConfig.DEFAULT_PASSWORD_ENV,
            description = "Environment variable that holds the password. Default: ${DEFAULT-VALUE}")
    String passwordEnv;

    @Option(names = "--slot", defaultValue = SourceConfig.DEFAULT_SLOT,
            description = "Logical replication slot. Default: ${DEFAULT-VALUE}")
    String slot;

    @Option(names = "--publication", defaultValue = SourceConfig.DEFAULT_PUBLICATION,
            description = "Publication with the streamed tables. Default: ${DEFAULT-VALUE}")
    String publication;

    SourceConfig toConfig(CommandSpec spec) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new ParameterException(spec.commandLine(),
                    "Set the source database with --jdbc-url or the environment variable WALSTREAM_JDBC_URL");
        }
        String password = System.getenv(passwordEnv);
        if (password == null || password.isEmpty()) {
            throw new ParameterException(spec.commandLine(),
                    "Set the database password in the environment variable " + passwordEnv);
        }
        try {
            return new SourceConfig(jdbcUrl, user, password, slot, publication);
        } catch (IllegalArgumentException e) {
            throw new ParameterException(spec.commandLine(), e.getMessage(), e);
        }
    }
}
