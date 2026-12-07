package dev.walstream.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

class WalStreamCliTest {

    // Never contacted: every case here fails before connecting.
    private static final String URL = "jdbc:postgresql://localhost:1/unused";
    private static final int USAGE_ERROR = 2;

    private final StringWriter out = new StringWriter();
    private final StringWriter err = new StringWriter();

    private int run(String... args) {
        CommandLine cli = WalStreamCli.commandLine();
        cli.setOut(new PrintWriter(out, true));
        cli.setErr(new PrintWriter(err, true));
        return cli.execute(args);
    }

    @Test
    void printsTheVersion() {
        assertThat(run("--version")).isZero();
        assertThat(out.toString()).startsWith("walstream ");
    }

    @Test
    void listsTheCommands() {
        assertThat(run("--help")).isZero();
        assertThat(out.toString()).contains("init", "watch", "dump", "slot");
    }

    @Test
    void needsTheSourceDatabase() {
        // An empty value stands in for an unset WALSTREAM_JDBC_URL, whatever this machine has.
        assertThat(run("slot", "status", "--jdbc-url", "")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("WALSTREAM_JDBC_URL");
    }

    @Test
    void passwordComesOnlyFromTheEnvironment() {
        int code = run("slot", "status", "--jdbc-url", URL, "--password-env", "WALSTREAM_TEST_UNSET_VARIABLE");

        assertThat(code).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("WALSTREAM_TEST_UNSET_VARIABLE");
    }

    @Test
    void rejectsAMalformedStartPosition() {
        assertThat(run("dump", "--jdbc-url", URL, "--start-lsn", "not-an-lsn")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("not-an-lsn");
    }

    @Test
    void rejectsAnUnknownReplicationClient() {
        assertThat(run("watch", "--jdbc-url", URL, "--replication-client", "netty")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("--replication-client", "must be pgjdbc or native");
    }

    @Test
    void rejectsANegativeLimit() {
        assertThat(run("watch", "--jdbc-url", URL, "--limit", "-1")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("--limit must be 0 or more");
    }

    @Test
    void aSnapshotCannotStartAtAnotherPosition() {
        assertThat(run("watch", "--jdbc-url", URL, "--snapshot", "--start-lsn", "0/100")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("--snapshot", "--start-lsn");
    }

    @Test
    void rejectsMalformedTransformOptions() {
        assertThat(run("watch", "--jdbc-url", URL, "--exclude-columns", "public.users")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("Invalid --exclude-columns 'public.users'");

        assertThat(run("watch", "--jdbc-url", URL, "--mask", "public.users:email:shuffle")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("Unknown masking strategy 'shuffle'");

        assertThat(run("watch", "--jdbc-url", URL, "--rename-column", "public.users:email")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("Invalid --rename-column");

        assertThat(run("watch", "--jdbc-url", URL, "--exclude-table", "public.users",
                "--rename-table", "public.users=crm.customers")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("is excluded and has other rules");
    }

    @Test
    void theMaskingKeyComesOnlyFromTheEnvironment() {
        int code = run("watch", "--jdbc-url", URL, "--mask", "public.users:email",
                "--mask-key-env", "WALSTREAM_TEST_UNSET_VARIABLE");

        assertThat(code).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("WALSTREAM_TEST_UNSET_VARIABLE");
    }

    @Test
    void initNeedsTheTables() {
        assertThat(run("init", "--jdbc-url", URL)).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("--tables");
    }

    @Test
    void rejectsAMalformedTable() {
        assertThat(run("init", "--jdbc-url", URL, "--tables", "a.b.c")).isEqualTo(USAGE_ERROR);
        assertThat(err.toString()).contains("a.b.c");
    }

    @Test
    void standardOutputReportsAFailedWrite() {
        // A full disk or a closed pipe: the write fails.
        OutputStream failing = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("No space left on device");
            }
        };
        PrintWriter stdout = WalStreamCli.utf8Writer(failing);

        stdout.println("{}");

        assertThat(stdout.checkError()).isTrue();
    }

    @Test
    void standardOutputIsUtf8() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        PrintWriter stdout = WalStreamCli.utf8Writer(bytes);
        stdout.print("año");
        stdout.flush();

        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEqualTo("año");
    }

    @Test
    void aDatabaseThatCannotBeReachedIsASetupError() {
        // Any variable that is set will do as the password: nothing listens on port 1.
        int code = run("slot", "status", "--jdbc-url", URL, "--password-env", "PATH");

        assertThat(code).isEqualTo(ExitCodes.SETUP_ERROR);
        assertThat(err.toString()).startsWith("error: ").contains("SQLSTATE");
    }

    @Test
    void anUnexpectedFailureIsAnInternalErrorWithItsTrace() {
        CommandLine cli = WalStreamCli.commandLine();
        cli.addSubcommand("boom", new Boom());
        // picocli hands these to the subcommands that exist when they are set, as the real ones do.
        cli.setExecutionExceptionHandler(cli.getExecutionExceptionHandler());
        cli.setExitCodeExceptionMapper(cli.getExitCodeExceptionMapper());
        cli.setOut(new PrintWriter(out, true));
        cli.setErr(new PrintWriter(err, true));

        assertThat(cli.execute("boom")).isEqualTo(ExitCodes.INTERNAL_ERROR);
        assertThat(err.toString()).contains("IllegalStateException", "a bug", "at dev.walstream.cli");
    }

    @CommandLine.Command(name = "boom")
    static final class Boom implements java.util.concurrent.Callable<Integer> {

        @Override
        public Integer call() {
            throw new IllegalStateException("a bug");
        }
    }
}
