package dev.walstream.it;

import static dev.walstream.it.PostgresFixture.POSTGRES;
import static dev.walstream.it.PostgresFixture.PASSWORD_ENV;
import static dev.walstream.it.PostgresFixture.execute;
import static org.assertj.core.api.Assertions.assertThat;

import dev.walstream.cli.WalStreamCli;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import picocli.CommandLine;

/** The {@code walstream} commands end to end, as a user would run them. */
@Timeout(120)
class CliIT {

    private record Run(int exitCode, String out, String err) {}

    private static Run walstream(String slot, String publication, String... args) {
        String[] connection = {
            "--jdbc-url", POSTGRES.getJdbcUrl(),
            "--user", POSTGRES.getUsername(),
            "--password-env", PASSWORD_ENV,
            "--slot", slot,
            "--publication", publication,
        };
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        CommandLine cli = WalStreamCli.commandLine();
        cli.setOut(new PrintWriter(out, true));
        cli.setErr(new PrintWriter(err, true));
        int exitCode = cli.execute(Stream.concat(Stream.of(args), Stream.of(connection)).toArray(String[]::new));
        return new Run(exitCode, out.toString(), err.toString());
    }

    @Test
    void initDumpStatusAndDrop() throws Exception {
        execute("CREATE TABLE cli_items (id int PRIMARY KEY, name text NOT NULL)");

        Run init = walstream("cli_slot", "cli_pub", "init", "--tables", "public.cli_items");
        assertThat(init.exitCode()).as(init.err()).isZero();
        assertThat(init.out()).contains("Created publication cli_pub", "Created slot cli_slot");
        assertThat(init.err()).contains("warning:", "max_slot_wal_keep_size");

        execute("INSERT INTO cli_items VALUES (1, 'keyboard')");
        Run dump = walstream("cli_slot", "cli_pub", "dump", "--limit", "4");
        assertThat(dump.exitCode()).as(dump.err()).isZero();
        assertThat(dump.out()).contains("Begin", "Relation", "Insert", "Commit", "keyboard|");

        Run status = walstream("cli_slot", "cli_pub", "slot", "status");
        assertThat(status.exitCode()).as(status.err()).isZero();
        assertThat(status.out()).contains("cli_slot (logical, pgoutput)", "active         false");

        Run drop = walstream("cli_slot", "cli_pub", "slot", "drop");
        assertThat(drop.exitCode()).as(drop.err()).isZero();
        assertThat(drop.out()).contains("Dropped slot cli_slot");

        Run gone = walstream("cli_slot", "cli_pub", "slot", "status");
        assertThat(gone.exitCode()).isEqualTo(1);
        assertThat(gone.err()).contains("Slot cli_slot does not exist");
    }

    @Test
    void watchPrintsEachChangeAsOneLineOfJson() throws Exception {
        execute("CREATE TABLE cli_watch (id int PRIMARY KEY, name text NOT NULL)");
        Run init = walstream("cli_watch_slot", "cli_watch_pub", "init", "--tables", "cli_watch");
        assertThat(init.exitCode()).as(init.err()).isZero();
        execute("BEGIN; INSERT INTO cli_watch VALUES (1, 'keyboard'), (2, 'mouse'); COMMIT",
                "UPDATE cli_watch SET name = 'trackball' WHERE id = 2",
                "DELETE FROM cli_watch WHERE id = 1");

        // --limit counts transactions: the two inserts, then the update, then the delete.
        Run watch = walstream("cli_watch_slot", "cli_watch_pub", "watch", "--limit", "3");

        assertThat(watch.exitCode()).as(watch.err()).isZero();
        assertThat(watch.err()).contains("Streaming slot cli_watch_slot");
        List<String> lines = watch.out().lines().toList();
        assertThat(lines).hasSize(4).allSatisfy(line -> assertThat(line).startsWith("{\"id\":\"").endsWith("}"));
        String source = "\"source\":{\"database\":\"" + POSTGRES.getDatabaseName()
                + "\",\"schema\":\"public\",\"table\":\"cli_watch\"";
        assertThat(lines.get(0)).matches("\\{\"id\":\"[0-9A-F]+/[0-9A-F]+:0\",\"op\":\"c\".*")
                .contains(source, "\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1,\"name\":\"keyboard\"}");
        assertThat(lines.get(1)).contains(":1\",\"op\":\"c\"", "\"after\":{\"id\":2,\"name\":\"mouse\"}");
        assertThat(lines.get(2)).contains(":0\",\"op\":\"u\"", "\"before\":null,\"after\":{\"id\":2,\"name\":\"trackball\"}");
        assertThat(lines.get(3)).contains("\"op\":\"d\"", "\"before\":{\"id\":1},\"after\":null");
    }

    @Test
    void watchWithConfirmResumesAfterWhatItPrinted() throws Exception {
        execute("CREATE TABLE cli_confirm (id int PRIMARY KEY)");
        Run init = walstream("cli_confirm_slot", "cli_confirm_pub", "init", "--tables", "cli_confirm");
        assertThat(init.exitCode()).as(init.err()).isZero();
        execute("INSERT INTO cli_confirm VALUES (1)", "INSERT INTO cli_confirm VALUES (2)");

        Run first = walstream("cli_confirm_slot", "cli_confirm_pub", "watch", "--limit", "1", "--confirm");
        Run second = walstream("cli_confirm_slot", "cli_confirm_pub", "watch", "--limit", "1", "--confirm");
        execute("INSERT INTO cli_confirm VALUES (3)");
        Run unconfirmed = walstream("cli_confirm_slot", "cli_confirm_pub", "watch", "--limit", "1");
        Run again = walstream("cli_confirm_slot", "cli_confirm_pub", "watch", "--limit", "1");

        assertThat(first.exitCode()).as(first.err()).isZero();
        assertThat(first.err()).contains("confirming what is printed");
        assertThat(first.out().lines()).singleElement().asString().contains("\"after\":{\"id\":1}");
        assertThat(second.out().lines()).singleElement().asString().contains("\"after\":{\"id\":2}");
        // Without --confirm the position stays where the second run left it.
        assertThat(unconfirmed.out().lines()).singleElement().asString().contains("\"after\":{\"id\":3}");
        assertThat(again.out()).isEqualTo(unconfirmed.out());
    }

    @Test
    void initExplainsATableItCannotStream() throws Exception {
        execute("CREATE TABLE cli_no_key (id int)");

        Run init = walstream("cli_refused_slot", "cli_refused_pub", "init", "--tables", "cli_no_key");

        assertThat(init.exitCode()).isEqualTo(1);
        assertThat(init.err()).startsWith("error: ").contains("public.cli_no_key has no primary key");
    }

    @Test
    void dumpExplainsAMissingSlot() {
        Run dump = walstream("cli_missing_slot", "cli_missing_pub", "dump", "--limit", "1");

        assertThat(dump.exitCode()).isEqualTo(1);
        assertThat(dump.err()).contains("walstream init");
    }
}
