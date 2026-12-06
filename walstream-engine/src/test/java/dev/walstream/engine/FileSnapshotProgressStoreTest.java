package dev.walstream.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.walstream.core.schema.TableId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileSnapshotProgressStoreTest {

    private static final TableId ITEMS = new TableId("public", "items");
    private static final TableId ODD = new TableId("my schema", "tab le\nwith \"quotes\"");

    @TempDir
    Path directory;

    @Test
    void nothingSavedIsEmpty() throws IOException {
        assertThat(new FileSnapshotProgressStore(directory.resolve("progress")).load()).isEmpty();
    }

    @Test
    void keepsTablesAndKeyAcrossInstances() throws IOException {
        Path file = directory.resolve("state").resolve("progress");
        SnapshotProgress progress = new SnapshotProgress(List.of(ODD, ITEMS),
                Optional.of(Arrays.asList("a b", null, "", "ñ\n")), 512);

        new FileSnapshotProgressStore(file).save(progress);

        assertThat(new FileSnapshotProgressStore(file).load()).contains(progress);
        assertThat(Files.exists(file.resolveSibling("progress.tmp"))).isFalse();
    }

    @Test
    void aSaveReplacesTheLastOneAndClearForgetsIt() throws IOException {
        FileSnapshotProgressStore store = new FileSnapshotProgressStore(directory.resolve("progress"));
        store.save(SnapshotProgress.start(List.of(ITEMS, ODD), 100));
        SnapshotProgress next = SnapshotProgress.start(List.of(ODD), 100);

        store.save(next);
        assertThat(store.load()).contains(next);

        store.clear();
        assertThat(store.load()).isEmpty();
    }

    @Test
    void movesOnTableByTable() {
        SnapshotProgress progress = SnapshotProgress.start(List.of(ITEMS, ODD), 10).after(List.of("7"));

        assertThat(progress.current()).isEqualTo(ITEMS);
        assertThat(progress.next()).contains(SnapshotProgress.start(List.of(ODD), 10));
        assertThat(progress.next().orElseThrow().next()).isEmpty();
    }

    @Test
    void refusesAFileItDidNotWrite() throws IOException {
        Path file = directory.resolve("progress");
        Files.writeString(file, "something else\n", StandardCharsets.US_ASCII);

        assertThatThrownBy(() -> new FileSnapshotProgressStore(file).load())
                .isInstanceOf(IOException.class)
                .hasMessageContaining("delete it to start the snapshots over");
    }
}
