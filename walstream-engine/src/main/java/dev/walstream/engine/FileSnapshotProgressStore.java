package dev.walstream.engine;

import dev.walstream.core.schema.TableId;
import dev.walstream.sinks.file.OwnerOnlyFiles;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Keeps {@link SnapshotProgress} in one small text file. A save writes a new file beside it,
 * forces it to disk and moves it over the old one atomically, so the file is always one whole
 * save. The file holds key values, which may be personal data: it is created for its owner only,
 * as the file sink's files are.
 *
 * <pre>{@code
 * walstream-snapshot-progress 1
 * chunkSize 1024
 * table <schema> <name>
 * table <schema> <name>
 * after <value> <value>
 * }</pre>
 *
 * <p>Names and values are Base64 of their UTF-8, prefixed with {@code v}; a SQL {@code NULL} key
 * value is {@code -}. Thread-safe.
 */
public final class FileSnapshotProgressStore implements SnapshotProgressStore {

    private static final String HEADER = "walstream-snapshot-progress 1";
    private static final String NULL = "-";
    private static final String VALUE = "v";

    private final Path path;
    private final Path temporary;

    public FileSnapshotProgressStore(Path path) {
        this.path = Objects.requireNonNull(path, "path").toAbsolutePath();
        this.temporary = this.path.resolveSibling(this.path.getFileName() + ".tmp");
    }

    /** Where the progress is kept. */
    public Path path() {
        return path;
    }

    @Override
    public synchronized Optional<SnapshotProgress> load() throws IOException {
        if (Files.isSymbolicLink(path)) {
            throw new IOException(path + " is a symbolic link; give the real file instead");
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(path, StandardCharsets.US_ASCII);
        } catch (NoSuchFileException e) {
            return Optional.empty();
        }
        try {
            return Optional.of(parse(lines));
        } catch (RuntimeException e) {
            throw new IOException(path + " is not snapshot progress WalStream wrote: " + e.getMessage()
                    + "; delete it to start the snapshots over", e);
        }
    }

    @Override
    public synchronized void save(SnapshotProgress progress) throws IOException {
        Objects.requireNonNull(progress, "progress");
        Path parent = path.getParent();
        if (parent != null && !Files.isDirectory(parent)) {
            Files.createDirectories(parent, OwnerOnlyFiles.directory(parent.getFileSystem()));
        }
        Files.deleteIfExists(temporary);
        byte[] content = format(progress).getBytes(StandardCharsets.US_ASCII);
        try (FileChannel channel = FileChannel.open(temporary,
                Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS),
                OwnerOnlyFiles.file(temporary.getFileSystem()))) {
            ByteBuffer buffer = ByteBuffer.wrap(content);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
        try {
            Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.deleteIfExists(temporary);
            throw new IOException("Cannot replace " + path + " atomically on its file system", e);
        }
    }

    @Override
    public synchronized void clear() throws IOException {
        Files.deleteIfExists(path);
        Files.deleteIfExists(temporary);
    }

    static String format(SnapshotProgress progress) {
        StringBuilder text = new StringBuilder(HEADER).append('\n');
        text.append("chunkSize ").append(progress.chunkSize()).append('\n');
        for (TableId table : progress.tables()) {
            text.append("table ").append(encode(table.schema())).append(' ').append(encode(table.name())).append('\n');
        }
        progress.after().ifPresent(key -> {
            text.append("after");
            for (String value : key) {
                text.append(' ').append(value == null ? NULL : encode(value));
            }
            text.append('\n');
        });
        return text.toString();
    }

    static SnapshotProgress parse(List<String> lines) {
        if (lines.isEmpty() || !lines.getFirst().equals(HEADER)) {
            throw new IllegalArgumentException("it does not start with \"" + HEADER + "\"");
        }
        int chunkSize = 0;
        List<TableId> tables = new ArrayList<>();
        Optional<List<String>> after = Optional.empty();
        for (String line : lines.subList(1, lines.size())) {
            String[] fields = line.split(" ", -1);
            switch (fields[0]) {
                case "chunkSize" -> chunkSize = Integer.parseInt(fields[1]);
                case "table" -> {
                    if (fields.length != 3) {
                        throw new IllegalArgumentException("a table line has a schema and a name");
                    }
                    tables.add(new TableId(decode(fields[1]), decode(fields[2])));
                }
                case "after" -> {
                    List<String> key = new ArrayList<>();
                    for (int i = 1; i < fields.length; i++) {
                        key.add(fields[i].equals(NULL) ? null : decode(fields[i]));
                    }
                    after = Optional.of(key);
                }
                case "" -> { }
                default -> throw new IllegalArgumentException("unknown line \"" + fields[0] + "\"");
            }
        }
        return new SnapshotProgress(tables, after, chunkSize);
    }

    private static String encode(String text) {
        return VALUE + Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String field) {
        if (!field.startsWith(VALUE)) {
            throw new IllegalArgumentException("a value starts with " + VALUE);
        }
        return new String(Base64.getDecoder().decode(field.substring(VALUE.length())), StandardCharsets.UTF_8);
    }
}
