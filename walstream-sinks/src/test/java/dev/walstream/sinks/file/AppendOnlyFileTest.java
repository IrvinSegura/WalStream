package dev.walstream.sinks.file;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class AppendOnlyFileTest {

    @TempDir
    Path directory;

    @Test
    void appendsFromManyThreadsLandAsWholeLines() throws Exception {
        Path path = directory.resolve("lines.jsonl");
        int threads = 8;
        int appendsPerThread = 50;
        try (AppendOnlyFile file = AppendOnlyFile.open(path);
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> done = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int thread = t;
                done.add(executor.submit((Callable<Void>) () -> {
                    for (int i = 0; i < appendsPerThread; i++) {
                        file.append(("t" + thread + "-" + i + "\n").getBytes(StandardCharsets.UTF_8));
                    }
                    return null;
                }));
            }
            for (Future<Void> future : done) {
                future.get();
            }
        }

        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(threads * appendsPerThread).doesNotHaveDuplicates()
                .allMatch(line -> line.matches("t\\d-\\d+"));
    }

    @Test
    void aFailedWriteThatIsCutOffLeavesTheFileUsable() throws Exception {
        try (FaultyChannel channel = FaultyChannel.over(directory.resolve("lines.jsonl"));
                AppendOnlyFile file = AppendOnlyFile.over(channel.path, channel)) {
            file.append(bytes("one\n"));
            channel.failWriteAfter = 2;

            int forcesBefore = channel.forces.get();
            assertThatThrownBy(() -> file.append(bytes("two\n"))).isInstanceOf(IOException.class)
                    .isNotInstanceOf(AppendOnlyFile.DamagedFileException.class);
            // The cut is on disk too, in case another append's fsync caught the half line.
            assertThat(channel.forces.get()).isGreaterThan(forcesBefore);

            channel.failWriteAfter = -1;
            file.append(bytes("three\n"));
            assertThat(Files.readString(channel.path)).isEqualTo("one\nthree\n");
        }
    }

    @Test
    void aFailedWriteThatCannotBeCutOffDamagesTheFile() throws Exception {
        try (FaultyChannel channel = FaultyChannel.over(directory.resolve("lines.jsonl"));
                AppendOnlyFile file = AppendOnlyFile.over(channel.path, channel)) {
            file.append(bytes("one\n"));
            channel.failWriteAfter = 2;
            channel.failTruncate = true;

            assertThatThrownBy(() -> file.append(bytes("two\n")))
                    .isInstanceOf(AppendOnlyFile.DamagedFileException.class)
                    .hasMessageContaining("could not be cut off");

            // Even once the disk recovers, nothing more goes after the half-written line.
            channel.failWriteAfter = -1;
            channel.failTruncate = false;
            assertThatThrownBy(() -> file.append(bytes("three\n")))
                    .isInstanceOf(AppendOnlyFile.DamagedFileException.class);
            assertThat(Files.readString(channel.path)).isEqualTo("one\ntw");
        }
    }

    @Test
    void aFailedFsyncDamagesTheFile() throws Exception {
        try (FaultyChannel channel = FaultyChannel.over(directory.resolve("lines.jsonl"));
                AppendOnlyFile file = AppendOnlyFile.over(channel.path, channel)) {
            channel.failForce = true;

            assertThatThrownBy(() -> file.append(bytes("one\n")))
                    .isInstanceOf(AppendOnlyFile.DamagedFileException.class)
                    .hasMessageContaining("Cannot force");

            channel.failForce = false;
            assertThatThrownBy(() -> file.append(bytes("two\n")))
                    .isInstanceOf(AppendOnlyFile.DamagedFileException.class);
        }
    }

    @Test
    void refusesASymbolicLinkInPlaceOfTheFile() throws Exception {
        Path target = Files.writeString(directory.resolve("elsewhere.txt"), "keep\n");
        Path link = directory.resolve("lines.jsonl");
        try {
            Files.createSymbolicLink(link, target);
        } catch (UnsupportedOperationException | FileSystemException notAllowed) {
            // Windows needs a privilege or developer mode to create one.
            assumeTrue(false, "Cannot create symbolic links here: " + notAllowed.getMessage());
        }

        assertThatThrownBy(() -> AppendOnlyFile.open(link)).isInstanceOf(IOException.class)
                .hasMessageContaining("symbolic link");
        assertThat(Files.readString(target)).isEqualTo("keep\n");
    }

    @Test
    void createsTheFileAndItsDirectoryForTheOwnerOnly() throws Exception {
        assumeTrue(directory.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "POSIX permissions only");
        Path path = directory.resolve("dlq/lines.jsonl");

        AppendOnlyFile.open(path).close();

        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(path))).isEqualTo("rw-------");
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(path.getParent())))
                .isEqualTo("rwx------");
    }

    @Test
    void onWindowsCreatesTheFileAndItsDirectoryWithAnAclForTheOwnerOnly() throws Exception {
        assumeTrue(!directory.getFileSystem().supportedFileAttributeViews().contains("posix")
                && directory.getFileSystem().supportedFileAttributeViews().contains("acl"), "ACLs only");
        Path path = directory.resolve("dlq/lines.jsonl");

        AppendOnlyFile.open(path).close();

        for (Path created : List.of(path, path.getParent())) {
            AclFileAttributeView view = Files.getFileAttributeView(created, AclFileAttributeView.class);
            assertThat(view.getAcl()).as("ACL of %s", created).singleElement().satisfies(entry -> {
                assertThat(entry.principal().getName()).endsWithIgnoringCase(System.getProperty("user.name"));
                assertThat(entry.type()).isEqualTo(AclEntryType.ALLOW);
            });
        }
    }

    @Test
    void refusesAnExistingFileOthersCanRead() throws Exception {
        assumeTrue(directory.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "POSIX permissions only");
        Path path = Files.createFile(directory.resolve("lines.jsonl"));
        Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-rw-rw-"));

        assertThatThrownBy(() -> AppendOnlyFile.open(path)).isInstanceOf(IOException.class)
                .hasMessageContaining("rw-rw-rw-");

        Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
        AppendOnlyFile.open(path).close();
    }

    @Test
    void onWindowsRefusesAnExistingFileWhoseAclAllowsOthers() throws Exception {
        assumeTrue(!directory.getFileSystem().supportedFileAttributeViews().contains("posix")
                && directory.getFileSystem().supportedFileAttributeViews().contains("acl"), "ACLs only");
        // Created without attributes, it inherits the directory's entries (SYSTEM, Administrators).
        Path path = Files.createFile(directory.resolve("lines.jsonl"));
        AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class);
        UserPrincipal owner = view.getOwner();
        assumeTrue(view.getAcl().stream().anyMatch(entry -> !entry.principal().equals(owner)),
                "The temporary directory passes on no other entries");

        assertThatThrownBy(() -> AppendOnlyFile.open(path)).isInstanceOf(IOException.class)
                .hasMessageContaining("can also be used by");

        view.setAcl(view.getAcl().stream().filter(entry -> entry.principal().equals(owner)).toList());
        AppendOnlyFile.open(path).close();
    }

    @Test
    void onWindowsAFileThatPassesKeepsASingleEntryAndCannotBeRenamedWhileOpen() throws Exception {
        assumeTrue(!directory.getFileSystem().supportedFileAttributeViews().contains("posix")
                && directory.getFileSystem().supportedFileAttributeViews().contains("acl"), "ACLs only");
        Path path = directory.resolve("lines.jsonl");
        AppendOnlyFile.open(path).close();
        AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class);
        UserPrincipal self = view.getOwner();
        AclEntry entry = view.getAcl().getFirst();
        view.setAcl(List.of(entry, AclEntry.newBuilder(entry).setPermissions(AclEntryPermission.READ_DATA).build()));

        try (AppendOnlyFile _ = AppendOnlyFile.open(path)) {
            assertThatThrownBy(() -> Files.move(path, directory.resolve("moved.jsonl")))
                    .isInstanceOf(FileSystemException.class);
        }

        assertThat(view.getAcl()).singleElement().satisfies(only -> {
            assertThat(only.type()).isEqualTo(AclEntryType.ALLOW);
            assertThat(only.principal()).isEqualTo(self);
        });
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** A real file channel that fails on request: writes partway, truncates, or forces. */
    private static final class FaultyChannel extends FileChannel {

        final Path path;
        private final FileChannel delegate;
        // Bytes a write gets through before failing; -1 never fails.
        volatile int failWriteAfter = -1;
        volatile boolean failTruncate;
        volatile boolean failForce;
        final AtomicInteger forces = new AtomicInteger();

        private FaultyChannel(Path path, FileChannel delegate) {
            this.path = path;
            this.delegate = delegate;
        }

        static FaultyChannel over(Path path) throws IOException {
            return new FaultyChannel(path, FileChannel.open(path, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE));
        }

        @Override
        public int write(ByteBuffer source) throws IOException {
            int limit = failWriteAfter;
            if (limit < 0) {
                return delegate.write(source);
            }
            ByteBuffer part = source.duplicate();
            part.limit(part.position() + Math.min(limit, part.remaining()));
            int written = delegate.write(part);
            source.position(source.position() + written);
            throw new IOException("No space left on device");
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            if (failTruncate) {
                throw new IOException("Input/output error");
            }
            delegate.truncate(size);
            return this;
        }

        @Override
        public void force(boolean metaData) throws IOException {
            forces.incrementAndGet();
            if (failForce) {
                throw new IOException("Input/output error");
            }
            delegate.force(metaData);
        }

        @Override
        public int read(ByteBuffer destination) throws IOException {
            return delegate.read(destination);
        }

        @Override
        public long read(ByteBuffer[] destinations, int offset, int length) throws IOException {
            return delegate.read(destinations, offset, length);
        }

        @Override
        public long write(ByteBuffer[] sources, int offset, int length) throws IOException {
            return delegate.write(sources, offset, length);
        }

        @Override
        public long position() throws IOException {
            return delegate.position();
        }

        @Override
        public FileChannel position(long newPosition) throws IOException {
            delegate.position(newPosition);
            return this;
        }

        @Override
        public long size() throws IOException {
            return delegate.size();
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            return delegate.transferTo(position, count, target);
        }

        @Override
        public long transferFrom(ReadableByteChannel source, long position, long count) throws IOException {
            return delegate.transferFrom(source, position, count);
        }

        @Override
        public int read(ByteBuffer destination, long position) throws IOException {
            return delegate.read(destination, position);
        }

        @Override
        public int write(ByteBuffer source, long position) throws IOException {
            return delegate.write(source, position);
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            return delegate.map(mode, position, size);
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            return delegate.lock(position, size, shared);
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            return delegate.tryLock(position, size, shared);
        }

        @Override
        protected void implCloseChannel() throws IOException {
            delegate.close();
        }
    }
}
