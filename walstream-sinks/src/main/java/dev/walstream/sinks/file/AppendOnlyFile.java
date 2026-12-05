package dev.walstream.sinks.file;

import java.io.IOException;
import java.io.Serial;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryFlag;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.nio.file.attribute.UserPrincipalNotFoundException;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A file of lines that is only appended to, where every append is all or nothing and on disk
 * before it returns.
 *
 * <ul>
 *   <li>Each append is forced to the storage device ({@code fsync}) before returning, so what was
 *       appended survives a power cut, not just a crash of the process. Appends from several
 *       threads share their {@code fsync}s: while one runs, the others keep writing, and the next
 *       one covers them all.
 *   <li>A write that fails halfway is cut off again, and the cut forced to disk, so the file never
 *       keeps half a batch, even if another thread's {@code fsync} had already caught part of it.
 *       If it cannot be cut off, or an {@code fsync} fails, what is on disk is no longer known: the file
 *       is {@linkplain DamagedFileException damaged} and refuses every later append until it is
 *       opened again.
 *   <li>A crash halfway through an append can leave a last line without its line break. Opening
 *       the file cuts it off: it was never acknowledged, so it will be written again.
 *   <li>The file holds change data, often personal: on file systems with POSIX permissions it is
 *       created readable and writable by its owner only ({@code rw-------}), and so are the
 *       directories created for it ({@code rwx------}). An existing file that its group or others
 *       can read or write, or that belongs to another user, is refused: someone else may have
 *       created it to read along. On Windows, which has no such permissions, the file and the
 *       directories created for it get an access control list with a single entry, for the user
 *       running WalStream, instead of what the parent directory passes on, and the file is owned
 *       by that user even in an elevated process. An existing file that belongs to someone else,
 *       or whose list allows anyone else or nothing at all, is refused; one that passes gets its
 *       list rewritten to that single entry, dropping any entry Java cannot read. While open, the
 *       file cannot be renamed or deleted, so its path keeps naming it.
 *   <li>A symbolic link in place of the file is refused rather than followed, so the data cannot be
 *       redirected to another file by whoever can write to its directory.
 * </ul>
 *
 * <p>Thread-safe.
 */
final class AppendOnlyFile implements AutoCloseable {

    /**
     * Thrown once the file may hold a partial write that could not be undone, or data whose
     * {@code fsync} failed. Retrying does not help: the file has to be opened again, which cuts
     * off an unfinished last line.
     */
    static final class DamagedFileException extends IOException {

        @Serial
        private static final long serialVersionUID = 1L;

        DamagedFileException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static final int TAIL_CHUNK = 8192;
    // Windows only: no one may rename or delete the file while it is open. Looked up by name, as
    // com.sun.nio.file is a JDK-specific package; empty on a JDK without it.
    private static final Optional<OpenOption> NO_SHARE_DELETE = jdkOpenOption("NOSHARE_DELETE");
    static final String OWNER_ONLY_FILE = "rw-------";
    static final String OWNER_ONLY_DIRECTORY = "rwx------";

    private final Path path;
    private final FileChannel channel;
    // Held while writing: appends go one after the other, and a failed one can be cut off.
    private final Object writeLock = new Object();
    // Held while forcing to disk; never taken while holding writeLock.
    private final Object syncLock = new Object();
    // Where the written data ends; only grows, except when a failed write is cut off.
    private volatile long written;
    // Guarded by syncLock: everything before it is on disk.
    private long synced;
    // Set once, when the file stops accepting appends.
    private final AtomicReference<DamagedFileException> damaged = new AtomicReference<>();

    private AppendOnlyFile(Path path, FileChannel channel, long end) {
        this.path = path;
        this.channel = channel;
        this.written = end;
        this.synced = end;
    }

    /**
     * Opens {@code path} for appending, creating it and its directory if missing, and cuts off an
     * unfinished last line.
     *
     * @throws IOException also if {@code path} is a symbolic link, not a regular file, not owned
     *     by the user running WalStream, or open to its group or others (on Windows, to any other
     *     principal of its access control list, or with an empty list)
     */
    static AppendOnlyFile open(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        Path parent = path.toAbsolutePath().getParent();
        FileSystem fileSystem = path.getFileSystem();
        boolean posix = supportsPosix(fileSystem);
        if (parent != null && !Files.isDirectory(parent)) {
            Files.createDirectories(parent, ownerOnly(fileSystem, OWNER_ONLY_DIRECTORY, true));
        }
        if (Files.isSymbolicLink(path)) {
            throw new IOException(path + " is a symbolic link; give the real file instead");
        }
        Set<OpenOption> options = new HashSet<>(Set.of(StandardOpenOption.READ, StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS));
        if (!posix) {
            // The checks below go by path: the open file must not be renamed away meanwhile.
            NO_SHARE_DELETE.ifPresent(options::add);
        }
        // NOFOLLOW_LINKS also catches a link swapped in after the check above. The attributes only
        // apply when the file is created, so it is never open to others, not even for a moment.
        FileAttribute<?>[] attributes = ownerOnly(fileSystem, OWNER_ONLY_FILE, false);
        boolean created = true;
        FileChannel channel;
        try {
            channel = FileChannel.open(path, with(options, StandardOpenOption.CREATE_NEW), attributes);
        } catch (FileAlreadyExistsException exists) {
            created = false;
            channel = FileChannel.open(path, options);
        }
        try {
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException(path + " is not a regular file");
            }
            if (posix) {
                requireOwnerOnly(path);
            } else {
                requireOwnerOnlyAcl(path, created);
            }
            long end = endOfLastLine(channel);
            if (end < channel.size()) {
                channel.truncate(end);
                channel.force(true);
            }
            channel.position(end);
            return new AppendOnlyFile(path, channel, end);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    /** For tests: a file over {@code channel}, which must be empty and positioned at 0. */
    static AppendOnlyFile over(Path path, FileChannel channel) {
        return new AppendOnlyFile(path, channel, 0);
    }

    /** The file, as given. */
    Path path() {
        return path;
    }

    /**
     * Appends {@code lines}, which must end with a line break, and forces them to disk.
     *
     * @throws DamagedFileException if the file is damaged, by this append or an earlier one
     * @throws IOException if they could not be written; the file is cut back to where it was
     */
    void append(byte[] lines) throws IOException {
        append(List.of(lines).iterator());
    }

    /**
     * Appends each chunk of {@code chunks}, which must each end with a line break, and forces them
     * all to disk once. Chunks are taken one at a time, so only one need be in memory at once.
     *
     * @throws DamagedFileException if the file is damaged, by this append or an earlier one
     * @throws IOException if they could not be written; the file is cut back to where it was
     * @throws RuntimeException if taking a chunk failed; the file is cut back to where it was
     */
    void append(Iterator<byte[]> chunks) throws IOException {
        long end = write(chunks);
        sync(end);
    }

    @Override
    public void close() throws IOException {
        synchronized (writeLock) {
            channel.close();
        }
    }

    private long write(Iterator<byte[]> chunks) throws IOException {
        synchronized (writeLock) {
            throwIfDamaged();
            long start = written;
            long end = start;
            try {
                while (chunks.hasNext()) {
                    byte[] chunk = chunks.next();
                    ByteBuffer buffer = ByteBuffer.wrap(chunk);
                    while (buffer.hasRemaining()) {
                        channel.write(buffer);
                    }
                    end += chunk.length;
                }
            } catch (IOException e) {
                undo(start, e);
                throw e;
            } catch (RuntimeException e) {
                // A chunk that could not be made: what the earlier ones wrote must go too.
                undo(start, new IOException(e.getMessage(), e));
                throw e;
            }
            written = end;
            return written;
        }
    }

    // Cuts a failed write off. Only data of this write lies after start: the write lock is held.
    private void undo(long start, IOException failure) throws DamagedFileException {
        try {
            channel.truncate(start);
            channel.position(start);
            channel.force(true);
        } catch (IOException undoFailure) {
            failure.addSuppressed(undoFailure);
            throw markDamaged("A failed write to " + path + " could not be cut off", failure);
        }
    }

    // Forces everything written up to now, unless an fsync that started later already did.
    private void sync(long end) throws IOException {
        synchronized (syncLock) {
            throwIfDamaged();
            if (synced >= end) {
                return;
            }
            long target = written;
            try {
                channel.force(false);
            } catch (IOException e) {
                // After a failed fsync the kernel may drop the dirty pages and report success on
                // the next one, so what this one covered can never be trusted again.
                throw markDamaged("Cannot force " + path + " to disk", e);
            }
            synced = target;
        }
    }

    private DamagedFileException markDamaged(String what, IOException cause) {
        DamagedFileException failure = new DamagedFileException(
                what + "; it refuses appends until it is opened again: " + cause.getMessage(), cause);
        damaged.compareAndSet(null, failure);
        return failure;
    }

    private void throwIfDamaged() throws DamagedFileException {
        DamagedFileException failure = damaged.get();
        if (failure != null) {
            throw new DamagedFileException(failure.getMessage(), failure);
        }
    }

    // A file with no permission for its group or others could only be opened by its owner (or
    // root), and that owner must be this process's user: a file someone else created rw------- in
    // a shared directory would stay readable to them.
    private static void requireOwnerOnly(Path path) throws IOException {
        Set<PosixFilePermission> granted = Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS);
        if (!permissions(OWNER_ONLY_FILE).value().containsAll(granted)) {
            throw new IOException(path + " can be read or written by others ("
                    + PosixFilePermissions.toString(granted) + "); make it readable and writable by its owner"
                    + " only (chmod 600), or give a new file");
        }
        Optional<UserPrincipal> self = currentUser(path.getFileSystem());
        if (self.isPresent()) {
            requireOwnedBy(path, self.get(), Files.getOwner(path, LinkOption.NOFOLLOW_LINKS));
        }
    }

    // The same on Windows, from the access control list: owned by the user running WalStream, and
    // allowing no one else. Principals compare by their security identifier, so this does not
    // depend on the names of groups, which change with the system's language. A file WalStream
    // created has exactly that single entry; one that inherited its directory's entries (SYSTEM,
    // Administrators, Users) is refused, as chmod 644 is with POSIX. An empty list (or none at
    // all, which Java reads as empty) allows everyone, so it is refused too. Java skips entries it
    // cannot read, such as conditional ones, so a file that passes gets its list rewritten.
    private static void requireOwnerOnlyAcl(Path path, boolean created) throws IOException {
        AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class,
                LinkOption.NOFOLLOW_LINKS);
        Optional<UserPrincipal> self = currentUser(path.getFileSystem());
        // A file system without access control lists (FAT), or a user without a name to look up:
        // there is nothing to check against, as on POSIX without a known user.
        if (view == null || self.isEmpty()) {
            return;
        }
        if (created) {
            // An elevated process creates files owned by Administrators; the user is the owner meant.
            view.setOwner(self.get());
        }
        requireOwnedBy(path, self.get(), view.getOwner());
        List<AclEntry> acl = view.getAcl();
        List<String> others = acl.stream()
                .filter(entry -> entry.type() == AclEntryType.ALLOW && !entry.principal().equals(self.get()))
                .map(entry -> entry.principal().getName())
                .distinct()
                .toList();
        if (!others.isEmpty()) {
            throw new IOException(path + " can also be used by " + String.join(", ", others)
                    + "; give a new file, which WalStream creates for its owner only");
        }
        boolean allowsSelf = acl.stream()
                .anyMatch(entry -> entry.type() == AclEntryType.ALLOW && entry.principal().equals(self.get()));
        if (!allowsSelf) {
            throw new IOException(path + " has no access control entry for " + self.get().getName()
                    + " (an empty or missing list allows everyone); give a new file");
        }
        view.setAcl(List.of(ownerOnlyEntry(self.get(), EnumSet.noneOf(AclEntryFlag.class))));
    }

    private static void requireOwnedBy(Path path, UserPrincipal self, UserPrincipal owner) throws IOException {
        if (!self.equals(owner)) {
            throw new IOException(path + " belongs to " + owner.getName() + ", not to " + self.getName()
                    + ", who runs WalStream; give a new file");
        }
    }

    private static AclEntry ownerOnlyEntry(UserPrincipal self, Set<AclEntryFlag> flags) {
        return AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(self)
                .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                .setFlags(flags)
                .build();
    }

    private static Optional<OpenOption> jdkOpenOption(String name) {
        try {
            for (Object option : Class.forName("com.sun.nio.file.ExtendedOpenOption").getEnumConstants()) {
                if (((Enum<?>) option).name().equals(name)) {
                    return Optional.of((OpenOption) option);
                }
            }
        } catch (ClassNotFoundException absent) {
            // Not this JDK's: the file stays renamable while open, as on POSIX.
        }
        return Optional.empty();
    }

    private static Set<OpenOption> with(Set<OpenOption> options, OpenOption extra) {
        Set<OpenOption> all = new HashSet<>(options);
        all.add(extra);
        return all;
    }

    // Empty when the process's user has no name the system can look up (an arbitrary container UID).
    private static Optional<UserPrincipal> currentUser(FileSystem fileSystem) throws IOException {
        try {
            return Optional.of(fileSystem.getUserPrincipalLookupService()
                    .lookupPrincipalByName(System.getProperty("user.name")));
        } catch (UserPrincipalNotFoundException unknown) {
            return Optional.empty();
        }
    }

    private static boolean supportsPosix(FileSystem fileSystem) {
        return fileSystem.supportedFileAttributeViews().contains("posix");
    }

    // What a new file or directory is created with so that only its owner can use it: POSIX
    // permissions, or on Windows an access control list with a single entry for the user running
    // WalStream, instead of the entries the parent directory would pass on (often Users or
    // Everyone). A directory passes its entry on to what is created in it. None on a file system
    // with neither.
    static FileAttribute<?>[] ownerOnly(FileSystem fileSystem, String posixPermissions, boolean directory)
            throws IOException {
        if (supportsPosix(fileSystem)) {
            return new FileAttribute<?>[] {permissions(posixPermissions)};
        }
        if (!fileSystem.supportedFileAttributeViews().contains("acl")) {
            return new FileAttribute<?>[0];
        }
        Optional<UserPrincipal> self = currentUser(fileSystem);
        if (self.isEmpty()) {
            return new FileAttribute<?>[0];
        }
        Set<AclEntryFlag> inherit = directory
                ? EnumSet.of(AclEntryFlag.FILE_INHERIT, AclEntryFlag.DIRECTORY_INHERIT)
                : EnumSet.noneOf(AclEntryFlag.class);
        List<AclEntry> acl = List.of(ownerOnlyEntry(self.get(), inherit));
        return new FileAttribute<?>[] {new FileAttribute<List<AclEntry>>() {
            @Override
            public String name() {
                return "acl:acl";
            }

            @Override
            public List<AclEntry> value() {
                return acl;
            }
        }};
    }

    private static FileAttribute<Set<PosixFilePermission>> permissions(String symbolic) {
        return PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString(symbolic));
    }

    // Where the last complete line ends: just after the last '\n', or 0 if there is none.
    private static long endOfLastLine(FileChannel channel) throws IOException {
        ByteBuffer chunk = ByteBuffer.allocate(TAIL_CHUNK);
        long end = channel.size();
        while (end > 0) {
            long start = Math.max(0, end - TAIL_CHUNK);
            chunk.clear().limit((int) (end - start));
            while (chunk.hasRemaining()) {
                if (channel.read(chunk, start + chunk.position()) < 0) {
                    throw new IOException("The file shrank while being opened");
                }
            }
            for (int i = (int) (end - start) - 1; i >= 0; i--) {
                if (chunk.get(i) == '\n') {
                    return start + i + 1;
                }
            }
            end = start;
        }
        return 0;
    }
}
