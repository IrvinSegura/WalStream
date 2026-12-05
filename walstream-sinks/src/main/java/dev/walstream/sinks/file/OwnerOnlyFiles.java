package dev.walstream.sinks.file;

import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.attribute.FileAttribute;

/**
 * The attributes that create a file or directory only its owner can use, the way the file sink
 * creates its files: POSIX permissions ({@code rw-------}, {@code rwx------}), or on Windows an
 * access control list with a single entry for the user running WalStream. For other state files
 * that may hold row data, such as key values.
 */
public final class OwnerOnlyFiles {

    private OwnerOnlyFiles() {}

    /** For a new file; none on a file system that has neither POSIX permissions nor ACLs. */
    public static FileAttribute<?>[] file(FileSystem fileSystem) throws IOException {
        return AppendOnlyFile.ownerOnly(fileSystem, AppendOnlyFile.OWNER_ONLY_FILE, false);
    }

    /** For a new directory, which passes its entry on to what is created in it. */
    public static FileAttribute<?>[] directory(FileSystem fileSystem) throws IOException {
        return AppendOnlyFile.ownerOnly(fileSystem, AppendOnlyFile.OWNER_ONLY_DIRECTORY, true);
    }
}
