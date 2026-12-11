// Copyright 2023 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.worker.persistent;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.COPY_ATTRIBUTES;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import lombok.extern.java.Log;

/** File operations for staging inputs and collecting persistent-worker outputs. */
@Log
public final class FileAccessUtils {
  // singleton class with only static methods
  private FileAccessUtils() {}

  public static Path addPosixOwnerWrite(Path absPath) throws IOException {
    Set<PosixFilePermission> perms = Files.getPosixFilePermissions(absPath);

    ImmutableSet<PosixFilePermission> permsWithWrite =
        ImmutableSet.<PosixFilePermission>builder()
            .addAll(perms)
            .add(PosixFilePermission.OWNER_WRITE)
            .build();

    return Files.setAttribute(absPath, "posix:permissions", permsWithWrite);
  }

  private static final ConcurrentHashMap<Path, PathLock> fileLocks = new ConcurrentHashMap<>();

  // Used here as a simple lock for locking "files" (paths)
  private static final class PathLock {
    // Not used elsewhere
    private PathLock() {}
  }

  /**
   * Copies a file, creating necessary directories, replacing existing files. The resulting file is
   * set to be writeable, and we throw if we cannot set that. Thread-safe (within a process) against
   * writes to the same path.
   *
   * @param from
   * @param to
   * @throws IOException
   */
  public static void copyFile(Path from, Path to) throws IOException {
    Path absTo = to.toAbsolutePath();
    log.finer("copyFile: " + from + " to " + absTo);
    if (!Files.exists(from)) {
      throw new IOException("copyFile: source file doesn't exist: " + from);
    }
    IOException ioException =
        writeFileSafe(
            to,
            () -> {
              try {
                Files.copy(from, absTo, REPLACE_EXISTING, COPY_ATTRIBUTES);
                addPosixOwnerWrite(absTo);
                return null;
              } catch (IOException e) {
                return new IOException("copyFile() could not set writeable: " + absTo, e);
              }
            });
    if (ioException != null) {
      throw ioException;
    }
  }

  /**
   * Moves a file, creating necessary directories, replacing existing files. The resulting file is
   * set to be writeable, and we throw if we cannot set that. Thread-safe against writes to the same
   * path.
   *
   * @param from
   * @param to
   * @throws IOException
   */
  public static void moveFile(Path from, Path to) throws IOException {
    Path absTo = to.toAbsolutePath();
    log.finer("moveFile: " + from + " to " + absTo);
    if (!Files.exists(from)) {
      throw new IOException("moveFile: source file doesn't exist: " + from);
    }
    IOException ioException =
        writeFileSafe(
            absTo,
            () -> {
              try {
                Files.move(from, absTo, REPLACE_EXISTING);
                addPosixOwnerWrite(absTo);
                return null;
              } catch (IOException e) {
                return new IOException("moveFile() could not set writeable: " + absTo, e);
              }
            });
    if (ioException != null) {
      throw ioException;
    }
  }

  /**
   * Moves a directory and all its contents, creating necessary directories at the destination.
   * Individual files are moved using {@link #moveFile}, preserving thread-safety guarantees.
   *
   * @param from source directory
   * @param to destination directory
   * @throws IOException if the source doesn't exist or any file move fails
   */
  public static void moveDirectory(Path from, Path to) throws IOException {
    if (!Files.isDirectory(from)) {
      throw new IOException("moveDirectory: source is not a directory: " + from);
    }
    Files.walkFileTree(
        from,
        new SimpleFileVisitor<>() {
          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
              throws IOException {
            Files.createDirectories(to.resolve(from.relativize(dir)));
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
              throws IOException {
            moveFile(file, to.resolve(from.relativize(file)));
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
            if (exc != null) {
              throw exc;
            }
            deleteFileIfExists(dir);
            return FileVisitResult.CONTINUE;
          }
        });
  }

  static void stageRequestSymlink(Path root, Path path, Path target) throws IOException {
    Path destination = requestSymlinkPath(root, path, true);
    if (Files.isDirectory(destination, NOFOLLOW_LINKS)) {
      // File cleanup leaves its parent directories behind. An empty directory tree
      // can occupy this path if the previous request used a different input layout.
      Files.walkFileTree(
          destination,
          new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                throws IOException {
              throw new DirectoryNotEmptyException(destination.toString());
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException error)
                throws IOException {
              if (error != null) {
                throw error;
              }
              Files.delete(dir);
              return FileVisitResult.CONTINUE;
            }
          });
    }
    Files.createSymbolicLink(destination, target);
  }

  static void removeRequestSymlink(Path root, Path path) throws IOException {
    Path destination = requestSymlinkPath(root, path, false);
    if (destination != null) {
      Files.deleteIfExists(destination);
    }
  }

  // Each parent is a directory in the Merkle tree. Do not follow a symbolic
  // parent left by a worker when creating or removing a request input.
  private static Path requestSymlinkPath(Path root, Path path, boolean createParents)
      throws IOException {
    Path parent = root;
    for (int i = 0; i < path.getNameCount() - 1; i++) {
      parent = parent.resolve(path.getName(i));
      if (Files.isDirectory(parent, NOFOLLOW_LINKS)) {
        continue;
      }
      if (!Files.notExists(parent, NOFOLLOW_LINKS)) {
        throw new IOException("Expected a directory for request symlink: " + parent);
      }
      if (!createParents) {
        return null;
      }
      Files.createDirectory(parent);
    }
    return parent.resolve(path.getFileName());
  }

  /**
   * Deletes a file; Thread-safe against writes to the same path.
   *
   * @param toDelete
   * @throws IOException
   */
  public static void deleteFileIfExists(Path toDelete) throws IOException {
    Path absTo = toDelete.toAbsolutePath();
    PathLock toLock = fileLock(absTo);
    synchronized (toLock) {
      try {
        Files.deleteIfExists(absTo);
      } finally {
        fileLocks.remove(absTo);
      }
    }
  }

  /**
   * Thread-safe (not multi-process-safe) wrapper for locking paths before a write operation.
   *
   * <p>This method will create necessary parent directories.
   *
   * <p>It is up to the write operation to specify whether or not to overwrite existing files.
   */
  @SuppressWarnings("PMD.UnnecessaryLocalBeforeReturn")
  private static IOException writeFileSafe(Path absTo, Supplier<IOException> writeOp) {
    PathLock toLock = fileLock(absTo);
    synchronized (toLock) {
      try {
        // If 'absTo' is a symlink, checks if its target file exists
        Files.createDirectories(absTo.getParent());
        return writeOp.get();
      } catch (IOException e) {
        // PMD will complain about UnnecessaryLocalBeforeReturn
        // In this case, it is necessary to catch the exception
        return e;
      } finally {
        // Clean up to prevent too many locks.
        fileLocks.remove(absTo);
      }
    }
  }

  // "Logical" file lock
  private static PathLock fileLock(Path writeTo) {
    return fileLocks.computeIfAbsent(writeTo, k -> new PathLock());
  }
}
