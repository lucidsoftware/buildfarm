// Copyright 2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.common.io;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;

import build.buildfarm.common.base.System;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import javax.annotation.Nullable;

/**
 * Opens {@link AsynchronousFileChannel}s for {@link AsyncFileChannelInputStream} and {@link
 * AsyncFileChannelOutputStream}, and waits for their results synchronously.
 *
 * <p>It's a bit odd to use AsynchronousFileChannel synchronously, but the reason we want to use it
 * isn't because of its asynchronicity. Rather, we want to use it because it avoids registering
 * every file descriptor that it opens with the JDK's Cleaner, which has a global JVM-wide lock.
 * That lock can become problematic on a large enough CAS with enough file operations happening
 * concurrently.
 *
 * <p>Unfortunately on Windows the file descriptor is still registered with the Cleaner. On Unix
 * based systems the Cleaner is not involved.
 *
 * <p>Every stream must be closed. Because {@link AsynchronousFileChannel} doesn't register file
 * descriptors with the cleaner, there is no automagic cleanup of file descriptors. If the stream
 * isn't closed, then a file descriptor will leak.
 */
final class AsyncFileChannels {
  private static final boolean IS_WINDOWS = System.isWindows();

  private AsyncFileChannels() {}

  static boolean isWindowsDefaultFileSystem(Path path) {
    return isWindowsDefaultFileSystem(path.getFileSystem(), IS_WINDOWS);
  }

  private static boolean isWindowsDefaultFileSystem(FileSystem fileSystem, boolean isWindows) {
    return isWindows && fileSystem == FileSystems.getDefault();
  }

  /**
   * We use Guava's newDirectExecutorService here for Unix based systemd. On Windows we use the null
   * null executor to share the JDK's completion port.
   */
  @VisibleForTesting
  static @Nullable ExecutorService newExecutorFor(FileSystem fileSystem, boolean isWindows) {
    return isWindowsDefaultFileSystem(fileSystem, isWindows) ? null : newDirectExecutorService();
  }

  /** Opens {@code path} with {@code options} and the executor for its filesystem on this OS. */
  static AsynchronousFileChannel open(Path path, Set<? extends OpenOption> options)
      throws IOException {
    return open(path, options, newExecutorFor(path.getFileSystem(), IS_WINDOWS));
  }

  /** Opens {@code path} with an explicit executor. */
  @VisibleForTesting
  static AsynchronousFileChannel open(
      Path path, Set<? extends OpenOption> options, @Nullable ExecutorService executor)
      throws IOException {
    return AsynchronousFileChannel.open(path, options, executor);
  }

  /** This should wait just like {@code Files.newInputStream} and {@code Files.newOutputStream} */
  static int await(Future<Integer> future) throws IOException {
    try {
      return Uninterruptibles.getUninterruptibly(future);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException ioException) {
        throw ioException;
      }
      Throwables.throwIfUnchecked(cause);
      throw new IOException(cause);
    }
  }
}
