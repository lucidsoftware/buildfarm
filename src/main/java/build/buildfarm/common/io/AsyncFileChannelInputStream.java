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

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.ClosedChannelException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

/**
 * Reads a file through an {@link AsynchronousFileChannel}, with the behaviour of {@code
 * Files.newInputStream}. We use AsynchronousFileChannel synchronously to avoid changing a large
 * amount of Buildfarm code. The primary benefit isn't the asynchronicity, rather we want to the
 * AsynchronousFileChannel here because it avoids registering every file descriptor that it opens
 * with the JDK's Cleaner, which has a global JVM-wide lock. That lock can become problematic on a
 * large enough CAS with enough file operations happening concurrently.
 *
 * <p>The stream must be closed otherwise you can leak file descriptors.
 */
public final class AsyncFileChannelInputStream extends InputStream {
  private static final Set<OpenOption> OPTIONS = Set.of(StandardOpenOption.READ);

  private final AsynchronousFileChannel channel;
  private final boolean checkSizeBeforeRead;

  @GuardedBy("this")
  private long position = 0;

  // Cache the last array wrapped and its buffer for repeated reads from the same content
  @GuardedBy("this")
  private byte[] lastArray;

  @GuardedBy("this")
  private ByteBuffer lastBuffer;

  // InputStream.read() asks for one byte without supplying a destination. The channel reads
  // into a ByteBuffer, so we wrap this one-byte array and reuse it across calls. Bulk reads
  // wrap the caller's array and request the full range in one channel read.
  @GuardedBy("this")
  private final byte[] single = new byte[1];

  @VisibleForTesting
  AsyncFileChannelInputStream(AsynchronousFileChannel channel, boolean checkSizeBeforeRead) {
    this.channel = channel;
    this.checkSizeBeforeRead = checkSizeBeforeRead;
  }

  /** Opens {@code path} for reading at offset 0. */
  public static AsyncFileChannelInputStream open(Path path) throws IOException {
    return new AsyncFileChannelInputStream(
        AsyncFileChannels.open(path, OPTIONS), AsyncFileChannels.isWindowsDefaultFileSystem(path));
  }

  /** Opens {@code path} with an explicit executor. */
  @VisibleForTesting
  static AsyncFileChannelInputStream open(Path path, @Nullable ExecutorService executor)
      throws IOException {
    return new AsyncFileChannelInputStream(
        AsyncFileChannels.open(path, OPTIONS, executor),
        AsyncFileChannels.isWindowsDefaultFileSystem(path));
  }

  @Override
  public synchronized int read() throws IOException {
    int n = read(single, 0, 1);
    // Mask off the sign extension so a data byte of 0xff returns 255 and -1 means EOF.
    return n == 1 ? single[0] & 0xff : -1;
  }

  @Override
  public synchronized int read(byte[] b, int offset, int length) throws IOException {
    Objects.checkFromIndexSize(offset, length, b.length);
    if (length == 0) {
      return 0;
    }
    if (checkSizeBeforeRead && position >= channel.size()) {
      return -1;
    }
    int n = AsyncFileChannels.await(channel.read(wrap(b, offset, length), position));
    if (n > 0) {
      position += n;
    }
    return n;
  }

  /**
   * Moves the position like {@code Files.newInputStream}'s stream does: forward at most to the
   * file's size, backward at most to 0.
   */
  @Override
  public synchronized long skip(long n) throws IOException {
    ensureOpen();
    long current = position;
    long next;
    if (n > 0) {
      next = current + n;
      long size = channel.size();
      if (next < 0 || next > size) {
        next = size;
      }
    } else {
      next = Long.max(current + n, 0);
    }
    position = next;
    return next - current;
  }

  @Override
  public synchronized int available() throws IOException {
    ensureOpen();
    long remaining = Math.max(0, channel.size() - position);
    return remaining > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) remaining;
  }

  /**
   * Closes the file. Idempotent. This isn't synchronized, so we don't wait for an in progress read
   * to finish.
   */
  @Override
  public void close() throws IOException {
    channel.close();
  }

  private void ensureOpen() throws ClosedChannelException {
    if (!channel.isOpen()) {
      throw new ClosedChannelException();
    }
  }

  @GuardedBy("this")
  private ByteBuffer wrap(byte[] b, int offset, int length) {
    ByteBuffer buffer = lastArray == b ? lastBuffer : ByteBuffer.wrap(b);
    buffer.limit(offset + length).position(offset);
    lastArray = b;
    lastBuffer = buffer;
    return buffer;
  }
}
