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

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

/**
 * Writes a file through an {@link AsynchronousFileChannel}, starting at a given position, with the
 * behaviour of {@code Files.newOutputStream} We use AsynchronousFileChannel synchronously to avoid
 * changing a large amount of Buildfarm code. The primary benefit isn't the asynchronicity, rather
 * we want to the AsynchronousFileChannel here because it avoids registering every file descriptor
 * that it opens with the JDK's Cleaner, which has a global JVM-wide lock. That lock can become
 * problematic on a large enough CAS with enough file operations happening concurrently.
 *
 * <p>The stream must be closed otherwise you can leak file descriptors.
 */
public final class AsyncFileChannelOutputStream extends OutputStream {
  private static final Set<OpenOption> CREATE_OPTIONS =
      Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE);
  private static final Set<OpenOption> OPEN_EXISTING_OPTIONS = Set.of(StandardOpenOption.WRITE);

  private final AsynchronousFileChannel channel;

  @GuardedBy("this")
  private long position;

  // Cache the last array wrapped and its buffer for repeated writes from the same content
  @GuardedBy("this")
  private byte[] lastArray;

  @GuardedBy("this")
  private ByteBuffer lastBuffer;

  // OutputStream.write(int) supplies one byte in the low eight bits of its argument. The channel
  // takes a ByteBuffer, so we store that byte here and reuse the array on the next call. Bulk
  // writes wrap the caller's array and pass the requested range to the channel directly.
  @GuardedBy("this")
  private final byte[] single = new byte[1];

  private AsyncFileChannelOutputStream(AsynchronousFileChannel channel, long position) {
    this.channel = channel;
    this.position = position;
  }

  /**
   * Opens {@code path} for writing at offset 0, creating it if absent. Functions like {@code
   * StandardOpenOption.CREATE} without {@code StandardOpenOption.TRUNCATE_EXISTING}. An existing
   * file keeps any bytes past those written.
   */
  public static AsyncFileChannelOutputStream create(Path path) throws IOException {
    return newStream(AsyncFileChannels.open(path, CREATE_OPTIONS), 0);
  }

  /** Opens the existing file {@code path} for writing at {@code position}. */
  public static AsyncFileChannelOutputStream open(Path path, long position) throws IOException {
    checkArgument(position >= 0, "negative position %s", position);
    return newStream(AsyncFileChannels.open(path, OPEN_EXISTING_OPTIONS), position);
  }

  /** Creates {@code path} with an explicit executor. */
  @VisibleForTesting
  static AsyncFileChannelOutputStream create(Path path, @Nullable ExecutorService executor)
      throws IOException {
    return newStream(AsyncFileChannels.open(path, CREATE_OPTIONS, executor), 0);
  }

  /** Opens {@code path} at {@code position} with an explicit executor. */
  @VisibleForTesting
  static AsyncFileChannelOutputStream open(
      Path path, long position, @Nullable ExecutorService executor) throws IOException {
    checkArgument(position >= 0, "negative position %s", position);
    return newStream(AsyncFileChannels.open(path, OPEN_EXISTING_OPTIONS, executor), position);
  }

  // Nothing else owns the channel until this returns, so close it on failure.
  private static AsyncFileChannelOutputStream newStream(
      AsynchronousFileChannel channel, long position) throws IOException {
    try {
      return new AsyncFileChannelOutputStream(channel, position);
    } catch (RuntimeException e) {
      try {
        channel.close();
      } catch (IOException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
  }

  @Override
  public synchronized void write(int b) throws IOException {
    single[0] = (byte) b;
    write(single, 0, 1);
  }

  @Override
  public synchronized void write(byte[] b, int offset, int length) throws IOException {
    Objects.checkFromIndexSize(offset, length, b.length);
    if (length == 0) {
      return;
    }
    ByteBuffer buffer = wrap(b, offset, length);
    while (buffer.hasRemaining()) {
      int n = AsyncFileChannels.await(channel.write(buffer, position));
      if (n <= 0) {
        throw new IOException("no bytes written at " + position);
      }
      position += n;
    }
  }

  /**
   * Closes the file. Idempotent. Not synchronized, so it does not wait for a {@code write} to
   * finish its remaining writes.
   */
  @Override
  public void close() throws IOException {
    channel.close();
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
