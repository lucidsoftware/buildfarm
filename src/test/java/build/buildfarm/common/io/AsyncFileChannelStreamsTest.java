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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.Iterables;
import com.google.common.hash.Hashing;
import com.google.common.hash.HashingOutputStream;
import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Checks that the AsynchronousFileChannel streams behave like {@code Files.newInputStream} and
 * {@code Files.newOutputStream(path, CREATE)} on the native filesystem, with the production
 * executor and with the JDK's shared one, and on Jimfs.
 */
@SuppressWarnings("PMD.TestClassWithoutTestCases")
abstract class AsyncFileChannelStreamsTest {
  private static final int MAX_CHUNK = 128 * 1024;

  private final Path root;
  private final boolean nativeFileSystem;
  private final boolean productionExecutor;

  AsyncFileChannelStreamsTest(Path root, boolean nativeFileSystem, boolean productionExecutor) {
    this.root = root;
    this.nativeFileSystem = nativeFileSystem;
    this.productionExecutor = productionExecutor;
  }

  @After
  public void tearDown() throws IOException {
    if (nativeFileSystem) {
      Directories.remove(root, Files.getFileStore(root));
    } else {
      root.getFileSystem().close();
    }
  }

  private InputStream openInput(Path path) throws IOException {
    return productionExecutor
        ? AsyncFileChannelInputStream.open(path)
        : AsyncFileChannelInputStream.open(path, /* executor= */ null);
  }

  private OutputStream create(Path path) throws IOException {
    return productionExecutor
        ? AsyncFileChannelOutputStream.create(path)
        : AsyncFileChannelOutputStream.create(path, /* executor= */ null);
  }

  private OutputStream openAt(Path path, long position) throws IOException {
    return productionExecutor
        ? AsyncFileChannelOutputStream.open(path, position)
        : AsyncFileChannelOutputStream.open(path, position, /* executor= */ null);
  }

  // Native: today's production stream. Jimfs's own streams differ, so use the channel stream.
  private InputStream referenceInput(Path path) throws IOException {
    return nativeFileSystem
        ? Files.newInputStream(path)
        : Channels.newInputStream(Files.newByteChannel(path));
  }

  private static byte[] randomBytes(int size, long seed) {
    byte[] bytes = new byte[size];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }

  // Chunk lengths from 1 B to MAX_CHUNK, spread evenly over powers of two.
  private static int chunkLength(Random random) {
    int bound = 1 << random.nextInt(Integer.numberOfTrailingZeros(MAX_CHUNK) + 1);
    return 1 + random.nextInt(bound);
  }

  private Path write(String name, byte[] content) throws IOException {
    Path path = root.resolve(name);
    Files.write(path, content);
    return path;
  }

  @FunctionalInterface
  private interface IoAction {
    void run() throws IOException;
  }

  private static @Nullable Class<? extends Exception> failureClass(IoAction action) {
    try {
      action.run();
      return null;
    } catch (Exception e) {
      return e.getClass();
    }
  }

  @Test
  public void randomChunkedReadsMatchFile() throws IOException {
    // Reads of 1 B to 128 KiB return the file's bytes.
    byte[] content = randomBytes(1024 * 1024 + 7, 1);
    Path path = write("blob", content);
    Random random = new Random(2);
    byte[][] buffers = {new byte[MAX_CHUNK + 16], new byte[MAX_CHUNK + 16]};
    ByteArrayOutputStream read = new ByteArrayOutputStream();
    try (InputStream in = openInput(path)) {
      for (; ; ) {
        if (random.nextInt(16) == 0) {
          int b = in.read();
          if (b < 0) {
            break;
          }
          read.write(b);
          continue;
        }
        byte[] buffer = buffers[random.nextInt(buffers.length)];
        int len = chunkLength(random);
        int off = random.nextInt(buffer.length - len + 1);
        int n = in.read(buffer, off, len);
        if (n < 0) {
          break;
        }
        read.write(buffer, off, n);
      }
    }
    assertThat(read.toByteArray()).isEqualTo(content);
  }

  @Test
  public void randomChunkedWritesMatchSource() throws IOException {
    // Writes of 1 B to 128 KiB produce the source bytes.
    byte[] content = randomBytes(1024 * 1024 + 7, 3);
    Path path = root.resolve("blob");
    Random random = new Random(4);
    try (OutputStream out = create(path)) {
      int position = 0;
      while (position < content.length) {
        if (random.nextInt(16) == 0) {
          out.write(content[position++]);
          continue;
        }
        int len = Math.min(chunkLength(random), content.length - position);
        if (random.nextBoolean()) {
          out.write(content, position, len);
        } else {
          // a different array each time, at a different offset
          byte[] copy = new byte[len + 3];
          System.arraycopy(content, position, copy, 3, len);
          out.write(copy, 3, len);
        }
        position += len;
      }
    }
    assertThat(Files.readAllBytes(path)).isEqualTo(content);
  }

  @Test
  public void eofIsMinusOneRepeatedlyAndZeroLengthReadIsZero() throws IOException {
    // EOF stays -1; a zero-length read returns 0 at EOF and after close.
    byte[] content = randomBytes(10, 5);
    Path path = write("blob", content);
    byte[] buffer = new byte[16];
    InputStream in = openInput(path);
    assertThat(in.readNBytes(buffer, 0, buffer.length)).isEqualTo(content.length);
    for (int i = 0; i < 3; i++) {
      assertThat(in.read()).isEqualTo(-1);
      assertThat(in.read(buffer, 0, 4)).isEqualTo(-1);
    }
    assertThat(in.read(buffer, 0, 0)).isEqualTo(0);
    in.close();
    assertThat(in.read(buffer, 0, 0)).isEqualTo(0);
  }

  @Test
  public void skipAvailableAndNextByteMatchReference() throws IOException {
    // skip, available and the next byte match the reference at 0, 1, 4095, 512 KiB, size,
    // size+10, -5, -1e8 and Long.MAX_VALUE.
    int size = 600 * 1024;
    byte[] content = randomBytes(size, 6);
    Path path = write("blob", content);
    long[] skips = {0, 1, 4095, 512 * 1024, size, size + 10, -5, -100_000_000, Long.MAX_VALUE};
    for (int start : new int[] {0, 4096}) {
      for (long n : skips) {
        try (InputStream in = openInput(path);
            InputStream reference = referenceInput(path)) {
          in.readNBytes(start);
          reference.readNBytes(start);
          String where = "start " + start + ", skip " + n;
          assertWithMessage("skip, %s", where).that(in.skip(n)).isEqualTo(reference.skip(n));
          assertWithMessage("available, %s", where)
              .that(in.available())
              .isEqualTo(reference.available());
          assertWithMessage("next byte, %s", where).that(in.read()).isEqualTo(reference.read());
        }
      }
    }
  }

  @Test
  public void closedInputThrowsClosedChannel() throws IOException {
    // After close, read, skip(5), skip(0), skip(-1) and available throw ClosedChannelException, and
    // close is idempotent.
    Path path = write("blob", randomBytes(100, 7));
    InputStream in = openInput(path);
    in.close();
    assertThrows(ClosedChannelException.class, in::read);
    assertThrows(ClosedChannelException.class, () -> in.read(new byte[4], 0, 4));
    assertThrows(ClosedChannelException.class, () -> in.skip(5));
    assertThrows(ClosedChannelException.class, () -> in.skip(0));
    assertThrows(ClosedChannelException.class, () -> in.skip(-1));
    assertThrows(ClosedChannelException.class, in::available);
    in.close();
  }

  @Test
  public void closedOutputThrowsClosedChannel() throws IOException {
    // After close, write throws ClosedChannelException and a zero-length write is a no-op.
    Path path = root.resolve("blob");
    OutputStream out = create(path);
    out.close();
    assertThrows(ClosedChannelException.class, () -> out.write(1));
    assertThrows(ClosedChannelException.class, () -> out.write(new byte[4], 0, 4));
    out.write(new byte[4], 0, 0);
    out.close();
    assertThat(Files.size(path)).isEqualTo(0);
  }

  @Test
  public void createDoesNotTruncate() throws IOException {
    // create on an existing file keeps its tail, as CREATE without TRUNCATE does.
    byte[] original = randomBytes(100, 8);
    byte[] head = randomBytes(10, 9);
    Path path = write("blob", original);
    try (OutputStream out = create(path)) {
      out.write(head);
    }
    byte[] expected = original.clone();
    System.arraycopy(head, 0, expected, 0, head.length);
    assertThat(Files.readAllBytes(path)).isEqualTo(expected);
  }

  @Test
  public void positionedOutputWritesAtPosition() throws IOException {
    // The resume output writes starting at the given position.
    byte[] original = randomBytes(100, 10);
    byte[] middle = randomBytes(20, 11);
    byte[] tail = randomBytes(5, 12);
    Path path = write("blob", original);
    try (OutputStream out = openAt(path, 40)) {
      out.write(middle);
    }
    try (OutputStream out = openAt(path, 100)) {
      out.write(tail);
    }
    byte[] expected = Arrays.copyOf(original, 105);
    System.arraycopy(middle, 0, expected, 40, middle.length);
    System.arraycopy(tail, 0, expected, 100, tail.length);
    assertThat(Files.readAllBytes(path)).isEqualTo(expected);
  }

  @Test
  public void missingFileThrowsNoSuchFile() {
    // Opening a missing file, or resuming one, throws NoSuchFileException.
    Path missing = root.resolve("missing");
    assertThrows(NoSuchFileException.class, () -> openInput(missing).close());
    assertThrows(NoSuchFileException.class, () -> openAt(missing, 0).close());
  }

  @Test
  public void directoryFailsLikeReference() throws IOException {
    // Opening or reading a directory fails with the reference's exception class.
    Path directory = Files.createDirectory(root.resolve("directory"));
    Class<? extends Exception> referenceRead =
        failureClass(
            () -> {
              try (InputStream in = referenceInput(directory)) {
                in.read();
              }
            });
    Class<? extends Exception> adapterRead =
        failureClass(
            () -> {
              try (InputStream in = openInput(directory)) {
                in.read();
              }
            });
    assertThat(referenceRead).isNotNull();
    assertThat(adapterRead).isEqualTo(referenceRead);

    Class<? extends Exception> referenceWrite =
        failureClass(
            () -> {
              try (OutputStream out = Files.newOutputStream(directory, CREATE)) {
                out.write(1);
              }
            });
    Class<? extends Exception> adapterWrite =
        failureClass(
            () -> {
              try (OutputStream out = create(directory)) {
                out.write(1);
              }
            });
    assertThat(referenceWrite).isNotNull();
    assertThat(adapterWrite).isEqualTo(referenceWrite);
  }

  @Test
  public void closeWhileReadersReadEndsEveryReader() throws Exception {
    // close while 8 threads read ends each reader with a ClosedChannelException subtype within
    // 10 s.
    Path path = write("blob", randomBytes(4 * 1024 * 1024, 13));
    InputStream in = openInput(path);
    int readerCount = 8;
    CountDownLatch reading = new CountDownLatch(readerCount);
    List<AtomicReference<Throwable>> failures = new ArrayList<>();
    List<Thread> readers = new ArrayList<>();
    for (int i = 0; i < readerCount; i++) {
      AtomicReference<Throwable> failure = new AtomicReference<>();
      failures.add(failure);
      Thread reader =
          new Thread(
              () -> {
                byte[] buffer = new byte[16 * 1024];
                boolean counted = false;
                try {
                  for (; ; ) {
                    if (in.read(buffer) < 0) {
                      in.skip(-Long.MAX_VALUE);
                    }
                    if (!counted) {
                      counted = true;
                      reading.countDown();
                    }
                  }
                } catch (Throwable t) {
                  failure.set(t);
                }
              },
              "reader-" + i);
      readers.add(reader);
      reader.start();
    }
    try {
      assertThat(reading.await(10, SECONDS)).isTrue();
      in.close();
      for (Thread reader : readers) {
        reader.join(SECONDS.toMillis(10));
        assertWithMessage("%s still alive", reader.getName()).that(reader.isAlive()).isFalse();
      }
      for (AtomicReference<Throwable> failure : failures) {
        assertThat(failure.get()).isInstanceOf(ClosedChannelException.class);
      }
    } finally {
      in.close();
      for (Thread reader : readers) {
        reader.interrupt();
        reader.join(SECONDS.toMillis(10));
      }
    }
  }

  private static final class InterruptedRead {
    int read;
    IOException failure;
    boolean interruptedAfter;
    boolean openAfter;
  }

  // Reads once on a thread whose interrupt flag is set, then checks the flag and the stream.
  private static InterruptedRead readInterrupted(InputStream in) throws Exception {
    InterruptedRead result = new InterruptedRead();
    Thread thread =
        new Thread(
            () -> {
              Thread.currentThread().interrupt();
              try {
                result.read = in.read(new byte[4096]);
              } catch (IOException e) {
                result.failure = e;
              }
              result.interruptedAfter = Thread.interrupted();
              try {
                in.read();
                result.openAfter = true;
              } catch (IOException e) {
                result.openAfter = false;
              }
            });
    thread.start();
    thread.join(SECONDS.toMillis(10));
    assertThat(thread.isAlive()).isFalse();
    return result;
  }

  @Test
  public void interruptedThreadReadsLikeReference() throws Exception {
    // Native: the read succeeds, the channel stays open and the flag is kept, as today. Jimfs: its
    // channel is interruptible (ClosedByInterruptException, closed, flag kept).
    Path path = write("blob", randomBytes(64 * 1024, 14));
    InterruptedRead adapter;
    try (InputStream in = openInput(path)) {
      adapter = readInterrupted(in);
    }
    assertThat(adapter.interruptedAfter).isTrue();
    if (nativeFileSystem) {
      InterruptedRead reference;
      try (InputStream in = referenceInput(path)) {
        reference = readInterrupted(in);
      }
      assertThat(reference.failure).isNull();
      assertThat(reference.read).isEqualTo(4096);
      assertThat(reference.openAfter).isTrue();
      assertThat(adapter.failure).isNull();
      assertThat(adapter.read).isEqualTo(reference.read);
      assertThat(adapter.openAfter).isTrue();
    } else {
      assertThat(adapter.failure).isInstanceOf(ClosedByInterruptException.class);
      assertThat(adapter.openAfter).isFalse();
    }
  }

  @Test
  public void hashingAndCountingStreamsCompose() throws IOException {
    // HashingOutputStream and CountingOutputStream over create give the right hash, bytes and
    // count.
    byte[] content = randomBytes(300 * 1024, 15);
    Path path = root.resolve("blob");
    CountingOutputStream counting;
    HashingOutputStream hashing;
    try (OutputStream file = create(path)) {
      counting = new CountingOutputStream(0, file);
      hashing = new HashingOutputStream(Hashing.sha256(), counting);
      hashing.write(content, 0, 1000);
      hashing.write(content[1000]);
      hashing.write(content, 1001, content.length - 1001);
    }
    assertThat(hashing.hash()).isEqualTo(Hashing.sha256().hashBytes(content));
    assertThat(counting.written()).isEqualTo(content.length);
    assertThat(Files.readAllBytes(path)).isEqualTo(content);
  }

  private static Path nativeRoot() throws IOException {
    return Files.createTempDirectory("afc-streams-test");
  }

  private static Path jimfsRoot(Configuration configuration) throws IOException {
    FileSystem fileSystem = Jimfs.newFileSystem(configuration);
    return Files.createDirectory(
        Iterables.getFirst(fileSystem.getRootDirectories(), null).resolve("afc-streams"));
  }

  @RunWith(JUnit4.class)
  public static class NativeProductionExecutorStreamsTest extends AsyncFileChannelStreamsTest {
    public NativeProductionExecutorStreamsTest() throws IOException {
      super(nativeRoot(), /* nativeFileSystem= */ true, /* productionExecutor= */ true);
    }
  }

  // On Linux and macOS, the blocking wait path that Windows always takes.
  @RunWith(JUnit4.class)
  public static class NativeNullExecutorStreamsTest extends AsyncFileChannelStreamsTest {
    public NativeNullExecutorStreamsTest() throws IOException {
      super(nativeRoot(), /* nativeFileSystem= */ true, /* productionExecutor= */ false);
    }
  }

  @RunWith(JUnit4.class)
  public static class JimfsUnixStreamsTest extends AsyncFileChannelStreamsTest {
    public JimfsUnixStreamsTest() throws IOException {
      super(
          jimfsRoot(Configuration.unix()),
          /* nativeFileSystem= */ false,
          /* productionExecutor= */ true);
    }
  }

  @RunWith(JUnit4.class)
  public static class JimfsOsXStreamsTest extends AsyncFileChannelStreamsTest {
    public JimfsOsXStreamsTest() throws IOException {
      super(
          jimfsRoot(Configuration.osX()),
          /* nativeFileSystem= */ false,
          /* productionExecutor= */ true);
    }
  }

  @RunWith(JUnit4.class)
  public static class JimfsWindowsStreamsTest extends AsyncFileChannelStreamsTest {
    public JimfsWindowsStreamsTest() throws IOException {
      super(
          jimfsRoot(Configuration.windows()),
          /* nativeFileSystem= */ false,
          /* productionExecutor= */ true);
    }
  }
}
