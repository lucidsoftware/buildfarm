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

package build.buildfarm.cas.cfc;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import javax.annotation.concurrent.GuardedBy;

/**
 * Wraps {@link CasFileStreams#DEFAULT}, records every stream it opens and whether it was closed,
 * and injects input failures. Each fault applies to the next input opened on a matching path.
 */
final class TrackingCasFileStreams implements CasFileStreams {
  enum Kind {
    INPUT,
    OUTPUT,
    RESUME_OUTPUT,
  }

  /** One stream returned by this seam. */
  static final class Opened {
    final Path path;
    final Kind kind;
    final Throwable openedAt;
    private final SettableFuture<Void> closed = SettableFuture.create();
    private final AtomicInteger closeCount = new AtomicInteger();
    private final AtomicInteger writeCount = new AtomicInteger();

    Opened(Path path, Kind kind) {
      this.path = path;
      this.kind = kind;
      this.openedAt = new Throwable("opened " + kind + " " + path);
    }

    boolean isClosed() {
      return closed.isDone();
    }

    int closeCount() {
      return closeCount.get();
    }

    int writeCount() {
      return writeCount.get();
    }

    void awaitClosed(long timeout, TimeUnit unit) throws Exception {
      closed.get(timeout, unit);
    }

    private void markClosed() {
      closeCount.incrementAndGet();
      closed.set(null);
    }

    @Override
    public String toString() {
      return kind + " " + path + (isClosed() ? " (closed)" : " (open)");
    }
  }

  private static final class InputFaults {
    Exception firstRead;
    long failAfter = -1;
    Exception failAfterException;
    long endAfter = -1;
    IOException skip;
    Exception close;
  }

  private static final class PendingFault {
    final Predicate<Path> match;
    final Consumer<InputFaults> apply;

    PendingFault(Predicate<Path> match, Consumer<InputFaults> apply) {
      this.match = match;
      this.apply = apply;
    }
  }

  private final CasFileStreams delegate;
  private final List<Opened> opened = new CopyOnWriteArrayList<>();

  @GuardedBy("this")
  private final List<PendingFault> pendingFaults = new ArrayList<>();

  TrackingCasFileStreams() {
    this(CasFileStreams.DEFAULT);
  }

  TrackingCasFileStreams(CasFileStreams delegate) {
    this.delegate = delegate;
  }

  /** Matches the staging file of the write with {@code uuid}. */
  static Predicate<Path> stageOf(Object uuid) {
    return p -> p.getFileName().toString().endsWith("." + uuid);
  }

  @Override
  public InputStream newInputStream(Path path) throws IOException {
    InputStream in = delegate.newInputStream(path);
    return new TrackedInput(in, record(path, Kind.INPUT), takeFaults(path));
  }

  @Override
  public OutputStream newOutputStream(Path path) throws IOException {
    return new TrackedOutput(delegate.newOutputStream(path), record(path, Kind.OUTPUT));
  }

  @Override
  public OutputStream newResumeOutputStream(Path path, long position) throws IOException {
    return new TrackedOutput(
        delegate.newResumeOutputStream(path, position), record(path, Kind.RESUME_OUTPUT));
  }

  /** The next matching input throws {@code failure} from its first read. */
  void failFirstRead(Predicate<Path> match, Exception failure) {
    checkThrowable(failure);
    addFault(match, faults -> faults.firstRead = failure);
  }

  /** The next matching input returns {@code bytes} bytes, then throws {@code failure}. */
  void failReadAfter(Predicate<Path> match, long bytes, Exception failure) {
    checkThrowable(failure);
    addFault(
        match,
        faults -> {
          faults.failAfter = bytes;
          faults.failAfterException = failure;
        });
  }

  /** The next matching input reports EOF after {@code bytes} bytes. */
  void endInputAfter(Predicate<Path> match, long bytes) {
    addFault(match, faults -> faults.endAfter = bytes);
  }

  /** The next matching input throws {@code failure} from skip. */
  void failSkip(Predicate<Path> match, IOException failure) {
    addFault(match, faults -> faults.skip = failure);
  }

  /** The next matching input closes its file, then throws {@code failure} from its first close. */
  void failInputClose(Predicate<Path> match, Exception failure) {
    checkThrowable(failure);
    addFault(match, faults -> faults.close = failure);
  }

  ImmutableList<Opened> opened() {
    return ImmutableList.copyOf(opened);
  }

  ImmutableList<Opened> opened(Predicate<Path> match) {
    return opened.stream().filter(o -> match.test(o.path)).collect(toImmutableList());
  }

  ImmutableList<Opened> opened(Kind kind) {
    return opened.stream().filter(o -> o.kind == kind).collect(toImmutableList());
  }

  ImmutableList<Opened> stillOpen() {
    return opened.stream().filter(o -> !o.isClosed()).collect(toImmutableList());
  }

  /** Fails, with each unclosed stream's opening stack, if any stream is still open. */
  void assertAllClosed() {
    ImmutableList<Opened> open = stillOpen();
    if (!open.isEmpty()) {
      AssertionError error =
          new AssertionError(open.size() + " of " + opened.size() + " streams left open: " + open);
      for (Opened o : open) {
        error.addSuppressed(o.openedAt);
      }
      throw error;
    }
  }

  private static void checkThrowable(Exception failure) {
    checkArgument(
        failure instanceof IOException || failure instanceof RuntimeException,
        "failure must be an IOException or a RuntimeException: %s",
        failure);
  }

  private static IOException rethrow(Exception failure) {
    if (failure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    }
    return (IOException) failure;
  }

  private synchronized void addFault(Predicate<Path> match, Consumer<InputFaults> apply) {
    pendingFaults.add(new PendingFault(match, apply));
  }

  private synchronized InputFaults takeFaults(Path path) {
    InputFaults faults = new InputFaults();
    Iterator<PendingFault> iterator = pendingFaults.iterator();
    while (iterator.hasNext()) {
      PendingFault fault = iterator.next();
      if (fault.match.test(path)) {
        fault.apply.accept(faults);
        iterator.remove();
      }
    }
    return faults;
  }

  private Opened record(Path path, Kind kind) {
    Opened o = new Opened(path, kind);
    opened.add(o);
    return o;
  }

  private static final class TrackedInput extends InputStream {
    private final InputStream in;
    private final Opened record;
    private final InputFaults faults;
    private long position;
    private boolean readStarted;

    TrackedInput(InputStream in, Opened record, InputFaults faults) {
      this.in = in;
      this.record = record;
      this.faults = faults;
    }

    @Override
    public int read() throws IOException {
      byte[] b = new byte[1];
      int n = read(b, 0, 1);
      return n <= 0 ? -1 : b[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      if (!readStarted) {
        readStarted = true;
        if (faults.firstRead != null) {
          throw rethrow(faults.firstRead);
        }
      }
      if (len == 0) {
        return 0;
      }
      if (faults.endAfter >= 0) {
        long left = faults.endAfter - position;
        if (left <= 0) {
          return -1;
        }
        len = (int) Math.min(len, left);
      }
      if (faults.failAfter >= 0) {
        long left = faults.failAfter - position;
        if (left <= 0) {
          throw rethrow(faults.failAfterException);
        }
        len = (int) Math.min(len, left);
      }
      int n = in.read(b, off, len);
      if (n > 0) {
        position += n;
      }
      return n;
    }

    @Override
    public long skip(long n) throws IOException {
      if (faults.skip != null) {
        throw faults.skip;
      }
      long skipped = in.skip(n);
      position += skipped;
      return skipped;
    }

    @Override
    public int available() throws IOException {
      return in.available();
    }

    @Override
    public void close() throws IOException {
      try {
        in.close();
      } finally {
        record.markClosed();
      }
      Exception failure = faults.close;
      if (failure != null) {
        faults.close = null;
        throw rethrow(failure);
      }
    }
  }

  private static final class TrackedOutput extends OutputStream {
    private final OutputStream out;
    private final Opened record;

    TrackedOutput(OutputStream out, Opened record) {
      this.out = out;
      this.record = record;
    }

    @Override
    public void write(int b) throws IOException {
      record.writeCount.incrementAndGet();
      out.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      record.writeCount.incrementAndGet();
      out.write(b, off, len);
    }

    @Override
    public void flush() throws IOException {
      out.flush();
    }

    @Override
    public void close() throws IOException {
      try {
        out.close();
      } finally {
        record.markClosed();
      }
    }
  }
}
