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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import build.buildfarm.cas.cfc.ReadThroughInputStream.InputStreamGenerator;
import build.buildfarm.common.Write;
import build.buildfarm.common.Write.WriteCompleteException;
import build.buildfarm.common.io.FeedbackOutputStream;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ReadThroughInputStreamTest {
  private static final byte[] CONTENT = "Hello, World".getBytes(UTF_8);

  private final List<Thread> readers = new ArrayList<>();

  /** A byte-array input that counts closes and reads. Its close still allows reads. */
  private static class RecordingInput extends ByteArrayInputStream {
    final AtomicInteger closes = new AtomicInteger();
    final AtomicInteger reads = new AtomicInteger();

    RecordingInput(byte[] content) {
      super(content);
    }

    @Override
    public synchronized int read() {
      reads.incrementAndGet();
      return super.read();
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) {
      reads.incrementAndGet();
      return super.read(b, off, len);
    }

    @Override
    public void close() throws IOException {
      closes.incrementAndGet();
      super.close();
    }
  }

  /** Opens a recording local input at each requested offset. */
  private static final class CountingGenerator implements InputStreamGenerator {
    final List<RecordingInput> opened = new ArrayList<>();

    @Override
    public synchronized InputStream open(long offset) {
      RecordingInput in = new RecordingInput(Arrays.copyOfRange(CONTENT, (int) offset, size()));
      opened.add(in);
      return in;
    }

    synchronized int opens() {
      return opened.size();
    }

    synchronized RecordingInput only() {
      assertThat(opened).hasSize(1);
      return opened.getFirst();
    }
  }

  /** A write whose digest completes when the test says, and whose output can fail to open. */
  private static final class FakeWrite implements Write {
    final SettableFuture<Long> future = SettableFuture.create();
    final ByteArrayOutputStream sink = new ByteArrayOutputStream();
    final AtomicInteger resets = new AtomicInteger();
    volatile IOException getOutputFailure;
    volatile RuntimeException resetFailure;
    volatile RuntimeException outputCloseFailure;

    @Override
    public long getCommittedSize() {
      synchronized (sink) {
        return sink.size();
      }
    }

    @Override
    public boolean isComplete() {
      return future.isDone();
    }

    @Override
    public FeedbackOutputStream getOutput(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler)
        throws IOException {
      if (getOutputFailure != null) {
        throw getOutputFailure;
      }
      return new FeedbackOutputStream() {
        @Override
        public void write(int b) {
          synchronized (sink) {
            sink.write(b);
          }
        }

        @Override
        public void write(byte[] b, int off, int len) {
          synchronized (sink) {
            sink.write(b, off, len);
          }
        }

        @Override
        public boolean isReady() {
          return true;
        }

        @Override
        public void close() {
          RuntimeException failure = outputCloseFailure;
          if (failure != null) {
            throw failure;
          }
        }
      };
    }

    @Override
    public ListenableFuture<FeedbackOutputStream> getOutputFuture(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler) {
      try {
        return immediateFuture(
            getOutput(offset, deadlineAfter, deadlineAfterUnits, onReadyHandler));
      } catch (IOException e) {
        return immediateFailedFuture(e);
      }
    }

    @Override
    public void reset() {
      resets.incrementAndGet();
      RuntimeException failure = resetFailure;
      if (failure != null) {
        throw failure;
      }
    }

    @Override
    public ListenableFuture<Long> getFuture() {
      return future;
    }
  }

  private static int size() {
    return CONTENT.length;
  }

  private static ReadThroughInputStream newStream(
      InputStream upstream, CountingGenerator generator, FakeWrite write) throws IOException {
    return new ReadThroughInputStream(upstream, generator, size(), /* offset= */ 0, write);
  }

  /** Starts {@code call} on its own thread, which the test interrupts and joins at cleanup. */
  private <T> FutureTask<T> startReader(String name, Callable<T> call) {
    FutureTask<T> task = new FutureTask<>(call);
    Thread thread = new Thread(task, name);
    readers.add(thread);
    thread.start();
    return task;
  }

  private static Throwable failureOf(FutureTask<?> task) throws Exception {
    ExecutionException e = assertThrows(ExecutionException.class, () -> task.get(10, SECONDS));
    return e.getCause();
  }

  @After
  public void tearDown() throws InterruptedException {
    for (Thread reader : readers) {
      reader.interrupt();
      reader.join(SECONDS.toMillis(10));
    }
  }

  @Test
  public void closeThenWriteCompletesDoesNotOpenLocal() throws Exception {
    // A write completing after close must not open a local stream.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);

    in.close();
    write.future.set((long) size());

    assertThat(generator.opens()).isEqualTo(0);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void closeWakesReadersWaitingForLocal() throws Exception {
    // Close releases both readers while the digest future is still pending.
    CountDownLatch readersInUpstream = new CountDownLatch(2);
    InputStream upstream =
        new InputStream() {
          @Override
          public int read() throws IOException {
            readersInUpstream.countDown();
            throw new ClosedChannelException();
          }

          @Override
          public int read(byte[] b, int off, int len) throws IOException {
            readersInUpstream.countDown();
            throw new ClosedChannelException();
          }
        };
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);

    FutureTask<Integer> scalar = startReader("scalar-reader", in::read);
    FutureTask<Integer> bulk = startReader("bulk-reader", () -> in.read(new byte[4], 0, 4));
    assertThat(readersInUpstream.await(10, SECONDS)).isTrue();
    // Each reader counts down while holding the stream monitor and releases it only in wait(),
    // so close() acquires the monitor after the last reader is waiting.
    in.close();

    assertThat(failureOf(scalar)).isInstanceOf(ClosedChannelException.class);
    assertThat(failureOf(bulk)).isInstanceOf(ClosedChannelException.class);
    write.future.set((long) size());
    assertThat(generator.opens()).isEqualTo(0);
  }

  @Test
  public void readsAfterCloseThrowClosedChannel() throws Exception {
    // A read started after close fails before touching the input.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);
    in.close();

    FutureTask<Integer> scalar = startReader("scalar-reader", in::read);
    assertThat(failureOf(scalar)).isInstanceOf(ClosedChannelException.class);
    FutureTask<Integer> bulk = startReader("bulk-reader", () -> in.read(new byte[4], 0, 4));
    assertThat(failureOf(bulk)).isInstanceOf(ClosedChannelException.class);

    assertThat(upstream.reads.get()).isEqualTo(0);
    assertThat(generator.opens()).isEqualTo(0);
  }

  @Test
  public void constructorFailureClosesUpstreamInput() throws Exception {
    // If the write cannot open its output, the constructor closes the upstream input.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    IOException failure = new IOException("injected getOutput failure");
    write.getOutputFailure = failure;

    IOException thrown =
        assertThrows(IOException.class, () -> newStream(upstream, generator, write));

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(upstream.closes.get()).isEqualTo(1);
    write.future.set((long) size());
    assertThat(generator.opens()).isEqualTo(0);
  }

  @Test
  public void constructorFailureClosesInlineLocalInput() throws Exception {
    // A finished write switches to local inline; if getOutput then fails, the local input is
    // closed.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    write.future.set((long) size());
    WriteCompleteException failure = new WriteCompleteException();
    write.getOutputFailure = failure;

    IOException thrown =
        assertThrows(IOException.class, () -> newStream(upstream, generator, write));

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(generator.opens()).isEqualTo(1);
    assertThat(generator.only().closes.get()).isEqualTo(1);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void writeCompletesMidReadThenCloseClosesLocal() throws Exception {
    // After a mid-read switch, close closes the local stream.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);
    byte[] buf = new byte[size()];

    assertThat(in.read(buf, 0, 6)).isEqualTo(6);
    write.future.set((long) size());
    int remaining = size() - 6;
    assertThat(in.read(buf, 6, remaining)).isEqualTo(remaining);
    in.close();

    assertThat(buf).isEqualTo(CONTENT);
    assertThat(upstream.closes.get()).isEqualTo(1);
    assertThat(generator.only().closes.get()).isEqualTo(1);
  }

  @Test
  public void closeClosesInputWhenResetThrows() throws Exception {
    // A partial read resets the write on close; if the reset throws, the input is still closed.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);
    RuntimeException failure = new IllegalStateException("injected reset failure");
    write.resetFailure = failure;

    RuntimeException thrown = assertThrows(RuntimeException.class, in::close);

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(write.resets.get()).isEqualTo(1);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void closeClosesInputWhenOutputCloseThrows() throws Exception {
    // A full read closes the write's output on close; if that throws, the input is still closed.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);
    byte[] buf = new byte[size()];
    assertThat(in.read(buf, 0, size())).isEqualTo(size());
    RuntimeException failure = new IllegalStateException("injected output close failure");
    write.outputCloseFailure = failure;

    RuntimeException thrown = assertThrows(RuntimeException.class, in::close);

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void secondCloseDoesNothing() throws Exception {
    // A second close neither resets the write again nor closes the input again.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);

    in.close();
    in.close();

    assertThat(write.resets.get()).isEqualTo(1);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void skipAndAvailableAfterCloseThrowClosedChannel() throws Exception {
    // skip and available fail after close, as reads do.
    RecordingInput upstream = new RecordingInput(CONTENT);
    CountingGenerator generator = new CountingGenerator();
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in = newStream(upstream, generator, write);
    in.close();

    assertThrows(ClosedChannelException.class, () -> in.skip(1));
    assertThrows(ClosedChannelException.class, in::available);
  }

  @Test
  public void availableAfterFailedLocalSwitchThrowsSwitchFailure() throws Exception {
    // If the local input cannot open, available reports that failure, as reads do.
    RecordingInput upstream = new RecordingInput(CONTENT);
    IOException failure = new IOException("injected local open failure");
    FakeWrite write = new FakeWrite();
    ReadThroughInputStream in =
        new ReadThroughInputStream(
            upstream,
            offset -> {
              throw failure;
            },
            size(),
            /* offset= */ 0,
            write);
    write.future.set((long) size());

    IOException thrown = assertThrows(IOException.class, in::available);

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(upstream.closes.get()).isEqualTo(1);
  }

  @Test
  public void availableChecksCurrentInputUnderStreamLock() throws Exception {
    InputStream upstream = mock(InputStream.class);
    FakeWrite write = new FakeWrite();
    try (ReadThroughInputStream in = newStream(upstream, new CountingGenerator(), write)) {
      when(upstream.available())
          .thenAnswer(
              invocation -> {
                assertThat(Thread.holdsLock(in)).isTrue();
                return 3;
              });

      assertThat(in.available()).isEqualTo(3);
      write.future.set((long) size());
      assertThat(in.available()).isEqualTo(size());
    }
  }
}
