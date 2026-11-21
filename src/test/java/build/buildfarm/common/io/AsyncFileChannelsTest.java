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
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.READ;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class AsyncFileChannelsTest {
  @Test
  public void windowsEofCheckOnlySubmitsReadsStartingInsideFile() throws IOException {
    try (FileSystem fs = Jimfs.newFileSystem(Configuration.windows())) {
      Path path = Files.createFile(fs.getPath("blob"));
      AsynchronousFileChannel file = AsyncFileChannels.open(path, Set.of(READ));
      AsynchronousFileChannel channel = mock(AsynchronousFileChannel.class, delegatesTo(file));
      InputStream in = new AsyncFileChannelInputStream(channel, /* checkSizeBeforeRead= */ true);
      byte[] buffer = new byte[8];
      try (in) {
        assertThat(in.read()).isEqualTo(-1);
        assertThat(in.read(buffer, 0, 0)).isEqualTo(0);
        Files.write(path, new byte[] {42}, APPEND);
        assertThat(in.read(buffer)).isEqualTo(1);
        assertThat(buffer[0]).isEqualTo(42);
        assertThat(in.read()).isEqualTo(-1);
        assertThat(in.read(buffer)).isEqualTo(-1);
        verify(channel).read(any(), anyLong());
      }
      assertThrows(ClosedChannelException.class, in::read);
    }
  }

  @Test
  public void executorForDefaultFileSystemOnWindowsIsSharedPort() {
    // The default filesystem on Windows uses the JDK's shared completion port.
    assertThat(AsyncFileChannels.newExecutorFor(FileSystems.getDefault(), /* isWindows= */ true))
        .isNull();
  }

  @Test
  public void executorForJimfsOnWindowsIsInline() throws Exception {
    try (FileSystem jimfs = Jimfs.newFileSystem(Configuration.windows())) {
      assertCreatesDirectExecutor(jimfs, /* isWindows= */ true);
    }
  }

  @Test
  public void executorForNonWindowsIsInline() throws Exception {
    assertCreatesDirectExecutor(FileSystems.getDefault(), /* isWindows= */ false);
    try (FileSystem jimfs = Jimfs.newFileSystem(Configuration.unix())) {
      assertCreatesDirectExecutor(jimfs, /* isWindows= */ false);
    }
  }

  private static void assertCreatesDirectExecutor(FileSystem fileSystem, boolean isWindows)
      throws Exception {
    try (ExecutorService first = AsyncFileChannels.newExecutorFor(fileSystem, isWindows);
        ExecutorService second = AsyncFileChannels.newExecutorFor(fileSystem, isWindows)) {
      assertThat(first).isNotSameInstanceAs(second);
      assertThat(first.submit(Thread::currentThread).get(5, SECONDS))
          .isSameInstanceAs(Thread.currentThread());
    }
  }

  @Test
  public void awaitKeepsWaitingThroughInterrupt() throws Exception {
    // An interrupt neither aborts the wait nor is lost.
    SettableFuture<Integer> future = SettableFuture.create();
    AtomicInteger result = new AtomicInteger(-1);
    AtomicBoolean interruptedAfter = new AtomicBoolean(false);
    Thread waiter =
        new Thread(
            () -> {
              try {
                result.set(AsyncFileChannels.await(future));
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              interruptedAfter.set(Thread.currentThread().isInterrupted());
            });
    waiter.start();
    long deadline = System.nanoTime() + SECONDS.toNanos(10);
    while (waiter.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertThat(waiter.getState()).isEqualTo(Thread.State.WAITING);
    waiter.interrupt();
    MILLISECONDS.sleep(200);
    assertThat(waiter.isAlive()).isTrue();
    future.set(42);
    waiter.join(SECONDS.toMillis(10));
    assertThat(waiter.isAlive()).isFalse();
    assertThat(result.get()).isEqualTo(42);
    assertThat(interruptedAfter.get()).isTrue();
  }

  @Test
  public void awaitRethrowsIoFailureUnchanged() {
    // An I/O failure keeps its exception type.
    ClosedChannelException failure = new ClosedChannelException();
    SettableFuture<Integer> future = SettableFuture.create();
    future.setException(failure);
    IOException thrown = assertThrows(IOException.class, () -> AsyncFileChannels.await(future));
    assertThat(thrown).isSameInstanceAs(failure);
  }

  @Test
  public void awaitRethrowsUncheckedFailureUnwrapped() {
    // An unchecked failure is rethrown as itself.
    IllegalStateException failure = new IllegalStateException("injected");
    SettableFuture<Integer> future = SettableFuture.create();
    future.setException(failure);
    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> AsyncFileChannels.await(future));
    assertThat(thrown).isSameInstanceAs(failure);
  }

  @Test
  public void awaitWrapsCheckedNonIoFailure() {
    // Any other checked failure becomes an IOException.
    Exception failure = new Exception("injected");
    SettableFuture<Integer> future = SettableFuture.create();
    future.setException(failure);
    IOException thrown = assertThrows(IOException.class, () -> AsyncFileChannels.await(future));
    assertThat(thrown.getCause()).isSameInstanceAs(failure);
  }
}
