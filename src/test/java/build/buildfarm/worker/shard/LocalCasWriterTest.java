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

package build.buildfarm.worker.shard;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.common.Write;
import build.buildfarm.common.io.FeedbackOutputStream;
import build.buildfarm.v1test.Digest;
import build.buildfarm.worker.ExecFileSystem;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class LocalCasWriterTest {
  private static final ByteString CONTENT = ByteString.copyFromUtf8("Hello, World");
  private static final Digest DIGEST =
      Digest.newBuilder().setHash("test-hash").setSize(CONTENT.size()).build();

  /** A write whose output throws {@code failure} from every write. */
  private static final class FailingWrite implements Write {
    final Exception failure;
    final AtomicInteger resets = new AtomicInteger();

    FailingWrite(Exception failure) {
      this.failure = failure;
    }

    private void fail() throws IOException {
      if (failure instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      throw (IOException) failure;
    }

    @Override
    public long getCommittedSize() {
      return 0;
    }

    @Override
    public boolean isComplete() {
      return false;
    }

    @Override
    public FeedbackOutputStream getOutput(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler) {
      return new FeedbackOutputStream() {
        @Override
        public void write(int b) throws IOException {
          fail();
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
          fail();
        }

        @Override
        public boolean isReady() {
          return true;
        }
      };
    }

    @Override
    public ListenableFuture<FeedbackOutputStream> getOutputFuture(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void reset() {
      resets.incrementAndGet();
    }

    @Override
    public ListenableFuture<Long> getFuture() {
      return SettableFuture.create();
    }
  }

  private static LocalCasWriter writerFor(Write write) throws Exception {
    ContentAddressableStorage storage = mock(ContentAddressableStorage.class);
    when(storage.getWrite(
            any(Compressor.Value.class),
            any(Digest.class),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(write);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    when(execFileSystem.getStorage()).thenReturn(storage);
    return new LocalCasWriter(execFileSystem);
  }

  @Test
  public void uncheckedFailurePropagatesUnchanged() throws Exception {
    // An unchecked failure, even one without a message, propagates as itself.
    RuntimeException failure = new IllegalStateException();
    FailingWrite write = new FailingWrite(failure);
    LocalCasWriter writer = writerFor(write);

    RuntimeException thrown =
        assertThrows(RuntimeException.class, () -> writer.insertBlob(DIGEST, CONTENT));

    assertThat(thrown).isSameInstanceAs(failure);
  }

  @Test
  public void closedChannelFailureResetsWrite() throws Exception {
    // A close racing the copy ends it with a ClosedChannelException, which abandons the write.
    ClosedChannelException failure = new ClosedChannelException();
    FailingWrite write = new FailingWrite(failure);
    LocalCasWriter writer = writerFor(write);

    IOException thrown = assertThrows(IOException.class, () -> writer.insertBlob(DIGEST, CONTENT));

    assertThat(Status.fromThrowable(thrown).getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(thrown).hasCauseThat().hasCauseThat().isSameInstanceAs(failure);
    assertThat(write.resets.get()).isEqualTo(1);
  }
}
