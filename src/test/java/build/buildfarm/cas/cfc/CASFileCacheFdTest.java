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
import static com.google.common.truth.Truth.assertWithMessage;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.shutdownAndAwaitTermination;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.cas.ContentAddressableStorage.Blob;
import build.buildfarm.cas.cfc.CASFileCache.CancellableOutputStream;
import build.buildfarm.cas.cfc.CASFileCache.Entry;
import build.buildfarm.cas.cfc.TrackingCasFileStreams.Kind;
import build.buildfarm.cas.cfc.TrackingCasFileStreams.Opened;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.Write;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.common.io.Directories;
import build.buildfarm.v1test.Digest;
import com.github.luben.zstd.Zstd;
import com.google.common.collect.Maps;
import com.google.protobuf.ByteString;
import io.grpc.Deadline;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Checks that every CAS file stream the cache opens is closed, on the native filesystem. Commit
 * paths, failures and cancellations each run through the tracking seam, and on Unix the process's
 * descriptors confirm it.
 */
@RunWith(JUnit4.class)
public class CASFileCacheFdTest {
  private static final DigestUtil DIGEST_UTIL = new DigestUtil(HashFunction.SHA256);
  private static final long MAX_SIZE_IN_BYTES = 64 * 1024 * 1024;
  private static final long MAX_ENTRY_SIZE_IN_BYTES = 8 * 1024 * 1024;
  private static final long BLOCK_SIZE = 4096;
  // More than two of CASFileCache's 128 KiB chunks.
  private static final int MULTI_CHUNK_SIZE = 300 * 1024;
  // macOS has only a noisy process-wide count, so each scenario repeats.
  private static final int PROCESS_COUNT_RUNS = 4;
  private static final long PROCESS_COUNT_SLACK = 2;

  /** One leak scenario. Each run must use fresh digests, so that runs are independent. */
  @FunctionalInterface
  private interface Scenario {
    void run(int iteration) throws Exception;
  }

  private Path root;
  private Path cacheRoot;
  private FileStore fileStore;
  private ExecutorService expireService;
  private FixedBufferPool zstdBufferPool;
  private ConcurrentMap<String, Entry> storage;
  private TrackingCasFileStreams streams;
  private volatile InputStreamFactory external;
  private CASFileCache fileCache;

  @Before
  public void setUp() throws IOException {
    root = Files.createTempDirectory("cas-fd-test");
    cacheRoot = root.resolve("cache");
    fileStore = Files.getFileStore(root);
    expireService = newSingleThreadExecutor();
    zstdBufferPool = new FixedBufferPool(4);
    storage = Maps.newConcurrentMap();
    external =
        (compressor, digest, offset) -> {
          throw new NoSuchFileException(DigestUtil.toString(digest));
        };
    fileCache =
        new DirectoryEntryCFC(
            cacheRoot,
            MAX_SIZE_IN_BYTES,
            MAX_ENTRY_SIZE_IN_BYTES,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            storage,
            zstdBufferPool,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> external.newInput(compressor, digest, offset),
            // lowBytes == maxSizeInBytes: no eager eviction while the test runs.
            /* lowBytes= */ MAX_SIZE_IN_BYTES,
            /* wakeBudgetNanos= */ 50_000_000L,
            /* idleHeartbeatNanos= */ 2_000_000_000L,
            java.time.Clock.systemUTC());
    fileCache.initializeRootDirectory();
    fileCache.setBlockSizeForTesting(BLOCK_SIZE);
    streams = new TrackingCasFileStreams();
    fileCache.setFileStreamsForTesting(streams);
    fileCache.evictorForTesting().start();
  }

  @After
  public void tearDown() throws IOException, InterruptedException {
    try {
      fileCache.evictorForTesting().stop();
      if (!shutdownAndAwaitTermination(expireService, 1, SECONDS)) {
        throw new RuntimeException("could not shut down expire service");
      }
    } finally {
      try {
        // On Windows this fails if a file under the root is still open.
        Directories.remove(root, fileStore);
      } finally {
        zstdBufferPool.close();
      }
    }
  }

  /**
   * Runs {@code scenario}, then requires every tracked stream to be closed and, where the OS
   * reports descriptors, nothing left open. Linux names each open file under the root, so one run
   * is exact. macOS has only the process-wide count: after a warm-up, a per-run leak shows as one
   * descriptor per run. Elsewhere only the tracking check runs.
   */
  private void assertReturnsToBaseline(Scenario scenario) throws Exception {
    if (OpenFileDescriptors.canListTargets()) {
      scenario.run(0);
      streams.assertAllClosed();
      List<String> open = OpenFileDescriptors.openUnder(root);
      assertWithMessage("descriptors open under %s", root).that(open).isEmpty();
    } else if (OpenFileDescriptors.isSupported()) {
      scenario.run(0);
      long baseline = OpenFileDescriptors.count();
      for (int i = 1; i <= PROCESS_COUNT_RUNS; i++) {
        scenario.run(i);
      }
      streams.assertAllClosed();
      long delta = OpenFileDescriptors.count() - baseline;
      assertWithMessage("process descriptor count delta after %s runs", PROCESS_COUNT_RUNS)
          .that(delta)
          .isAtMost(PROCESS_COUNT_SLACK);
    } else {
      scenario.run(0);
      streams.assertAllClosed();
    }
  }

  private static ByteString content(int size, long seed) {
    byte[] bytes = new byte[size];
    new Random(seed).nextBytes(bytes);
    return ByteString.copyFrom(bytes);
  }

  private String key(Digest digest) {
    return fileCache.getKey(digest, /* isExecutable= */ false);
  }

  private Path blobPath(Digest digest) {
    return fileCache.getPath(digest, key(digest));
  }

  private Path stagePath(Digest digest, UUID uuid) {
    String key = key(digest);
    return fileCache.getPath(digest, key).resolveSibling(key + "." + uuid);
  }

  private Digest putBlob(ByteString content) throws InterruptedException {
    Blob blob = new Blob(content, DIGEST_UTIL);
    fileCache.put(blob);
    return blob.getDigest();
  }

  private int refCount(Digest digest) {
    return storage.get(key(digest)).refCount();
  }

  private Write getWrite(Digest digest, UUID uuid) throws IOException {
    return fileCache.getWrite(
        Compressor.Value.IDENTITY, digest, uuid, RequestMetadata.getDefaultInstance());
  }

  private void get(
      Compressor.Value compressor, RecordingServerCallStreamObserver observer, Digest d)
      throws IOException {
    fileCache.get(
        compressor,
        d,
        /* offset= */ 0,
        /* count= */ 0,
        observer,
        RequestMetadata.getDefaultInstance());
  }

  private static Opened only(List<Opened> opened) {
    assertThat(opened).hasSize(1);
    return opened.getFirst();
  }

  @Test
  public void readToEofIdentityReturnsToBaseline() throws Exception {
    // An identity read driven to completion closes its file.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(MULTI_CHUNK_SIZE, i);
          Digest digest = putBlob(content);
          int refCount = refCount(digest);
          RecordingServerCallStreamObserver observer =
              new RecordingServerCallStreamObserver(/* ready= */ true);
          get(Compressor.Value.IDENTITY, observer, digest);
          observer.runOnReady();
          observer.completed().get(5, SECONDS);
          assertThat(observer.output()).isEqualTo(content);
          assertThat(only(streams.opened(blobPath(digest)::equals)).isClosed()).isTrue();
          assertThat(refCount(digest)).isEqualTo(refCount);
        });
  }

  @Test
  public void readToEofZstdReturnsToBaseline() throws Exception {
    // A zstd read driven to completion closes its file.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(MULTI_CHUNK_SIZE, i);
          Digest digest = putBlob(content);
          int refCount = refCount(digest);
          RecordingServerCallStreamObserver observer =
              new RecordingServerCallStreamObserver(/* ready= */ true);
          get(Compressor.Value.ZSTD, observer, digest);
          observer.runOnReady();
          observer.completed().get(5, SECONDS);
          assertThat(Zstd.decompress(observer.output().toByteArray(), content.size()))
              .isEqualTo(content.toByteArray());
          assertThat(only(streams.opened(blobPath(digest)::equals)).isClosed()).isTrue();
          assertThat(refCount(digest)).isEqualTo(refCount);
        });
  }

  @Test
  public void readCancelledMidStreamClosesStream() throws Exception {
    // A client cancel after the first chunk closes the stream.
    assertReturnsToBaseline(
        i -> {
          Digest digest = putBlob(content(MULTI_CHUNK_SIZE, i));
          int refCount = refCount(digest);
          RecordingServerCallStreamObserver observer =
              new RecordingServerCallStreamObserver(/* ready= */ true);
          observer.setOnNextHook(chunk -> observer.setReady(false));
          get(Compressor.Value.IDENTITY, observer, digest);
          observer.runOnReady();
          assertThat(observer.onNextCount()).isEqualTo(1);
          Opened input = only(streams.opened(blobPath(digest)::equals));
          assertThat(input.isClosed()).isFalse();
          observer.cancel();
          assertThat(input.isClosed()).isTrue();
          assertThat(refCount(digest)).isEqualTo(refCount);
          assertThat(observer.onCompletedCount()).isEqualTo(0);
          assertThat(observer.onErrorCount()).isEqualTo(0);
        });
  }

  @Test
  public void readFirstReadThrowsUncheckedClosesStream() throws Exception {
    // An unchecked first-read failure closes the stream; the test does not run the cancel
    // handler, as gRPC wouldn't.
    assertReturnsToBaseline(
        i -> {
          for (boolean closeThrowsSame : new boolean[] {false, true}) {
            Digest digest = putBlob(content(4096, i * 2L + (closeThrowsSame ? 1 : 0)));
            Path path = blobPath(digest);
            int refCount = refCount(digest);
            RuntimeException failure = new IllegalStateException("injected first read failure");
            streams.failFirstRead(path::equals, failure);
            if (closeThrowsSame) {
              streams.failInputClose(path::equals, failure);
            }
            RecordingServerCallStreamObserver observer =
                new RecordingServerCallStreamObserver(/* ready= */ true);
            RuntimeException thrown =
                assertThrows(
                    RuntimeException.class, () -> get(Compressor.Value.IDENTITY, observer, digest));
            assertThat(thrown).isSameInstanceAs(failure);
            assertThat(thrown.getSuppressed()).isEmpty();
            assertWithMessage("closeThrowsSame=%s", closeThrowsSame)
                .that(only(streams.opened(path::equals)).isClosed())
                .isTrue();
            assertThat(refCount(digest)).isEqualTo(refCount);
            assertThat(observer.onErrorCount()).isEqualTo(0);
          }
        });
  }

  @Test
  public void readLaterUncheckedFailureClosesStream() throws Exception {
    // An unchecked failure in the ready handler, from onNext or from a read after the first,
    // closes the stream; the test does not run the cancel handler, as gRPC wouldn't.
    assertReturnsToBaseline(
        i -> {
          for (boolean failRead : new boolean[] {false, true}) {
            Digest digest = putBlob(content(MULTI_CHUNK_SIZE, i * 2L + (failRead ? 1 : 0)));
            Path path = blobPath(digest);
            int refCount = refCount(digest);
            RuntimeException failure = new IllegalStateException("injected later failure");
            RecordingServerCallStreamObserver observer =
                new RecordingServerCallStreamObserver(/* ready= */ true);
            if (failRead) {
              streams.failReadAfter(path::equals, /* bytes= */ 4096, failure);
            } else {
              observer.setOnNextHook(
                  chunk -> {
                    throw failure;
                  });
            }
            get(Compressor.Value.IDENTITY, observer, digest);
            RuntimeException thrown = assertThrows(RuntimeException.class, observer::runOnReady);
            assertThat(thrown).isSameInstanceAs(failure);
            assertThat(thrown.getSuppressed()).isEmpty();
            assertWithMessage("failRead=%s", failRead)
                .that(only(streams.opened(path::equals)).isClosed())
                .isTrue();
            assertThat(refCount(digest)).isEqualTo(refCount);
            assertThat(observer.onErrorCount()).isEqualTo(0);
            assertThat(observer.onCompletedCount()).isEqualTo(0);
          }
        });
  }

  @Test
  public void readSkipFailsClosesStream() throws Exception {
    // A skip failure at a nonzero offset closes the opened file.
    assertReturnsToBaseline(
        i -> {
          Digest digest = putBlob(content(4096, i));
          Path path = blobPath(digest);
          streams.failSkip(path::equals, new IOException("injected skip failure"));
          assertThrows(
              IOException.class,
              () -> fileCache.newInput(Compressor.Value.IDENTITY, digest, /* offset= */ 3));
          assertThat(only(streams.opened(path::equals)).isClosed()).isTrue();
        });
  }

  @Test
  public void readOfMissingFileOpensNothing() throws Exception {
    // A live entry whose file was deleted opens nothing.
    assertReturnsToBaseline(
        i -> {
          Digest digest = putBlob(content(4096, i));
          Path path = blobPath(digest);
          Files.delete(path);
          storage.get(key(digest)).existsDeadline = Deadline.after(0, SECONDS);
          assertThrows(
              NoSuchFileException.class,
              () -> fileCache.newInput(Compressor.Value.IDENTITY, digest, /* offset= */ 0));
          assertThat(streams.opened(path::equals)).isEmpty();
        });
  }

  @Test
  public void blobGetReturnsToBaseline() throws Exception {
    // get(Digest) closes its stream.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(4096, i);
          Digest digest = putBlob(content);
          Blob blob = fileCache.get(digest);
          assertThat(blob.getData()).isEqualTo(content);
          assertThat(only(streams.opened(blobPath(digest)::equals)).isClosed()).isTrue();
        });
  }

  @Test
  public void writeCompleteReturnsToBaseline() throws Exception {
    // A complete upload closes its temp file.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(64 * 1024, i);
          Digest digest = DIGEST_UTIL.compute(content);
          UUID uuid = UUID.randomUUID();
          Write write = getWrite(digest, uuid);
          try (OutputStream out = write.getOutput(1, SECONDS, () -> {})) {
            content.writeTo(out);
          }
          assertThat(write.getFuture().get(5, SECONDS)).isEqualTo(digest.getSize());
          Opened stage = only(streams.opened(stagePath(digest, uuid)::equals));
          assertThat(stage.kind).isEqualTo(Kind.OUTPUT);
          assertThat(stage.isClosed()).isTrue();
        });
  }

  @Test
  public void writeCancelledReturnsToBaseline() throws Exception {
    // A cancelled upload closes and deletes its temp file.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(64 * 1024, i);
          Digest digest = DIGEST_UTIL.compute(content);
          UUID uuid = UUID.randomUUID();
          long sizeBefore = fileCache.size();
          CancellableOutputStream out =
              (CancellableOutputStream) getWrite(digest, uuid).getOutput(1, SECONDS, () -> {});
          content.substring(0, content.size() / 2).writeTo(out);
          out.cancel();
          assertThat(only(streams.opened(stagePath(digest, uuid)::equals)).isClosed()).isTrue();
          assertThat(Files.exists(stagePath(digest, uuid))).isFalse();
          assertThat(fileCache.size()).isEqualTo(sizeBefore);
        });
  }

  @Test
  public void writeClosedBelowSizeHoldsStreamUntilReset() throws Exception {
    // A short upload keeps its temp file open for a resume until the write is reset.
    assertReturnsToBaseline(
        i -> {
          List<Write> writes = new ArrayList<>();
          List<Predicate<Path>> stages = new ArrayList<>();
          for (int w = 0; w < 2; w++) {
            ByteString content = content(64 * 1024, i * 2L + w);
            Digest digest = DIGEST_UTIL.compute(content);
            UUID uuid = UUID.randomUUID();
            stages.add(stagePath(digest, uuid)::equals);
            Write write = getWrite(digest, uuid);
            writes.add(write);
            try (OutputStream out = write.getOutput(1, SECONDS, () -> {})) {
              content.substring(0, content.size() / 2).writeTo(out);
            }
          }
          for (Predicate<Path> stage : stages) {
            assertThat(only(streams.opened(stage)).isClosed()).isFalse();
          }
          if (OpenFileDescriptors.canListTargets()) {
            assertThat(OpenFileDescriptors.openUnder(root)).hasSize(writes.size());
          }
          for (Write write : writes) {
            write.reset();
          }
          for (Predicate<Path> stage : stages) {
            assertThat(only(streams.opened(stage)).isClosed()).isTrue();
          }
        });
  }

  @Test
  public void writeResumedReturnsToBaseline() throws Exception {
    // A resumed upload rehashes, appends at the committed size and closes both streams.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(64 * 1024, i);
          Digest digest = DIGEST_UTIL.compute(content);
          UUID uuid = UUID.randomUUID();
          int committed = 24 * 1024;
          Files.write(stagePath(digest, uuid), content.substring(0, committed).toByteArray());
          Write write = getWrite(digest, uuid);
          assertThat(write.getCommittedSize()).isEqualTo(committed);
          try (OutputStream out = write.getOutput(committed, 1, SECONDS, () -> {})) {
            out.write(content.toByteArray(), committed, content.size() - committed);
          }
          assertThat(write.getFuture().get(5, SECONDS)).isEqualTo(digest.getSize());
          try (InputStream in = Files.newInputStream(blobPath(digest))) {
            assertThat(ByteString.readFrom(in)).isEqualTo(content);
          }
          List<Opened> stage = streams.opened(stagePath(digest, uuid)::equals);
          assertThat(stage.stream().map(o -> o.kind).toList())
              .containsExactly(Kind.RESUME_OUTPUT, Kind.INPUT);
          Opened resume = only(stage.stream().filter(o -> o.kind == Kind.RESUME_OUTPUT).toList());
          assertThat(resume.writeCount()).isEqualTo(1);
        });
  }

  /**
   * Starts a disk resume of a write whose first {@code committed} bytes are already staged, with
   * the rehash input faulted by {@code inject}, and requires {@code getOutput} to fail with the
   * expected exception and to close both stage streams and return the reservation.
   */
  private void assertResumeFailureClosesStreams(
      int iteration,
      int committed,
      Class<? extends Exception> expected,
      BiFunction<Predicate<Path>, Integer, Exception> inject)
      throws Exception {
    ByteString content = content(64 * 1024, iteration);
    Digest digest = DIGEST_UTIL.compute(content);
    UUID uuid = UUID.randomUUID();
    Path stagePath = stagePath(digest, uuid);
    byte[] prefix = content.substring(0, committed).toByteArray();
    Files.write(stagePath, prefix);
    Write write = getWrite(digest, uuid);
    assertThat(write.getCommittedSize()).isEqualTo(committed);
    Exception failure = inject.apply(TrackingCasFileStreams.stageOf(uuid), committed);
    long sizeBefore = fileCache.size();

    Exception thrown =
        assertThrows(expected, () -> write.getOutput(committed, 1, SECONDS, () -> {}));

    if (failure != null) {
      assertThat(thrown).isSameInstanceAs(failure);
    }
    List<Opened> stage = streams.opened(stagePath::equals);
    assertThat(stage.stream().map(o -> o.kind).toList())
        .containsExactly(Kind.RESUME_OUTPUT, Kind.INPUT);
    for (Opened o : stage) {
      assertWithMessage("%s", o).that(o.isClosed()).isTrue();
    }
    assertThat(Files.readAllBytes(stagePath)).isEqualTo(prefix);
    assertThat(fileCache.size()).isEqualTo(sizeBefore);
  }

  @Test
  public void writeResumeCopyFailsClosesResumeOutput() throws Exception {
    // A failure while rehashing the committed bytes closes the resume output.
    assertReturnsToBaseline(
        i ->
            assertResumeFailureClosesStreams(
                i,
                /* committed= */ 6,
                IOException.class,
                (stage, committed) -> {
                  IOException failure = new IOException("injected rehash failure");
                  streams.failReadAfter(stage, 3, failure);
                  return failure;
                }));
  }

  @Test
  public void writeResumeShortReadClosesResumeOutput() throws Exception {
    // The rehash input ends before the committed prefix.
    assertReturnsToBaseline(
        i ->
            assertResumeFailureClosesStreams(
                i,
                /* committed= */ 6,
                IllegalStateException.class,
                (stage, committed) -> {
                  streams.endInputAfter(stage, committed - 2);
                  return null;
                }));
  }

  @Test
  public void writeResumeInputCloseFailsClosesResumeOutput() throws Exception {
    // A failing close of the rehash input still closes the resume output.
    assertReturnsToBaseline(
        i ->
            assertResumeFailureClosesStreams(
                i,
                /* committed= */ 6,
                IOException.class,
                (stage, committed) -> {
                  IOException failure = new IOException("injected rehash close failure");
                  streams.failInputClose(stage, failure);
                  return failure;
                }));
  }

  @Test
  public void writeCompletedByOtherUploadResetClosesAbandonedStream() throws Exception {
    // Another upload completing the digest resets the abandoned write.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(64 * 1024, i);
          Digest digest = DIGEST_UTIL.compute(content);
          UUID abandonedUuid = UUID.randomUUID();
          Write abandoned = getWrite(digest, abandonedUuid);
          try (OutputStream out = abandoned.getOutput(1, SECONDS, () -> {})) {
            content.substring(0, content.size() / 2).writeTo(out);
          }
          Opened abandonedStage = only(streams.opened(stagePath(digest, abandonedUuid)::equals));
          assertThat(abandonedStage.isClosed()).isFalse();

          Write winner = getWrite(digest, UUID.randomUUID());
          try (OutputStream out = winner.getOutput(1, SECONDS, () -> {})) {
            content.writeTo(out);
          }
          assertThat(winner.getFuture().get(5, SECONDS)).isEqualTo(digest.getSize());
          // The reset runs on expireService.
          abandonedStage.awaitClosed(5, SECONDS);
        });
  }

  @Test
  public void putAndCopyExternalFailureClosesStream() throws Exception {
    // A failed external fetch cancels and closes the temp file.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(64 * 1024, i);
          Digest digest = DIGEST_UTIL.compute(content);
          int half = content.size() / 2;
          external =
              (compressor, d, offset) ->
                  new InputStream() {
                    long position = offset;

                    @Override
                    public int read() throws IOException {
                      if (position >= half) {
                        throw new IOException("injected external failure");
                      }
                      return content.byteAt((int) position++) & 0xff;
                    }
                  };
          assertThrows(IOException.class, () -> fileCache.put(digest, /* isExecutable= */ false));
          String key = key(digest);
          Opened stage =
              only(streams.opened(p -> p.getFileName().toString().startsWith(key + ".")));
          assertThat(stage.kind).isEqualTo(Kind.OUTPUT);
          assertThat(stage.isClosed()).isTrue();
        });
  }

  @Test
  public void putAdoptingExistingCanonicalFileReturnsToBaseline() throws Exception {
    // Adopting an existing canonical file closes the verification stream.
    assertReturnsToBaseline(
        i -> {
          ByteString content = content(4096, i);
          Digest digest = DIGEST_UTIL.compute(content);
          Path canonicalPath = blobPath(digest);
          Write write = getWrite(digest, UUID.randomUUID());
          try (OutputStream out = write.getOutput(1, SECONDS, () -> {})) {
            content.substring(0, 1).writeTo(out);
            // The canonical file appears without a storage entry, before this write commits.
            Files.write(canonicalPath, content.toByteArray());
            content.substring(1).writeTo(out);
          }
          assertThat(write.getFuture().get(5, SECONDS)).isEqualTo(digest.getSize());
          assertThat(storage.containsKey(key(digest))).isTrue();
          Opened verification = only(streams.opened(canonicalPath::equals));
          assertThat(verification.kind).isEqualTo(Kind.INPUT);
          assertThat(verification.isClosed()).isTrue();
        });
  }

  @Test
  public void resetRacingWriterEndsWithClosedChannel() throws Exception {
    // A writer racing a reset always ends with a ClosedChannelException subtype, never the old
    // unchecked "no bytes written".
    int races = 20;
    int chunk = 4096;
    assertReturnsToBaseline(
        i -> {
          for (int race = 0; race < races; race++) {
            byte[] content = content(1024 * 1024, (long) i * races + race).toByteArray();
            Digest digest = DIGEST_UTIL.compute(ByteString.copyFrom(content));
            Write write = getWrite(digest, UUID.randomUUID());
            OutputStream out = write.getOutput(1, SECONDS, () -> {});
            AtomicLong written = new AtomicLong();
            CountDownLatch resetDone = new CountDownLatch(1);
            FutureTask<Void> writer =
                new FutureTask<>(
                    () -> {
                      int position = 0;
                      // Stop a chunk short, so that the blob cannot complete before the reset.
                      while (position + chunk < content.length) {
                        out.write(content, position, chunk);
                        position += chunk;
                        written.set(position);
                      }
                      resetDone.await();
                      out.write(content, position, 1);
                      return null;
                    });
            Thread thread = new Thread(writer, "racing-writer");
            thread.start();
            try {
              long deadline = System.nanoTime() + SECONDS.toNanos(10);
              while (written.get() == 0 && !writer.isDone() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
              }
              write.reset();
              resetDone.countDown();
              ExecutionException thrown =
                  assertThrows(ExecutionException.class, () -> writer.get(10, SECONDS));
              assertWithMessage("race %s", race)
                  .that(thrown.getCause())
                  .isInstanceOf(ClosedChannelException.class);
            } finally {
              resetDone.countDown();
              thread.interrupt();
              thread.join(SECONDS.toMillis(10));
            }
          }
        });
  }
}
