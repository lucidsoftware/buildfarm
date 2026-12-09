// Copyright 2026 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.worker;

import static build.buildfarm.common.DigestUtil.toDigest;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.shutdownAndAwaitTermination;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Command;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.DirectoryNode;
import build.bazel.remote.execution.v2.FileNode;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.cas.ContentAddressableStorage.Blob;
import build.buildfarm.cas.GrpcCAS;
import build.buildfarm.cas.MemoryCAS;
import build.buildfarm.cas.cfc.CASFileCache;
import build.buildfarm.cas.cfc.DirectoryEntryCFC;
import build.buildfarm.cas.cfc.LegacyDirectoryCFC;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.io.Directories;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.WorkerExecutedMetadata;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.stubbing.Answer;

@RunWith(JUnit4.class)
public class CFCFetchedBytesTest {
  private static final DigestUtil DIGESTS = new DigestUtil(HashFunction.SHA256);

  @Rule public final TemporaryFolder tmp = new TemporaryFolder();

  private final ExecutorService fetchService = Executors.newFixedThreadPool(4);
  private final ExecutorService maintenanceService = Executors.newSingleThreadExecutor();
  private final Map<Digest, ByteString> blobs = new ConcurrentHashMap<>();
  private final AtomicLong sourceBytes = new AtomicLong();
  private final ConcurrentLinkedQueue<Long> sourceOffsets = new ConcurrentLinkedQueue<>();
  private final WorkerEventObserver observer = mock(WorkerEventObserver.class);
  private Path root;
  private CountDownLatch remoteOpened;
  private CountDownLatch releaseRemote;
  private Digest interruptedDigest;
  private boolean retryFirstRead;
  private CASFileCache cache;

  @Before
  public void setUp() throws IOException {
    root = tmp.newFolder().toPath();
    cache = createCache(null);
  }

  private CASFileCache createCache(ContentAddressableStorage delegate) throws IOException {
    CASFileCache result =
        new DirectoryEntryCFC(
            root.resolve("cache"),
            /* maxSizeInBytes= */ 1024 * 1024,
            /* maxEntrySizeInBytes= */ 1024 * 1024,
            /* hexBucketLevels= */ 1,
            maintenanceService,
            directExecutor(),
            new ConcurrentHashMap<>(),
            /* zstdBufferPool= */ null,
            digest -> {},
            digests -> {},
            delegate,
            /* delegateSkipLoad= */ false,
            this::openSource);
    result.initializeRootDirectory();
    return result;
  }

  @After
  public void tearDown() throws IOException {
    if (releaseRemote != null) {
      releaseRemote.countDown();
    }
    assertThat(shutdownAndAwaitTermination(fetchService, 10, SECONDS)).isTrue();
    assertThat(shutdownAndAwaitTermination(maintenanceService, 10, SECONDS)).isTrue();
    if (cache != null && Files.exists(cache.getRoot())) {
      Directories.remove(cache.getRoot(), Files.getFileStore(root));
    }
  }

  private InputStream openSource(Compressor.Value compressor, Digest digest, long offset)
      throws IOException {
    assertThat(compressor).isEqualTo(Compressor.Value.IDENTITY);
    ByteString blob = blobs.get(digest);
    if (blob == null) {
      throw new NoSuchFileException(digest.toString());
    }
    sourceOffsets.add(offset);
    if (remoteOpened != null) {
      remoteOpened.countDown();
      try {
        if (!releaseRemote.await(10, SECONDS)) {
          throw new IOException("Timed out waiting to release the remote source");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException(e);
      }
    }
    return new FilterInputStream(blob.substring((int) offset).newInput()) {
      private boolean deliveredPrefix;

      @Override
      public int read(byte[] bytes, int off, int length) throws IOException {
        if (offset == 0 && digest.equals(interruptedDigest)) {
          if (deliveredPrefix) {
            if (retryFirstRead) {
              throw new IOException(Status.UNAVAILABLE.asException());
            }
            throw new IOException("Permanent source failure");
          }
          length = Math.min(2, length);
          deliveredPrefix = true;
        }
        int read = in.read(bytes, off, length);
        if (read > 0) {
          sourceBytes.addAndGet(read);
        }
        return read;
      }
    };
  }

  private CFCExecFileSystem execFileSystem(boolean linked) throws IOException {
    CFCExecFileSystem fs =
        linked
            ? new CFCLinkExecFileSystem(
                root,
                cache,
                ImmutableMap.of(),
                true,
                ImmutableList.of("inputs"),
                false,
                maintenanceService,
                maintenanceService,
                fetchService,
                observer)
            : new CFCExecFileSystem(
                root,
                cache,
                ImmutableMap.of(),
                false,
                maintenanceService,
                maintenanceService,
                fetchService,
                observer);
    fs.fileStore = Files.getFileStore(root);
    return fs;
  }

  private FileNode input(String name, String content) {
    ByteString bytes = ByteString.copyFromUtf8(content);
    Digest digest = DIGESTS.compute(bytes);
    blobs.put(digest, bytes);
    return FileNode.newBuilder().setName(name).setDigest(toDigest(digest)).build();
  }

  private Path materialize(
      CFCExecFileSystem fs,
      String action,
      WorkerExecutedMetadata.Builder metadata,
      Directory directory,
      boolean linkDirectory)
      throws IOException, InterruptedException {
    Digest digest = DIGESTS.compute(directory);
    if (!linkDirectory) {
      return fs.createExecDir(
          action,
          ImmutableMap.of(toDigest(digest), directory),
          digest,
          Command.getDefaultInstance(),
          null,
          metadata);
    }
    Directory inputRoot =
        Directory.newBuilder()
            .addDirectories(
                DirectoryNode.newBuilder().setName("inputs").setDigest(toDigest(digest)))
            .build();
    Digest inputRootDigest = DIGESTS.compute(inputRoot);
    return fs.createExecDir(
        action,
        ImmutableMap.of(toDigest(inputRootDigest), inputRoot, toDigest(digest), directory),
        inputRootDigest,
        Command.getDefaultInstance(),
        null,
        metadata);
  }

  private void assertFetch(
      CFCExecFileSystem fs,
      String action,
      Directory directory,
      boolean linkDirectory,
      long expectedBytes)
      throws IOException, InterruptedException {
    long before = sourceBytes.get();
    WorkerExecutedMetadata.Builder metadata = WorkerExecutedMetadata.newBuilder();
    Path execDir = materialize(fs, action, metadata, directory, linkDirectory);
    try {
      assertThat(sourceBytes.get() - before).isEqualTo(expectedBytes);
      assertThat(metadata.getFetchedBytes()).isEqualTo(expectedBytes);
      if (linkDirectory) {
        assertThat(Files.isSymbolicLink(execDir.resolve("inputs"))).isTrue();
      }
    } finally {
      fs.destroyExecDir(execDir);
    }
  }

  @Test
  public void coldAndWarmHardlinkedFilesAndLocalExecutableVariant() throws Exception {
    CFCExecFileSystem fs = execFileSystem(true);
    FileNode file = input("file", "hello");
    Directory directory = Directory.newBuilder().addFiles(file).build();
    assertFetch(fs, "cold", directory, false, 5);
    assertFetch(fs, "warm", directory, false, 0);
    assertFetch(
        fs,
        "executable",
        Directory.newBuilder().addFiles(file.toBuilder().setIsExecutable(true)).build(),
        false,
        0);
    assertThat(sourceOffsets).containsExactly(0L);
  }

  @Test
  public void linkedDirectoryMissWithEveryBlobLocal() throws Exception {
    CFCExecFileSystem fs = execFileSystem(true);
    Directory directory = Directory.newBuilder().addFiles(input("warm", "hello")).build();
    assertFetch(fs, "seed", directory, false, 5);
    assertThat(Files.exists(cache.getDirectoryPath(DIGESTS.compute(directory)))).isFalse();
    assertFetch(fs, "allLocal", directory, true, 0);
    assertThat(sourceOffsets).containsExactly(0L);
  }

  @Test
  public void linkedDirectoryMissWithOneColdBlob() throws Exception {
    assertPartiallyWarmDirectory();
  }

  @Test
  public void legacyLinkedDirectoryMissWithOneColdBlob() throws Exception {
    cache =
        new LegacyDirectoryCFC(
            cache.getRoot(),
            /* maxSizeInBytes= */ 1024 * 1024,
            /* maxEntrySizeInBytes= */ 1024 * 1024,
            /* hexBucketLevels= */ 1,
            /* storeFileDirsIndexInMemory= */ true,
            /* execRootFallback= */ false,
            maintenanceService,
            directExecutor(),
            new ConcurrentHashMap<>(),
            LegacyDirectoryCFC.DEFAULT_DIRECTORIES_INDEX_NAME,
            /* zstdBufferPool= */ null,
            digest -> {},
            digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            this::openSource);
    cache.initializeRootDirectory();
    assertPartiallyWarmDirectory();
  }

  private void assertPartiallyWarmDirectory() throws Exception {
    CFCExecFileSystem fs = execFileSystem(true);
    FileNode warm = input("warm", "hello");
    FileNode cold = input("cold", "new data");
    assertFetch(fs, "seed", Directory.newBuilder().addFiles(warm).build(), false, 5);
    assertFetch(
        fs, "partiallyWarm", Directory.newBuilder().addFiles(cold).addFiles(warm).build(), true, 8);
    assertThat(sourceOffsets).containsExactly(0L, 0L);
  }

  @Test
  public void localAndRemoteStorageDelegatesAreDistinguished() throws Exception {
    FileNode warm = input("warm", "hello");
    FileNode cold = input("cold", "new data");
    Digest remoteDigest = DIGESTS.toDigest(cold.getDigest());
    GrpcCAS remote = mock(GrpcCAS.class);
    when(remote.newInputForMaterialization(eq(remoteDigest), eq(0L), any())).thenCallRealMethod();
    when(remote.newInput(Compressor.Value.IDENTITY, remoteDigest, 0))
        .thenAnswer(ignored -> openSource(Compressor.Value.IDENTITY, remoteDigest, 0));
    MemoryCAS memory = new MemoryCAS(1024, digest -> {}, remote);
    Digest localDigest = DIGESTS.toDigest(warm.getDigest());
    memory.put(new Blob(blobs.get(localDigest), localDigest));
    cache = createCache(memory);

    assertFetch(
        execFileSystem(true),
        "warmDelegate",
        Directory.newBuilder().addFiles(cold).addFiles(warm).build(),
        true,
        8);
    assertThat(sourceOffsets).containsExactly(0L);
  }

  @Test
  public void concurrentDirectoryLinksChargeOnlyTheSharedFetchOwner() throws Exception {
    assertSharedFetchOwner(true);
  }

  @Test
  public void concurrentHardlinksChargeOnlyTheSharedFetchOwner() throws Exception {
    assertSharedFetchOwner(false);
  }

  private void assertSharedFetchOwner(boolean linkDirectory) throws Exception {
    cache = spy(cache);
    CFCExecFileSystem fs = execFileSystem(true);
    Directory directory = Directory.newBuilder().addFiles(input("shared", "hello")).build();
    remoteOpened = new CountDownLatch(1);
    releaseRemote = new CountDownLatch(1);
    CountDownLatch followerJoined = new CountDownLatch(1);
    AtomicInteger fetchRequests = new AtomicInteger();
    Answer<Object> signalSecondRequest =
        invocation -> {
          Object future = invocation.callRealMethod();
          if (fetchRequests.incrementAndGet() == 2) {
            followerJoined.countDown();
          }
          return future;
        };
    if (linkDirectory) {
      doAnswer(signalSecondRequest)
          .when(cache)
          .putDirectory(eq(DIGESTS.compute(directory)), any(), eq(fetchService), any());
    } else {
      Digest blobDigest = DIGESTS.toDigest(directory.getFiles(0).getDigest());
      doAnswer(signalSecondRequest)
          .when(cache)
          .put(eq(blobDigest), eq(false), eq(fetchService), any());
    }
    WorkerExecutedMetadata.Builder owner = WorkerExecutedMetadata.newBuilder();
    WorkerExecutedMetadata.Builder follower = WorkerExecutedMetadata.newBuilder();
    try (ExecutorService actions = Executors.newFixedThreadPool(2)) {
      Future<Path> ownerPath =
          actions.submit(() -> materialize(fs, "owner", owner, directory, linkDirectory));
      Future<Path> followerPath;
      try {
        assertThat(remoteOpened.await(10, SECONDS)).isTrue();
        followerPath =
            actions.submit(() -> materialize(fs, "follower", follower, directory, linkDirectory));
        assertThat(followerJoined.await(10, SECONDS)).isTrue();
      } finally {
        releaseRemote.countDown();
      }
      fs.destroyExecDir(ownerPath.get(10, SECONDS));
      fs.destroyExecDir(followerPath.get(10, SECONDS));
    }
    assertThat(sourceOffsets).containsExactly(0L);
    assertThat(sourceBytes.get()).isEqualTo(5);
    assertThat(owner.getFetchedBytes()).isEqualTo(sourceBytes.get());
    assertThat(follower.getFetchedBytes()).isEqualTo(0);
  }

  @Test
  public void nonLinkedCopyAndResumedReadUseActualRemoteBytes() throws Exception {
    CFCExecFileSystem fs = execFileSystem(false);
    Directory directory = Directory.newBuilder().addFiles(input("file", "hello")).build();
    interruptedDigest = DIGESTS.toDigest(directory.getFiles(0).getDigest());
    retryFirstRead = true;
    assertFetch(fs, "resumed", directory, false, 5);
    assertThat(sourceOffsets).containsExactly(0L, 2L).inOrder();
    assertFetch(fs, "warmCopy", directory, false, 0);
  }

  @Test
  public void terminalPartialFailureDoesNotChargeTheBlob() throws Exception {
    CFCExecFileSystem fs = execFileSystem(false);
    FileNode partial = input("partial", "hello");
    interruptedDigest = DIGESTS.toDigest(partial.getDigest());
    Directory directory =
        Directory.newBuilder().addFiles(input("complete", "good")).addFiles(partial).build();
    WorkerExecutedMetadata.Builder metadata = WorkerExecutedMetadata.newBuilder();
    assertThrows(
        ExecDirException.class, () -> materialize(fs, "failed", metadata, directory, false));
    assertThat(sourceBytes.get()).isEqualTo(6);
    assertThat(metadata.getFetchedBytes()).isEqualTo(4);
  }
}
