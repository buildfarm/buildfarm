// Copyright 2020-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.cas.cfc;

import static build.buildfarm.cas.ContentAddressableStorage.POPULATE_SIZE_FOR_HASH;
import static build.buildfarm.common.io.Utils.getInterruptiblyOrIOException;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.shutdownAndAwaitTermination;
import static java.lang.Thread.State.TERMINATED;
import static java.lang.Thread.State.WAITING;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.DirectoryNode;
import build.bazel.remote.execution.v2.FileNode;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.cas.ContentAddressableStorage.Blob;
import build.buildfarm.cas.DigestMismatchException;
import build.buildfarm.cas.cfc.CASFileCache.CancellableOutputStream;
import build.buildfarm.cas.cfc.CASFileCache.Entry;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.Write;
import build.buildfarm.common.Write.NullWrite;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.common.io.Directories;
import build.buildfarm.common.io.EvenMoreFiles;
import build.buildfarm.common.io.FeedbackOutputStream;
import build.buildfarm.v1test.Digest;
import com.github.luben.zstd.Zstd;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.stubbing.Answer;

class CASFileCacheTest {
  private final DigestUtil DIGEST_UTIL = new DigestUtil(HashFunction.SHA256);

  private CASFileCache fileCache;
  private final Path root;
  private Map<Digest, ByteString> blobs;
  private FixedBufferPool zstdBufferPool;
  private ExecutorService putService;

  @Mock private Consumer<Digest> onPut;

  @Mock private Consumer<Iterable<Digest>> onExpire;

  @Mock private ContentAddressableStorage delegate;

  private ExecutorService expireService;

  private ConcurrentMap<String, Entry> storage;

  protected CASFileCacheTest(Path fileSystemRoot) {
    this.root = fileSystemRoot.resolve("cache");
  }

  private static final long TEST_BLOCK_SIZE = 4096;

  // Convenience method to call estimateSizeOnDisk with the test's block size
  private static long estimateSizeOnDisk(long logicalSize) {
    return CASFileCache.estimateSizeOnDisk(logicalSize, TEST_BLOCK_SIZE, /* isHardlink= */ false);
  }

  @Before
  public void setUp() throws IOException, InterruptedException {
    MockitoAnnotations.initMocks(this);
    when(delegate.getWrite(
            any(Compressor.Value.class),
            any(Digest.class),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(new NullWrite());
    when(delegate.newInput(any(Compressor.Value.class), any(Digest.class), any(Long.class)))
        .thenThrow(new NoSuchFileException("null sink delegate"));
    doAnswer(
            (Answer<Iterable<Digest>>)
                invocation -> {
                  return (Iterable<Digest>) invocation.getArguments()[0];
                })
        .when(delegate)
        .findMissingBlobs(any(Iterable.class), any(DigestFunction.Value.class));
    blobs = Maps.newHashMap();
    putService = newSingleThreadExecutor();
    storage = Maps.newConcurrentMap();
    expireService = newSingleThreadExecutor();
    // A single buffer, and a borrow timeout of zero, so that one open zstd write exhausts the
    // pool and the next borrow fails at once. Every other test here writes IDENTITY and never
    // touches it.
    zstdBufferPool = new FixedBufferPool(/* capacity= */ 1, Duration.ZERO);
    fileCache =
        new DirectoryEntryCFC(
            root,
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            storage,
            zstdBufferPool,
            onPut,
            onExpire,
            delegate,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              ByteString content = blobs.get(digest);
              if (content == null) {
                return fileCache.newTransparentInput(compressor, digest, offset);
              }
              checkArgument(compressor == Compressor.Value.IDENTITY);
              return content.substring((int) offset).newInput();
            });
    // do this so that we can remove the cache root dir
    fileCache.initializeRootDirectory();
    // Force a known block size so tests are more hermetic and don't depend on the host filesystem
    fileCache.setBlockSizeForTesting(TEST_BLOCK_SIZE);
  }

  @After
  public void tearDown() throws IOException, InterruptedException {
    FileStore fileStore = Files.getFileStore(root);
    // bazel appears to have a problem with us creating directories under
    // windows that are marked as no-delete. clean up after ourselves with
    // our utils
    if (!shutdownAndAwaitTermination(putService, 1, SECONDS)) {
      throw new RuntimeException("could not shut down put service");
    }
    if (!shutdownAndAwaitTermination(expireService, 1, SECONDS)) {
      throw new RuntimeException("could not shut down expire service");
    }
    zstdBufferPool.close();
    Directories.remove(root, fileStore);
  }

  @Test
  public void putCreatesFile() throws IOException, InterruptedException {
    ByteString blob = ByteString.copyFromUtf8("Hello, World");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    blobs.put(blobDigest, blob);
    Path path = fileCache.put(blobDigest, false).path();
    assertThat(Files.exists(path)).isTrue();
  }

  @Test(expected = IllegalStateException.class)
  public void putEmptyFileThrowsIllegalStateException() throws IOException, InterruptedException {
    InputStreamFactory mockInputStreamFactory = mock(InputStreamFactory.class);
    ByteString blob = ByteString.copyFromUtf8("");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    // supply an empty input stream if called for test clarity
    when(mockInputStreamFactory.newInput(Compressor.Value.IDENTITY, blobDigest, /* offset= */ 0))
        .thenReturn(ByteString.EMPTY.newInput());
    try {
      fileCache.put(blobDigest, false);
    } finally {
      verifyNoInteractions(mockInputStreamFactory);
    }
  }

  @Test
  public void putCreatesExecutable() throws IOException, InterruptedException {
    ByteString blob = ByteString.copyFromUtf8("executable");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    blobs.put(blobDigest, blob);
    Path path = fileCache.put(blobDigest, true).path();
    assertThat(Files.isExecutable(path)).isTrue();
  }

  @Test
  public void putDirectoryCreatesTree() throws IOException, InterruptedException {
    ByteString file = ByteString.copyFromUtf8("Peanut Butter");
    Digest fileDigest = DIGEST_UTIL.compute(file);
    blobs.put(fileDigest, file);
    Directory subDirectory = Directory.getDefaultInstance();
    Digest subdirDigest = DIGEST_UTIL.compute(subDirectory);
    Directory directory =
        Directory.newBuilder()
            .addFiles(
                FileNode.newBuilder()
                    .setName("file")
                    .setDigest(DigestUtil.toDigest(fileDigest))
                    .build())
            .addDirectories(
                DirectoryNode.newBuilder()
                    .setName("subdir")
                    .setDigest(DigestUtil.toDigest(subdirDigest))
                    .build())
            .build();
    Digest dirDigest = DIGEST_UTIL.compute(directory);
    Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex =
        ImmutableMap.of(
            DigestUtil.toDigest(dirDigest), directory,
            DigestUtil.toDigest(subdirDigest), subDirectory);
    Path dirPath =
        getInterruptiblyOrIOException(
                fileCache.putDirectory(dirDigest, directoriesIndex, putService))
            .path();
    assertThat(Files.isDirectory(dirPath)).isTrue();
    assertThat(Files.exists(dirPath.resolve("file"))).isTrue();
    assertThat(Files.isDirectory(dirPath.resolve("subdir"))).isTrue();
  }

  @Test
  public void putDirectoryIOExceptionRollsBack() throws IOException, InterruptedException {
    ByteString file = ByteString.copyFromUtf8("Peanut Butter");
    Digest fileDigest = DIGEST_UTIL.compute(file);
    // omitting blobs.put to incur IOException
    Directory subDirectory = Directory.getDefaultInstance();
    Digest subdirDigest = DIGEST_UTIL.compute(subDirectory);
    Directory directory =
        Directory.newBuilder()
            .addFiles(
                FileNode.newBuilder()
                    .setName("file")
                    .setDigest(DigestUtil.toDigest(fileDigest))
                    .build())
            .addDirectories(
                DirectoryNode.newBuilder()
                    .setName("subdir")
                    .setDigest(DigestUtil.toDigest(subdirDigest))
                    .build())
            .build();
    Digest dirDigest = DIGEST_UTIL.compute(directory);
    Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex =
        ImmutableMap.of(
            DigestUtil.toDigest(dirDigest), directory,
            DigestUtil.toDigest(subdirDigest), subDirectory);
    boolean exceptionHandled = false;
    try {
      getInterruptiblyOrIOException(
          fileCache.putDirectory(dirDigest, directoriesIndex, putService));
    } catch (PutDirectoryException e) {
      exceptionHandled = true;
    }
    assertThat(exceptionHandled).isTrue();
    assertThat(Files.exists(fileCache.getDirectoryPath(dirDigest))).isFalse();
  }

  @Test
  public void putDirectoryDoesNotPublishAfterContextCancellation() throws Exception {
    ByteString file = ByteString.copyFromUtf8("Peanut Butter");
    Digest fileDigest = DIGEST_UTIL.compute(file);
    Directory directory =
        Directory.newBuilder()
            .addFiles(
                FileNode.newBuilder()
                    .setName("file")
                    .setDigest(DigestUtil.toDigest(fileDigest))
                    .build())
            .build();
    Digest directoryDigest = DIGEST_UTIL.compute(directory);
    Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex =
        ImmutableMap.of(DigestUtil.toDigest(directoryDigest), directory);
    CountDownLatch fileReadStarted = new CountDownLatch(1);
    CountDownLatch releaseFileRead = new CountDownLatch(1);
    DirectoryEntryCFC directoryCache =
        new DirectoryEntryCFC(
            root.resolve("directory-entry"),
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            directExecutor(),
            Maps.newConcurrentMap(),
            zstdBufferPool,
            onPut,
            onExpire,
            delegate,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              assertThat(compressor).isEqualTo(Compressor.Value.IDENTITY);
              assertThat(digest).isEqualTo(fileDigest);
              return new InputStream() {
                private final InputStream delegate = file.substring((int) offset).newInput();

                @Override
                public int read() throws IOException {
                  awaitRelease();
                  return delegate.read();
                }

                @Override
                public int read(byte[] buffer, int off, int len) throws IOException {
                  awaitRelease();
                  return delegate.read(buffer, off, len);
                }

                private void awaitRelease() throws IOException {
                  fileReadStarted.countDown();
                  try {
                    releaseFileRead.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                  }
                }
              };
            });
    directoryCache.initializeRootDirectory();

    Context.CancellableContext context = Context.current().withCancellation();
    Context previous = context.attach();
    try {
      ListenableFuture<CASFileCache.PathResult> directoryFuture =
          directoryCache.putDirectory(directoryDigest, directoriesIndex, putService);
      assertThat(fileReadStarted.await(5, SECONDS)).isTrue();

      context.cancel(null);
      releaseFileRead.countDown();

      assertThrows(ExecutionException.class, () -> directoryFuture.get(5, SECONDS));
      assertThat(Files.exists(directoryCache.getDirectoryPath(directoryDigest))).isFalse();
    } finally {
      context.detach(previous);
      context.cancel(null);
      releaseFileRead.countDown();
    }
  }

  @Test
  public void putDirectoryDoesNotPublishAfterOwnerContextCancellation() throws Exception {
    Directory childDirectory = Directory.getDefaultInstance();
    Digest childDirectoryDigest = DIGEST_UTIL.compute(childDirectory);
    Directory directory =
        Directory.newBuilder()
            .addDirectories(
                DirectoryNode.newBuilder()
                    .setName("child")
                    .setDigest(DigestUtil.toDigest(childDirectoryDigest))
                    .build())
            .build();
    Digest directoryDigest = DIGEST_UTIL.compute(directory);
    Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex =
        ImmutableMap.of(
            DigestUtil.toDigest(directoryDigest), directory,
            DigestUtil.toDigest(childDirectoryDigest), childDirectory);
    DirectoryEntryCFC directoryCache =
        new DirectoryEntryCFC(
            root.resolve("directory-entry"),
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            directExecutor(),
            Maps.newConcurrentMap(),
            zstdBufferPool,
            onPut,
            onExpire,
            delegate,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              throw new AssertionError("an empty directory should not fetch a file");
            });
    directoryCache.initializeRootDirectory();

    QueuedExecutorService service = new QueuedExecutorService();
    Path directoryPath = directoryCache.getDirectoryPath(directoryDigest);
    Context.CancellableContext context = Context.current().withCancellation();
    Context previous = context.attach();
    ListenableFuture<CASFileCache.PathResult> directoryFuture =
        directoryCache.putDirectory(directoryDigest, directoriesIndex, service);
    context.detach(previous);
    Path temporaryDirectory;
    try (DirectoryStream<Path> paths =
        Files.newDirectoryStream(
            directoryPath.getParent(), directoryPath.getFileName() + ".tmp.*")) {
      temporaryDirectory = Iterables.getOnlyElement(paths);
    }

    // Empty directories queue only fetch completion and limited before the rename continuation.
    service.runNext();
    service.runNext();
    assertThat(Files.isDirectory(temporaryDirectory.resolve("child"))).isTrue();

    context.cancel(null);
    service.runAll();

    assertThat(directoryFuture.isDone()).isTrue();
    assertThrows(ExecutionException.class, directoryFuture::get);
    assertThat(Files.exists(directoryPath)).isFalse();
    assertThat(Files.exists(temporaryDirectory)).isFalse();
  }

  @Test
  public void putDirectorySharedFetchDoesNotPublishAfterOwnerContextCancellation()
      throws Exception {
    ByteString file = ByteString.copyFromUtf8("Peanut Butter");
    Digest fileDigest = DIGEST_UTIL.compute(file);
    Directory directory =
        Directory.newBuilder()
            .addFiles(
                FileNode.newBuilder()
                    .setName("file")
                    .setDigest(DigestUtil.toDigest(fileDigest))
                    .build())
            .build();
    Digest directoryDigest = DIGEST_UTIL.compute(directory);
    Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex =
        ImmutableMap.of(DigestUtil.toDigest(directoryDigest), directory);
    java.util.concurrent.CountDownLatch fileReadStarted =
        new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch releaseFileRead =
        new java.util.concurrent.CountDownLatch(1);
    AtomicInteger inputStreams = new AtomicInteger();
    DirectoryEntryCFC directoryCache =
        new DirectoryEntryCFC(
            root.resolve("directory-entry"),
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            directExecutor(),
            Maps.newConcurrentMap(),
            zstdBufferPool,
            onPut,
            onExpire,
            delegate,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              assertThat(compressor).isEqualTo(Compressor.Value.IDENTITY);
              assertThat(digest).isEqualTo(fileDigest);
              inputStreams.incrementAndGet();
              return new InputStream() {
                private final InputStream delegate = file.substring((int) offset).newInput();

                @Override
                public int read() throws IOException {
                  awaitRelease();
                  return delegate.read();
                }

                @Override
                public int read(byte[] buffer, int off, int len) throws IOException {
                  awaitRelease();
                  return delegate.read(buffer, off, len);
                }

                private void awaitRelease() throws IOException {
                  fileReadStarted.countDown();
                  try {
                    releaseFileRead.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                  }
                }
              };
            });
    directoryCache.initializeRootDirectory();

    Context.CancellableContext context = Context.current().withCancellation();
    Context previous = context.attach();
    boolean attached = true;
    try {
      ListenableFuture<CASFileCache.PathResult> ownerFuture =
          directoryCache.putDirectory(directoryDigest, directoriesIndex, putService);
      assertThat(fileReadStarted.await(5, SECONDS)).isTrue();

      context.detach(previous);
      attached = false;
      ListenableFuture<CASFileCache.PathResult> followerFuture =
          directoryCache.putDirectory(directoryDigest, directoriesIndex, putService);
      assertThat(inputStreams.get()).isEqualTo(1);
      assertThat(followerFuture.isDone()).isFalse();

      context.cancel(null);
      releaseFileRead.countDown();

      assertThrows(ExecutionException.class, () -> ownerFuture.get(5, SECONDS));
      assertThrows(ExecutionException.class, () -> followerFuture.get(5, SECONDS));
      assertThat(Files.exists(directoryCache.getDirectoryPath(directoryDigest))).isFalse();
    } finally {
      if (attached) {
        context.detach(previous);
      }
      context.cancel(null);
      releaseFileRead.countDown();
    }
  }

  @Test
  public void expireUnreferencedEntryRemovesBlobFile() throws IOException, InterruptedException {
    byte[] bigData = new byte[22000]; // on-disk: 24576 bytes (6 blocks), fills the 24576-byte cache
    ByteString bigBlob = ByteString.copyFrom(bigData);
    Digest bigDigest = DIGEST_UTIL.compute(bigBlob);
    blobs.put(bigDigest, bigBlob);
    Path bigPath = fileCache.put(bigDigest, false).path();

    decrementReference(bigPath);

    byte[] strawData = new byte[30]; // on-disk: 4096, takes us beyond 24576-byte cache limit
    ByteString strawBlob = ByteString.copyFrom(strawData);
    Digest strawDigest = DIGEST_UTIL.compute(strawBlob);
    blobs.put(strawDigest, strawBlob);
    Path strawPath = fileCache.put(strawDigest, false).path();

    assertThat(Files.exists(bigPath)).isFalse();
    assertThat(Files.exists(strawPath)).isTrue();
  }

  @Test
  public void startEmptyCas() throws Exception {
    // start the file cache with no files.
    // the cache should start without any initial files in the cache.
    fileCache.start(false).get();

    assertThat(storage).isEmpty();
  }

  @Test
  public void cacheLoadProgressReportsCompletedEntries() {
    CASFileCache.CacheLoadProgress progress =
        new CASFileCache.CacheLoadProgress("Scanning cache root", 4);

    progress.complete();
    progress.complete();

    assertThat(progress.message()).isEqualTo("Scanning cache root: 2/4 entries complete (50.0%)");
  }

  @Test
  public void cacheLoadProgressReportsEmptyPhaseAsComplete() {
    CASFileCache.CacheLoadProgress progress =
        new CASFileCache.CacheLoadProgress("Deleting invalid files", 0);

    assertThat(progress.message())
        .isEqualTo("Deleting invalid files: 0/0 entries complete (100.0%)");
  }

  @Test
  public void startCasAssumeDirectory() throws Exception {
    // create a "_dir" file on the root
    Path path = root.resolve("foobar_dir");
    ByteString blob = ByteString.copyFromUtf8("content");
    Files.write(path, blob.toByteArray());

    // start the CAS with a file whose name indicates its a directory
    // the cache should start and consider it a compute directory
    fileCache.start(false).get();

    // check the current state to ensure no files were processed
    assertThat(Files.exists(path)).isFalse();
    assertThat(storage).isEmpty();
  }

  @Test
  public void startLoadsExistingBlob() throws Exception {
    FileStore fileStore = Files.getFileStore(root);
    ByteString blob = ByteString.copyFromUtf8("blob");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    Path path = fileCache.getPath(blobDigest, fileCache.getKey(blobDigest, false));
    Path execPath = fileCache.getPath(blobDigest, fileCache.getKey(blobDigest, true));
    Files.write(path, blob.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(path, false, fileStore);
    Files.write(execPath, blob.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(execPath, true, fileStore);

    fileCache.start(false).get();

    assertThat(storage.size()).isEqualTo(2);

    // explicitly not providing blob via blobs, this would throw if fetched from factory
    //
    // FIXME https://github.com/google/truth/issues/285 assertThat(Path) is ambiguous
    assertThat(fileCache.put(blobDigest, false).path().equals(path)).isTrue();
    assertThat(fileCache.put(blobDigest, true).path().equals(execPath)).isTrue();
  }

  @Test
  public void startLoadsExistingBlobWithBlockAlignedSize() throws Exception {
    // Simulate a restart: write blobs directly to disk, then start() the cache.
    // Verify that sizeInBytes reflects block-aligned on-disk sizes, not logical sizes.
    FileStore fileStore = Files.getFileStore(root);

    // Two blobs with different sizes, both smaller than one block.
    ByteString blob1 = ByteString.copyFromUtf8("small");
    Digest digest1 = DIGEST_UTIL.compute(blob1);
    Path path1 = fileCache.getPath(digest1, fileCache.getKey(digest1, false));
    Files.write(path1, blob1.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(path1, false, fileStore);

    ByteString blob2 = ByteString.copyFromUtf8("another small blob");
    Digest digest2 = DIGEST_UTIL.compute(blob2);
    Path path2 = fileCache.getPath(digest2, fileCache.getKey(digest2, false));
    Files.write(path2, blob2.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(path2, false, fileStore);

    fileCache.start(false).get();

    assertThat(storage.size()).isEqualTo(2);
    // Account using the filesystem block size discovered during start(). This varies by platform
    // (for example, the Windows CI filesystem reports 512-byte blocks).
    assertThat(fileCache.size())
        .isEqualTo(
            CASFileCache.estimateSizeOnDisk(
                    blob1.size(), fileCache.blockSize, /* isHardlink= */ false)
                + CASFileCache.estimateSizeOnDisk(
                    blob2.size(), fileCache.blockSize, /* isHardlink= */ false));
  }

  @Test
  public void startSkipsLoadingExistingBlob() throws Exception {
    FileStore fileStore = Files.getFileStore(root);
    ByteString blob = ByteString.copyFromUtf8("blob");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    Path path = fileCache.getPath(blobDigest, fileCache.getKey(blobDigest, false));
    Path execPath = fileCache.getPath(blobDigest, fileCache.getKey(blobDigest, true));
    Files.write(path, blob.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(path, false, fileStore);
    Files.write(execPath, blob.toByteArray());
    EvenMoreFiles.setReadOnlyPerms(execPath, true, fileStore);

    fileCache.start(/* skipLoad= */ true).get();

    // check the current state to ensure our two files were processed
    assertThat(storage).isEmpty();
    assertThat(Files.exists(path)).isFalse();
    assertThat(Files.exists(execPath)).isFalse();
  }

  @Test
  public void startRemovesInvalidEntries() throws Exception {
    Path tooFewComponents = root.resolve("00").resolve("toofewcomponents");
    Path tooManyComponents = root.resolve("00").resolve("too_many_components_here");
    Path invalidDigest = root.resolve("00").resolve("digest");
    ByteString validBlob = ByteString.copyFromUtf8("valid");
    Digest validDigest = DIGEST_UTIL.compute(ByteString.copyFromUtf8("valid"));
    Path invalidExec =
        fileCache.getPath(validDigest, CASFileCache.getKey(validDigest, false) + "_regular");

    Files.write(tooFewComponents, ImmutableList.of("Too Few Components"), StandardCharsets.UTF_8);
    Files.write(tooManyComponents, ImmutableList.of("Too Many Components"), StandardCharsets.UTF_8);
    Files.write(invalidDigest, ImmutableList.of("Digest is not valid"), StandardCharsets.UTF_8);
    Files.write(
        invalidExec, validBlob.toByteArray()); // content would match but for invalid exec field

    fileCache.start(/* skipLoad= */ false).get();

    assertThat(Files.exists(tooFewComponents)).isFalse();
    assertThat(Files.exists(tooManyComponents)).isFalse();
    assertThat(Files.exists(invalidDigest)).isFalse();
    assertThat(Files.exists(invalidExec)).isFalse();
  }

  @Test
  public void newInputRemovesNonExistentEntry() throws IOException, InterruptedException {
    Digest nonexistentDigest = DIGEST_UTIL.compute(ByteString.copyFromUtf8("file does not exist"));
    String nonexistentKey = fileCache.getKey(nonexistentDigest, false);
    Entry entry = new Entry(nonexistentKey, 1, Deadline.after(10, SECONDS));
    entry.before = entry;
    entry.after = entry;
    storage.put(nonexistentKey, entry);
    NoSuchFileException noSuchFileException = null;
    try (InputStream ignored =
        fileCache.newInput(Compressor.Value.IDENTITY, nonexistentDigest, 0)) {
      fail("should not get here");
    } catch (NoSuchFileException e) {
      noSuchFileException = e;
    }

    assertThat(noSuchFileException).isNotNull();
    assertThat(storage.containsKey(nonexistentKey)).isFalse();
  }

  @Test
  public void expireEntryWaitsForUnreferencedEntry()
      throws ExecutionException, IOException, InterruptedException {
    byte[] bigData = new byte[22000]; // on-disk: 24576 bytes (6 blocks), fills the 24576-byte cache
    Arrays.fill(bigData, (byte) 1);
    ByteString bigContent = ByteString.copyFrom(bigData);
    Digest bigDigest = DIGEST_UTIL.compute(bigContent);
    blobs.put(bigDigest, bigContent);
    Path bigPath = fileCache.put(bigDigest, /* isExecutable= */ false).path();

    AtomicBoolean started = new AtomicBoolean(false);
    ExecutorService service = newSingleThreadExecutor();
    Future<Void> putFuture =
        service.submit(
            () -> {
              started.set(true);
              ByteString content = ByteString.copyFromUtf8("CAS Would Exceed Max Size");
              Digest digest = DIGEST_UTIL.compute(content);
              blobs.put(digest, content);
              fileCache.put(digest, /* isExecutable= */ false);
              return null;
            });
    while (!started.get()) {
      MICROSECONDS.sleep(1);
    }
    // minimal test to ensure that we're blocked
    assertThat(putFuture.isDone()).isFalse();
    decrementReference(bigPath);
    try {
      putFuture.get();
    } finally {
      if (!shutdownAndAwaitTermination(service, 1, SECONDS)) {
        throw new RuntimeException("could not shut down service");
      }
    }
  }

  @Test
  public void waitForLastUnreferencedEntrySkipsWalkAtInfoLevel()
      throws ExecutionException, IOException, InterruptedException {
    try (LogCapture capture = new LogCapture(CASFileCache.class, Level.INFO)) {
      runOverflowingPutAndAwaitWaitCycle(capture);

      List<LogRecord> records = capture.snapshot();
      assertThat(records).isNotEmpty();
      // Production path emits only the new lightweight INFO summary; the detailed walk
      // (header / per-unreferenced-entry / min/max summary) is now FINE-only and must
      // not appear at INFO.
      assertThat(records.stream().anyMatch(r -> formatted(r).contains("waiting:"))).isTrue();
      assertThat(records.stream().noneMatch(r -> formatted(r).contains("header("))).isTrue();
      assertThat(records.stream().noneMatch(r -> formatted(r).contains("unreferenced entry(")))
          .isTrue();
      assertThat(
              records.stream().noneMatch(r -> formatted(r).contains("unreferenced list is empty")))
          .isTrue();
    }
  }

  @Test
  public void waitForLastUnreferencedEntryEmitsDetailAtFineLevel()
      throws ExecutionException, IOException, InterruptedException {
    try (LogCapture capture = new LogCapture(CASFileCache.class, Level.FINE)) {
      runOverflowingPutAndAwaitWaitCycle(capture);

      List<LogRecord> records = capture.snapshot();
      assertThat(records).isNotEmpty();
      // FINE level reproduces the original detailed walk: a "header(" line per
      // iteration plus a "unreferenced list is empty ... min(..) max(..)" summary
      // per iteration. Production INFO summary line must NOT appear at FINE because
      // the two paths are mutually exclusive.
      assertThat(records.stream().anyMatch(r -> formatted(r).contains("header("))).isTrue();
      assertThat(
              records.stream().anyMatch(r -> formatted(r).contains("unreferenced list is empty")))
          .isTrue();
      assertThat(records.stream().noneMatch(r -> formatted(r).contains("waiting:"))).isTrue();
    }
  }

  // Fills the cache with one referenced entry, then submits a second put that will park
  // inside waitForLastUnreferencedEntry (LRU is empty while the first entry is held).
  // Awaits at least one captured log record so the assertions see the wait-cycle output,
  // then releases the held entry and drains the put.
  private void runOverflowingPutAndAwaitWaitCycle(LogCapture capture)
      throws ExecutionException, IOException, InterruptedException {
    // Six 4096-byte blocks fill the 24576-byte cache, forcing the next put to wait.
    byte[] bigData = new byte[22000];
    ByteString bigBlob = ByteString.copyFrom(bigData);
    Digest bigDigest = DIGEST_UTIL.compute(bigBlob);
    blobs.put(bigDigest, bigBlob);
    Path bigPath = fileCache.put(bigDigest, /* isExecutable= */ false).path();

    ExecutorService service = newSingleThreadExecutor();
    Future<Void> putFuture =
        service.submit(
            () -> {
              ByteString content = ByteString.copyFromUtf8("CAS Would Exceed Max Size");
              Digest digest = DIGEST_UTIL.compute(content);
              blobs.put(digest, content);
              fileCache.put(digest, /* isExecutable= */ false);
              return null;
            });
    try {
      capture.awaitRecord(SECONDS.toNanos(5));
      decrementReference(bigPath);
      putFuture.get();
    } finally {
      if (!shutdownAndAwaitTermination(service, 1, SECONDS)) {
        throw new RuntimeException("could not shut down service");
      }
    }
  }

  @Test
  public void waitForLastUnreferencedEntryStillThrowsWhenStorageEmpty()
      throws InterruptedException {
    // Storage starts empty in the test fixture; the LRU header is unlinked so the
    // method enters the wait loop and immediately throws on the empty-storage check.
    IllegalStateException thrown = null;
    synchronized (fileCache) {
      try {
        fileCache.waitForLastUnreferencedEntry(1024L);
      } catch (IllegalStateException e) {
        thrown = e;
      }
    }
    assertThat(thrown).isNotNull();
    assertThat(thrown).hasMessageThat().contains("there are no keys to wait for expiration on");
  }

  @Test
  public void waitForLastUnreferencedEntryExitsOnSizeDropBelowLimit()
      throws IOException, InterruptedException {
    // Keep the only stored entry referenced so eviction has no LRU candidate.
    byte[] bigData = new byte[1000];
    ByteString bigBlob = ByteString.copyFrom(bigData);
    Digest bigDigest = DIGEST_UTIL.compute(bigBlob);
    blobs.put(bigDigest, bigBlob);
    Path bigPath = fileCache.put(bigDigest, /* isExecutable= */ false).path();

    // An unfinished write reserves the remaining five blocks without adding an LRU entry.
    Digest incompleteDigest = DIGEST_UTIL.compute(ByteString.copyFrom(new byte[20000]));
    CancellableOutputStream incompleteOut =
        (CancellableOutputStream) getWrite(incompleteDigest).getOutput(1, SECONDS, () -> {});
    assertThat(fileCache.size()).isEqualTo(fileCache.maxSize());

    ByteString content = ByteString.copyFromUtf8("CAS Would Exceed Max Size");
    Digest digest = DIGEST_UTIL.compute(content);
    blobs.put(digest, content);

    AtomicReference<Path> result = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    Thread caller =
        new Thread(
            () -> {
              try {
                result.set(fileCache.put(digest, /* isExecutable= */ false).path());
              } catch (Throwable t) {
                error.set(t);
              }
            });
    caller.start();
    boolean cancelled = false;
    try {
      // The new put reserves a block, then waits because all stored entries are referenced.
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (caller.getState() != WAITING && System.nanoTime() < deadline) {
        Thread.yield();
      }
      assertThat(caller.getState()).isEqualTo(WAITING);
      synchronized (fileCache) {
        assertThat(fileCache.size()).isEqualTo(fileCache.maxSize() + TEST_BLOCK_SIZE);
      }

      // Cancellation releases the reservation and notifies the waiter. The put must
      // finish via the size-drop branch without needing to evict the referenced entry.
      cancelled = true;
      incompleteOut.cancel();
      caller.join(SECONDS.toMillis(5));
      assertThat(caller.isAlive()).isFalse();
      assertThat(error.get()).isNull();
      assertThat(result.get()).isNotNull();
      assertThat(Files.exists(result.get())).isTrue();
      assertThat(Files.exists(bigPath)).isTrue();
      assertThat(storage).hasSize(2);
      assertThat(fileCache.size()).isEqualTo(2 * TEST_BLOCK_SIZE);
    } finally {
      if (caller.isAlive()) {
        caller.interrupt();
      }
      caller.join(SECONDS.toMillis(5));
      if (!cancelled) {
        incompleteOut.cancel();
      }
    }
  }

  /** Captures JUL log records for a target logger at a configured level. */
  private static final class LogCapture implements AutoCloseable {
    private final Logger logger;
    private final Handler handler;
    private final Level previousLevel;
    private final boolean previousUseParentHandlers;
    private final List<LogRecord> records = new CopyOnWriteArrayList<>();

    LogCapture(Class<?> targetClass, Level level) {
      this.logger = Logger.getLogger(targetClass.getName());
      this.previousLevel = logger.getLevel();
      this.previousUseParentHandlers = logger.getUseParentHandlers();
      this.handler =
          new Handler() {
            @Override
            public void publish(LogRecord record) {
              records.add(record);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
          };
      handler.setLevel(Level.ALL);
      logger.setLevel(level);
      logger.setUseParentHandlers(false);
      logger.addHandler(handler);
    }

    void awaitRecord(long timeoutNanos) throws InterruptedException {
      long deadline = System.nanoTime() + timeoutNanos;
      while (records.isEmpty()) {
        if (System.nanoTime() >= deadline) {
          throw new AssertionError(
              "no log record arrived within " + NANOSECONDS.toMillis(timeoutNanos) + "ms");
        }
        MICROSECONDS.sleep(100);
      }
    }

    List<LogRecord> snapshot() {
      return new ArrayList<>(records);
    }

    @Override
    public void close() {
      logger.removeHandler(handler);
      logger.setLevel(previousLevel);
      logger.setUseParentHandlers(previousUseParentHandlers);
    }
  }

  // CASFileCache pre-formats log messages with String.format, so LogRecord.getParameters()
  // is always null and getMessage() is the final string.
  private static String formatted(LogRecord r) {
    String msg = r.getMessage();
    return msg == null ? "" : msg;
  }

  @Test
  public void containsRecordsAccess() throws Exception {
    fileCache.start(false).get();

    ByteString contentOne = ByteString.copyFromUtf8("one");
    Digest digestOne = DIGEST_UTIL.compute(contentOne);
    blobs.put(digestOne, contentOne);
    ByteString contentTwo = ByteString.copyFromUtf8("two");
    Digest digestTwo = DIGEST_UTIL.compute(contentTwo);
    blobs.put(digestTwo, contentTwo);
    ByteString contentThree = ByteString.copyFromUtf8("three");
    Digest digestThree = DIGEST_UTIL.compute(contentThree);
    blobs.put(digestThree, contentThree);

    String pathOne =
        fileCache.put(digestOne, /* isExecutable= */ false).path().getFileName().toString();
    String pathTwo =
        fileCache.put(digestTwo, /* isExecutable= */ false).path().getFileName().toString();
    String pathThree =
        fileCache.put(digestThree, /* isExecutable= */ false).path().getFileName().toString();
    fileCache.decrementReferences(
        ImmutableList.of(pathOne, pathTwo, pathThree),
        ImmutableList.of(),
        DIGEST_UTIL.getDigestFunction());
    /* sentinel <- three <- two <- one <- sentinel */
    assertThat(storage.get(pathOne).after).isEqualTo(storage.get(pathTwo));
    assertThat(storage.get(pathTwo).after).isEqualTo(storage.get(pathThree));

    /* sentinel <- one <- three <- two <- sentinel */
    assertThat(
            fileCache.findMissingBlobs(
                ImmutableList.of(DigestUtil.toDigest(digestOne)), digestOne.getDigestFunction()))
        .isEmpty();
    assertThat(storage.get(pathTwo).after).isEqualTo(storage.get(pathThree));
    assertThat(storage.get(pathThree).after).isEqualTo(storage.get(pathOne));
  }

  @Test
  public void mismatchedSizeIsNotContained() throws InterruptedException {
    ByteString content = ByteString.copyFromUtf8("mismatched");
    Blob blob = new Blob(content, DIGEST_UTIL);
    Digest digest = blob.getDigest();
    fileCache.put(blob);

    Digest mismatchedDigest = digest.toBuilder().setSize(digest.getSize() + 1).build();
    assertThat(fileCache.contains(digest, /* result= */ null)).isTrue();
    assertThat(fileCache.contains(mismatchedDigest, /* result= */ null)).isFalse();
  }

  @Test
  public void negativeSizeIsContainedAndPopulatesResult() throws InterruptedException {
    ByteString content = ByteString.copyFromUtf8("lookup");
    Blob blob = new Blob(content, DIGEST_UTIL);
    Digest digest = blob.getDigest();
    fileCache.put(blob);

    build.bazel.remote.execution.v2.Digest.Builder result =
        build.bazel.remote.execution.v2.Digest.newBuilder();
    Digest lookupDigest = digest.toBuilder().setSize(-1).build();
    assertThat(fileCache.contains(lookupDigest, result)).isTrue();
    assertThat(result.build()).isEqualTo(DigestUtil.toDigest(digest));
  }

  Write getWrite(Digest digest) throws IOException {
    return getWrite(Compressor.Value.IDENTITY, digest);
  }

  Write getWrite(Compressor.Value compressor, Digest digest) throws IOException {
    return fileCache.getWrite(
        compressor, digest, UUID.randomUUID(), RequestMetadata.getDefaultInstance());
  }

  private static ByteString zstd(ByteString content) {
    return ByteString.copyFrom(Zstd.compress(content.toByteArray()));
  }

  // A zstd write holds a pool buffer for the life of its output stream. With one buffer in the
  // pool, the second getOutput fails inside the ZstdDecompressingOutputStream constructor, which
  // runs after CASFileCache has already published the write's closedFuture. Nothing else closes
  // that stream, so unless getOutput cleans up, the retry below waits on closedFuture forever.
  @Test
  public void zstdWriteRecoversFromAnExhaustedBufferPool() throws Exception {
    ByteString heldContent = ByteString.copyFromUtf8("held blob");
    ByteString retriedContent = ByteString.copyFromUtf8("retried blob");
    Digest retriedDigest = DIGEST_UTIL.compute(retriedContent);
    Write held = getWrite(Compressor.Value.ZSTD, DIGEST_UTIL.compute(heldContent));
    Write retried = getWrite(Compressor.Value.ZSTD, retriedDigest);

    OutputStream heldOut = held.getOutput(1, SECONDS, () -> {});
    assertThrows(IOException.class, () -> retried.getOutput(1, SECONDS, () -> {}));
    zstd(heldContent).writeTo(heldOut);
    heldOut.close();

    ExecutorService retryService = newSingleThreadExecutor();
    try {
      Future<?> retry =
          retryService.submit(
              () -> {
                try (OutputStream out = retried.getOutput(1, SECONDS, () -> {})) {
                  zstd(retriedContent).writeTo(out);
                }
                return null;
              });
      // A wedged closedFuture blocks this get, and shutdownNow below unblocks the wait.
      retry.get(5, SECONDS);
    } finally {
      shutdownAndAwaitTermination(retryService, 1, SECONDS);
    }

    assertThat(storage.get(fileCache.getKey(retriedDigest, false))).isNotNull();
  }

  @Test
  public void writeAddsEntry() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    AtomicBoolean notified = new AtomicBoolean(false);
    Write write = getWrite(digest);
    write.getFuture().addListener(() -> notified.set(true), directExecutor());
    try (OutputStream out = write.getOutput(1, SECONDS, () -> {})) {
      content.writeTo(out);
    }
    assertThat(notified.get()).isTrue();
    String key = fileCache.getKey(digest, false);
    assertThat(storage.get(key)).isNotNull();
    try (InputStream in = Files.newInputStream(fileCache.getPath(digest, key))) {
      assertThat(ByteString.readFrom(in)).isEqualTo(content);
    }
  }

  @Test
  public void asyncWriteCompletionDischargesWriteSize() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    Write completingWrite = getWrite(digest);
    Write incompleteWrite = getWrite(digest);
    AtomicBoolean notified = new AtomicBoolean(false);
    // both should be size committed
    incompleteWrite.getFuture().addListener(() -> notified.set(true), directExecutor());
    OutputStream incompleteOut = incompleteWrite.getOutput(1, SECONDS, () -> {});
    try (OutputStream out = completingWrite.getOutput(1, SECONDS, () -> {})) {
      assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(digest.getSize()) * 2);
      content.writeTo(out);
    }
    assertThat(notified.get()).isTrue();
    if (!shutdownAndAwaitTermination(expireService, 1, SECONDS)) {
      throw new RuntimeException("could not shut down expire service");
    }
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(digest.getSize()));
    assertThat(incompleteWrite.getCommittedSize()).isEqualTo(digest.getSize());
    assertThat(incompleteWrite.isComplete()).isTrue();
    incompleteOut.close(); // redundant
  }

  @Test
  public void cancelDischargesWriteSize() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    Write cancellingWrite = getWrite(digest);
    OutputStream out = cancellingWrite.getOutput(1, SECONDS, () -> {});
    assertThat(out).isInstanceOf(CancellableOutputStream.class);
    CancellableOutputStream cancelOut = (CancellableOutputStream) out;
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(digest.getSize()));
    cancelOut.cancel();
    assertThat(fileCache.size()).isEqualTo(0);
    assertThat(cancellingWrite.getCommittedSize()).isEqualTo(0);
    assertThat(cancellingWrite.isComplete()).isFalse();
  }

  @Test
  public void cancelNegatesProgressAndCanRestart() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    Write cancellingWrite = getWrite(digest);
    AtomicBoolean notified = new AtomicBoolean(false);
    cancellingWrite.getFuture().addListener(() -> notified.set(true), directExecutor());
    OutputStream out = cancellingWrite.getOutput(1, SECONDS, () -> {});
    assertThat(out).isInstanceOf(CancellableOutputStream.class);
    CancellableOutputStream cancelOut = (CancellableOutputStream) out;
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(digest.getSize()));
    content.substring(0, 6).writeTo(out);
    assertThat(cancellingWrite.getCommittedSize()).isEqualTo(6);
    assertThat(cancellingWrite.isComplete()).isFalse();
    cancelOut.cancel();
    assertThat(cancellingWrite.getCommittedSize()).isEqualTo(0);
    assertThat(cancellingWrite.isComplete()).isFalse();
    try (OutputStream restartedOut = cancellingWrite.getOutput(1, SECONDS, () -> {})) {
      content.writeTo(restartedOut);
    }
    assertThat(notified.get()).isTrue();
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(digest.getSize()));
    assertThat(cancellingWrite.getCommittedSize()).isEqualTo(digest.getSize());
    assertThat(cancellingWrite.isComplete()).isTrue();
  }

  @Test
  public void incompleteWriteFileIsResumed() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    UUID writeId = UUID.randomUUID();
    String key = fileCache.getKey(digest, false);
    Path writePath = fileCache.getPath(digest, key).resolveSibling(key + "." + writeId);
    try (OutputStream out = Files.newOutputStream(writePath)) {
      content.substring(0, 6).writeTo(out);
    }
    Write write =
        fileCache.getWrite(
            Compressor.Value.IDENTITY, digest, writeId, RequestMetadata.getDefaultInstance());
    AtomicBoolean notified = new AtomicBoolean(false);
    write.getFuture().addListener(() -> notified.set(true), directExecutor());
    assertThat(write.getCommittedSize()).isEqualTo(6);
    try (OutputStream out = write.getOutput(6, 1, SECONDS, () -> {})) {
      content.substring(6, 9).writeTo(out);
    }
    // ensure that we can continue via a full call to getOutput
    assertThat(write.getCommittedSize()).isEqualTo(9);
    try (OutputStream out = write.getOutput(9, 1, SECONDS, () -> {})) {
      content.substring(9).writeTo(out);
    }
    assertThat(notified.get()).isTrue();
    assertThat(write.getCommittedSize()).isEqualTo(digest.getSize());
    assertThat(write.isComplete()).isTrue();
  }

  @Test
  public void writeOutputSynchronizesOnOutput() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    AtomicBoolean writeClosed = new AtomicBoolean(false);
    Write write = getWrite(digest);
    OutputStream out = write.getOutput(1, SECONDS, () -> {});
    // write is open and should block other output acquisition
    Thread closer =
        new Thread(
            () -> {
              try {
                MICROSECONDS.sleep(1);
                writeClosed.set(true);
                out.close();
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    closer.start();
    try (OutputStream ignored = write.getOutput(1, SECONDS, () -> {})) {
      assertThat(writeClosed.get()).isTrue();
    }
    write.reset(); // ensure that the output stream is closed
  }

  @Test
  public void writeOutputFutureIsSerialized() throws Exception {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    Write write = getWrite(digest);
    ListenableFuture<FeedbackOutputStream> firstOut = write.getOutputFuture(1, SECONDS, () -> {});
    ListenableFuture<FeedbackOutputStream> secondOut = write.getOutputFuture(1, SECONDS, () -> {});
    assertThat(firstOut.isDone()).isTrue();
    assertThat(secondOut.isDone()).isFalse();
    // close the first output
    firstOut.get().close();
    assertThat(secondOut.isDone()).isTrue();
    secondOut.get().close();
    write.reset(); // ensure that the output stream is closed
  }

  @Test(expected = DigestMismatchException.class)
  public void invalidContentThrowsDigestMismatch() throws IOException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Digest digest = DIGEST_UTIL.compute(content);

    Write write = getWrite(digest);
    try (OutputStream out = write.getOutput(1, SECONDS, () -> {})) {
      ByteString.copyFromUtf8("H3110, W0r1d").writeTo(out);
    }
  }

  @Test
  public void readRemovesNonexistentEntry() throws IOException, InterruptedException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Blob blob = new Blob(content, DIGEST_UTIL);

    fileCache.put(blob);
    String key = fileCache.getKey(blob.getDigest(), /* isExecutable= */ false);
    // putCreatesFile verifies this
    Files.delete(fileCache.getPath(blob.getDigest(), key));
    // update entry with expired deadline
    storage.get(key).existsDeadline = Deadline.after(0, SECONDS);

    assertThrows(
        NoSuchFileException.class,
        () -> fileCache.newInput(Compressor.Value.IDENTITY, blob.getDigest(), /* offset= */ 0));
    assertThat(storage.containsKey(key)).isFalse();
  }

  @Test
  public void emptyWriteIsComplete() throws IOException {
    Write write = getWrite(DIGEST_UTIL.compute(ByteString.EMPTY));
    assertThat(write.isComplete()).isTrue();
  }

  class UnsupportedWrite implements Write {
    @Override
    public long getCommittedSize() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isComplete() {
      throw new UnsupportedOperationException();
    }

    @Override
    public FeedbackOutputStream getOutput(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<FeedbackOutputStream> getOutputFuture(
        long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void reset() {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<Long> getFuture() {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  public void expireInterruptCausesExpirySequenceHalt() throws IOException, InterruptedException {
    Blob expiringBlob;
    try (ByteString.Output out = ByteString.newOutput(22000)) {
      for (int i = 0; i < 22000; i++) {
        out.write(0);
      }
      expiringBlob = new Blob(out.toByteString(), DIGEST_UTIL);
      fileCache.put(expiringBlob);
    }
    Digest expiringDigest = expiringBlob.getDigest();

    // set the delegate to throw interrupted on write output creation
    Write interruptingWrite =
        new UnsupportedWrite() {
          boolean canReset = false;

          @Override
          public FeedbackOutputStream getOutput(
              long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler)
              throws IOException {
            canReset = true;
            throw new IOException(new InterruptedException());
          }

          @Override
          public void reset() {
            if (!canReset) {
              throw new UnsupportedOperationException();
            }
          }
        };
    when(delegate.getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(expiringDigest),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(interruptingWrite);

    // FIXME we should have a guarantee that we did not iterate over another expiration
    InterruptedException sequenceException = null;
    try {
      fileCache.put(new Blob(ByteString.copyFromUtf8("Hello, World"), DIGEST_UTIL));
      fail("should not get here");
    } catch (InterruptedException e) {
      sequenceException = e;
    }
    assertThat(sequenceException).isNotNull();

    verify(delegate, times(1))
        .getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(expiringDigest),
            any(UUID.class),
            any(RequestMetadata.class));
    assertThat(storage).isEmpty();
  }

  @Test
  public void delegateWriteCompleteIsNotAnError() throws IOException, InterruptedException {
    Blob expiringBlob;
    try (ByteString.Output out = ByteString.newOutput(22000)) {
      for (int i = 0; i < 22000; i++) {
        out.write(0);
      }
      expiringBlob = new Blob(out.toByteString(), DIGEST_UTIL);
      fileCache.put(expiringBlob);
    }
    Digest expiringDigest = expiringBlob.getDigest();

    // set the delegate to throw on stream create, indicate write complete after
    Write completingWrite =
        new UnsupportedWrite() {
          boolean completed = false;

          @Override
          public FeedbackOutputStream getOutput(
              long offset, long deadlineAfter, TimeUnit deadlineAfterUnits, Runnable onReadyHandler)
              throws IOException {
            completed = true;
            throw new IOException("indicates already complete");
          }

          @Override
          public boolean isComplete() {
            return completed;
          }
        };
    when(delegate.getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(expiringDigest),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(completingWrite);

    Blob blob = new Blob(ByteString.copyFromUtf8("Hello, World"), DIGEST_UTIL);
    fileCache.put(blob);

    verify(delegate, times(1))
        .getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(expiringDigest),
            any(UUID.class),
            any(RequestMetadata.class));
    assertThat(completingWrite.isComplete()).isTrue();
    assertThat(storage.keySet()).containsExactly(blob.getDigest().getHash());
  }

  void decrementReference(Path path) throws IOException, InterruptedException {
    fileCache.decrementReferences(
        ImmutableList.of(path.getFileName().toString()),
        ImmutableList.of(),
        DIGEST_UTIL.getDigestFunction());
  }

  @Test
  public void duplicateExpiredEntrySuppressesDigestExpiration()
      throws IOException, InterruptedException {
    Blob expiringBlob;
    try (ByteString.Output out = ByteString.newOutput(10000)) {
      for (int i = 0; i < 10000; i++) {
        out.write(0);
      }
      expiringBlob = new Blob(out.toByteString(), DIGEST_UTIL);
    }
    blobs.put(expiringBlob.getDigest(), expiringBlob.getData());
    decrementReference(
        fileCache
            .put(expiringBlob.getDigest(), /* isExecutable= */ false)
            .path()); // expected eviction
    blobs.clear();
    decrementReference(
        fileCache
            .put(expiringBlob.getDigest(), /* isExecutable= */ true)
            .path()); // should be fed from storage directly, not through delegate

    fileCache.put(new Blob(ByteString.copyFromUtf8("Hello, World"), DIGEST_UTIL));

    verifyNoInteractions(onExpire);
    // assert expiration of non-executable digest
    String expiringKey = fileCache.getKey(expiringBlob.getDigest(), /* isExecutable= */ false);
    assertThat(storage.containsKey(expiringKey)).isFalse();
    assertThat(Files.exists(fileCache.getPath(expiringBlob.getDigest(), expiringKey))).isFalse();
  }

  @SuppressWarnings("unchecked")
  @Test
  public void interruptDeferredDuringExpirations() throws IOException, InterruptedException {
    Blob expiringBlob;
    try (ByteString.Output out = ByteString.newOutput(22000)) {
      for (int i = 0; i < 22000; i++) {
        out.write(0);
      }
      expiringBlob = new Blob(out.toByteString(), DIGEST_UTIL);
    }
    fileCache.put(expiringBlob);
    // state of CAS
    //   22000-byte key (24576 bytes on disk, fills the cache)

    AtomicReference<Throwable> exRef = new AtomicReference<>(null);
    // 0 = not blocking
    // 1 = blocking
    // 2 = delegate write
    AtomicInteger writeState = new AtomicInteger(0);
    // this will ensure that the discharge task is blocked until we release it
    Future<Void> blockingExpiration =
        expireService.submit(
            () -> {
              writeState.getAndIncrement();
              while (writeState.get() != 0) {
                try {
                  MICROSECONDS.sleep(1);
                } catch (InterruptedException e) {
                  // ignore
                }
              }
              return null;
            });
    when(delegate.getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(expiringBlob.getDigest()),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(
            new NullWrite() {
              @Override
              public FeedbackOutputStream getOutput(
                  long offset,
                  long deadlineAfter,
                  TimeUnit deadlineAfterUnits,
                  Runnable onReadyHandler)
                  throws IOException {
                try {
                  while (writeState.get() != 1) {
                    MICROSECONDS.sleep(1);
                  }
                  writeState.getAndIncrement(); // move into output stream state
                  SECONDS.sleep(1); // inspire a long enough delay to be interrupted
                } catch (InterruptedException e) {
                  throw new IOException(e);
                }
                return super.getOutput(offset, deadlineAfter, deadlineAfterUnits, onReadyHandler);
              }
            });
    Thread expiringThread =
        new Thread(
            () -> {
              try {
                fileCache.put(new Blob(ByteString.copyFromUtf8("Hello, World"), DIGEST_UTIL));
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
              fail("should not get here");
            });
    expiringThread.setUncaughtExceptionHandler((t, e) -> exRef.set(e));
    // wait for blocking state
    while (writeState.get() != 1) {
      MICROSECONDS.sleep(1);
    }
    expiringThread.start();
    while (writeState.get() != 2) {
      MICROSECONDS.sleep(1);
    }
    // expiry has been initiated, thread should be waiting
    MICROSECONDS.sleep(10); // just trying to ensure that we've reached the future wait point
    // hopefully this will be scheduled *after* the discharge task
    Future<Void> completedExpiration = expireService.submit(() -> null);
    // interrupt it
    expiringThread.interrupt();

    assertThat(expiringThread.isAlive()).isTrue();
    assertThat(completedExpiration.isDone()).isFalse();
    writeState.set(0);
    while (!blockingExpiration.isDone()) {
      MICROSECONDS.sleep(1);
    }
    expiringThread.join();
    // CAS should now be empty due to expiration and failed put
    while (!completedExpiration.isDone()) {
      MICROSECONDS.sleep(1);
    }
    assertThat(fileCache.size()).isEqualTo(0);
    Throwable t = exRef.get();
    assertThat(t).isNotNull();
    t = t.getCause();
    assertThat(t).isNotNull();
    assertThat(t).isInstanceOf(InterruptedException.class);
  }

  @Test
  public void readThroughSwitchesToLocalOnComplete() throws IOException, InterruptedException {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Blob blob = new Blob(content, DIGEST_UTIL);
    when(delegate.newInput(eq(Compressor.Value.IDENTITY), eq(blob.getDigest()), eq(0L)))
        .thenReturn(content.newInput());
    InputStream in = fileCache.newInput(Compressor.Value.IDENTITY, blob.getDigest(), 0L);
    byte[] buf = new byte[content.size()];
    // advance to the middle of the content
    assertThat(in.read(buf, 0, 6)).isEqualTo(6);
    assertThat(ByteString.copyFrom(buf, 0, 6)).isEqualTo(content.substring(0, 6));
    verify(delegate, times(1)).newInput(Compressor.Value.IDENTITY, blob.getDigest(), 0L);
    // trigger the read through to complete immediately by supplying the blob
    fileCache.put(blob);
    // read the remaining content
    int remaining = content.size() - 6;
    assertThat(in.read(buf, 6, remaining)).isEqualTo(remaining);
    assertThat(ByteString.copyFrom(buf)).isEqualTo(content);
    in.close();
  }

  @Test
  public void readThroughSwitchedToLocalContinues() throws Exception {
    ByteString content = ByteString.copyFromUtf8("Hello, World");
    Blob blob = new Blob(content, DIGEST_UTIL);
    ExecutorService service = newSingleThreadExecutor();
    SettableFuture<Void> writeComplete = SettableFuture.create();
    // we need to register callbacks on the shared write future
    Write write =
        new NullWrite() {
          @Override
          public ListenableFuture<Long> getFuture() {
            return Futures.transform(
                writeComplete, result -> blob.getDigest().getSize(), directExecutor());
          }

          @Override
          public FeedbackOutputStream getOutput(
              long offset,
              long deadlineAfter,
              TimeUnit deadlineAfterUnits,
              Runnable onReadyHandler) {
            return new FeedbackOutputStream() {
              int offset = 0;

              @Override
              public void write(int b) {
                throw new UnsupportedOperationException();
              }

              @Override
              public void write(byte[] buf, int ofs, int len) throws IOException {
                // hangs on second read
                if (offset == 6) {
                  service.submit(() -> writeComplete.set(null));
                  throw new ClosedChannelException();
                }
                offset += len;
              }

              @Override
              public boolean isReady() {
                return true;
              }
            };
          }
        };
    when(delegate.getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(blob.getDigest()),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(write);
    when(delegate.newInput(eq(Compressor.Value.IDENTITY), eq(blob.getDigest()), eq(0L)))
        .thenReturn(content.newInput());
    // the switch will reset to this point
    InputStream switchedIn = content.newInput();
    switchedIn.skip(6);
    when(delegate.newInput(eq(Compressor.Value.IDENTITY), eq(blob.getDigest()), eq(6L)))
        .thenReturn(switchedIn);
    InputStream in =
        fileCache.newReadThroughInput(Compressor.Value.IDENTITY, blob.getDigest(), 0, write);
    byte[] buf = new byte[content.size()];
    // advance to the middle of the content
    assertThat(in.read(buf, 0, 6)).isEqualTo(6);
    assertThat(ByteString.copyFrom(buf, 0, 6)).isEqualTo(content.substring(0, 6));
    verify(delegate, times(1)).newInput(Compressor.Value.IDENTITY, blob.getDigest(), 0L);
    // read the remaining content
    int remaining = content.size() - 6;
    assertThat(in.read(buf, 6, remaining)).isEqualTo(remaining);
    assertThat(ByteString.copyFrom(buf)).isEqualTo(content);
    if (!shutdownAndAwaitTermination(service, 1, SECONDS)) {
      throw new RuntimeException("could not shut down service");
    }
  }

  @Test
  public void findMissingBlobsFiltersEmptyBlobs() throws Exception {
    Digest emptyDigest = Digest.getDefaultInstance();
    assertThat(
            fileCache.findMissingBlobs(
                ImmutableList.of(DigestUtil.toDigest(emptyDigest)), DigestFunction.Value.UNKNOWN))
        .isEmpty();
  }

  @Test
  public void findMissingBlobsPopulatesUnknownSize() throws Exception {
    Blob blob = new Blob(ByteString.copyFromUtf8("content"), DIGEST_UTIL);
    Digest queryDigest = blob.getDigest().toBuilder().setSize(-1).build();
    Iterable<build.bazel.remote.execution.v2.Digest> digests =
        ImmutableList.of(DigestUtil.toDigest(queryDigest));
    build.bazel.remote.execution.v2.Digest responseDigest =
        Iterables.getOnlyElement(
            fileCache.findMissingBlobs(digests, queryDigest.getDigestFunction()));
    assertThat(responseDigest).isEqualTo(DigestUtil.toDigest(queryDigest));

    // populate the digest
    fileCache.put(blob);

    responseDigest =
        Iterables.getOnlyElement(
            fileCache.findMissingBlobs(digests, queryDigest.getDigestFunction()));
    assertThat(responseDigest).isEqualTo(DigestUtil.toDigest(blob.getDigest()));
  }

  private void stubDelegateFindMissingBlobs(Map<String, Long> delegateBlobs)
      throws InterruptedException {
    doAnswer(
            (Answer<Iterable<build.bazel.remote.execution.v2.Digest>>)
                invocation -> {
                  Iterable<build.bazel.remote.execution.v2.Digest> requested =
                      invocation.getArgument(0);
                  ImmutableList.Builder<build.bazel.remote.execution.v2.Digest> missing =
                      ImmutableList.builder();
                  for (build.bazel.remote.execution.v2.Digest digest : requested) {
                    Long size = delegateBlobs.get(digest.getHash());
                    if (digest.getSizeBytes() == POPULATE_SIZE_FOR_HASH) {
                      missing.add(
                          size != null ? digest.toBuilder().setSizeBytes(size).build() : digest);
                    } else if (size == null || !size.equals(digest.getSizeBytes())) {
                      missing.add(digest);
                    }
                  }
                  return missing.build();
                })
        .when(delegate)
        .findMissingBlobs(any(Iterable.class), any(DigestFunction.Value.class));
  }

  @Test
  public void findMissingBlobsPopulatesUnknownSizeWithoutQueryingDelegateWhenFoundLocally()
      throws Exception {
    Blob blob = new Blob(ByteString.copyFromUtf8("local-and-delegate-content"), DIGEST_UTIL);
    fileCache.put(blob);

    build.bazel.remote.execution.v2.Digest expectedDigest = DigestUtil.toDigest(blob.getDigest());
    build.bazel.remote.execution.v2.Digest queryDigest =
        expectedDigest.toBuilder().setSizeBytes(POPULATE_SIZE_FOR_HASH).build();

    // Simulate a fallback delegate that also holds the blob: if queried with the concrete digest,
    // a real CAS omits it from the missing list.
    stubDelegateFindMissingBlobs(
        ImmutableMap.of(expectedDigest.getHash(), expectedDigest.getSizeBytes()));

    Iterable<build.bazel.remote.execution.v2.Digest> response =
        fileCache.findMissingBlobs(
            ImmutableList.of(queryDigest), blob.getDigest().getDigestFunction());

    assertThat(response).containsExactly(expectedDigest);
    verify(delegate, never())
        .findMissingBlobs(any(Iterable.class), any(DigestFunction.Value.class));
  }

  @Test
  public void findMissingBlobsPopulatesUnknownSizeAcrossLocalAndDelegate() throws Exception {
    Blob localBlob = new Blob(ByteString.copyFromUtf8("local-blob"), DIGEST_UTIL);
    Blob delegateBlob = new Blob(ByteString.copyFromUtf8("delegate-blob"), DIGEST_UTIL);
    Blob missingUnknownBlob = new Blob(ByteString.copyFromUtf8("missing-unknown"), DIGEST_UTIL);
    Blob missingKnownBlob = new Blob(ByteString.copyFromUtf8("missing-known"), DIGEST_UTIL);
    fileCache.put(localBlob);

    build.bazel.remote.execution.v2.Digest localActual = DigestUtil.toDigest(localBlob.getDigest());
    build.bazel.remote.execution.v2.Digest delegateActual =
        DigestUtil.toDigest(delegateBlob.getDigest());
    build.bazel.remote.execution.v2.Digest localQuery =
        localActual.toBuilder().setSizeBytes(POPULATE_SIZE_FOR_HASH).build();
    build.bazel.remote.execution.v2.Digest delegateQuery =
        delegateActual.toBuilder().setSizeBytes(POPULATE_SIZE_FOR_HASH).build();
    build.bazel.remote.execution.v2.Digest missingUnknownQuery =
        DigestUtil.toDigest(missingUnknownBlob.getDigest()).toBuilder()
            .setSizeBytes(POPULATE_SIZE_FOR_HASH)
            .build();
    build.bazel.remote.execution.v2.Digest missingKnownQuery =
        DigestUtil.toDigest(missingKnownBlob.getDigest());

    // Delegate holds both localBlob and delegateBlob.
    stubDelegateFindMissingBlobs(
        ImmutableMap.of(
            localActual.getHash(), localActual.getSizeBytes(),
            delegateActual.getHash(), delegateActual.getSizeBytes()));

    Iterable<build.bazel.remote.execution.v2.Digest> response =
        fileCache.findMissingBlobs(
            ImmutableList.of(localQuery, delegateQuery, missingUnknownQuery, missingKnownQuery),
            DIGEST_UTIL.getDigestFunction());

    assertThat(response)
        .containsExactly(localActual, delegateActual, missingUnknownQuery, missingKnownQuery);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Iterable<build.bazel.remote.execution.v2.Digest>> delegateQueryCaptor =
        ArgumentCaptor.forClass(Iterable.class);
    verify(delegate, times(1))
        .findMissingBlobs(delegateQueryCaptor.capture(), eq(DIGEST_UTIL.getDigestFunction()));
    assertThat(delegateQueryCaptor.getValue())
        .containsExactly(delegateQuery, missingUnknownQuery, missingKnownQuery);
  }

  @Test
  public void copyExternalInputRetries() throws Exception {
    CASFileCache flakyExternalCAS =
        new DirectoryEntryCFC(
            root,
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            storage,
            /* zstdBufferPool= */ null,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            new InputStreamFactory() {
              boolean throwUnavailable = true;

              @Override
              public InputStream newInput(Compressor.Value compressor, Digest digest, long offset)
                  throws IOException {
                ByteString content = blobs.get(digest);
                if (throwUnavailable) {
                  throwUnavailable = false;
                  return new InputStream() {
                    int count = 0;

                    @Override
                    public int read(byte[] buf) throws IOException {
                      return read(buf, 0, buf.length);
                    }

                    @Override
                    public int read() {
                      throw new UnsupportedOperationException();
                    }

                    @Override
                    public int read(byte[] buf, int offset, int len) throws IOException {
                      if (count >= digest.getSize() / 2) {
                        throw new IOException(Status.UNAVAILABLE.asRuntimeException());
                      }
                      len = Math.min((int) digest.getSize() / 2 - count, len);
                      content.substring(count, count + len).copyTo(buf, offset);
                      count += len;
                      return len;
                    }
                  };
                }
                return content.substring((int) offset).newInput();
              }
            });
    flakyExternalCAS.initializeRootDirectory();
    flakyExternalCAS.setBlockSizeForTesting(TEST_BLOCK_SIZE);
    ByteString blob = ByteString.copyFromUtf8("Flaky Entry");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    blobs.put(blobDigest, blob);
    Path path = flakyExternalCAS.put(blobDigest, false).path();
    assertThat(Files.exists(path)).isTrue(); // would not have been created if not valid
  }

  @Test
  public void newInputThrowsNoSuchFileExceptionWithoutDelegate() throws Exception {
    CASFileCache undelegatedCAS =
        new DirectoryEntryCFC(
            root,
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            storage,
            /* zstdBufferPool= */ null,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              ByteString content = blobs.get(digest);
              if (content == null) {
                return fileCache.newTransparentInput(compressor, digest, offset);
              }
              checkArgument(compressor == Compressor.Value.IDENTITY);
              return content.substring((int) offset).newInput();
            });
    undelegatedCAS.initializeRootDirectory();
    undelegatedCAS.setBlockSizeForTesting(TEST_BLOCK_SIZE);
    ByteString blob = ByteString.copyFromUtf8("Missing Entry");
    Digest blobDigest = DIGEST_UTIL.compute(blob);
    assertThrows(
        NoSuchFileException.class,
        () -> undelegatedCAS.newInput(Compressor.Value.IDENTITY, blobDigest, /* offset= */ 0));
  }

  @Test
  public void testConcurrentWrites() throws Exception {
    ByteString blob = ByteString.copyFromUtf8("concurrent write");
    Digest digest = DIGEST_UTIL.compute(blob);
    UUID uuid = UUID.randomUUID();
    // The same instance of Write will be passed to both the threads, so that the both threads
    // try to get same output stream.
    Write write =
        fileCache.getWrite(
            Compressor.Value.IDENTITY, digest, uuid, RequestMetadata.getDefaultInstance());

    CyclicBarrier barrier = new CyclicBarrier(3);

    Thread write1 =
        new Thread(
            () -> {
              try {
                ConcurrentWriteStreamObserver writeStreamObserver =
                    new ConcurrentWriteStreamObserver(write);
                writeStreamObserver.registerCallback();
                barrier.await(); // let both the threads get same write stream.
                writeStreamObserver.ownStream(); // let other thread get the ownership of stream
                writeStreamObserver.write(blob);
                writeStreamObserver.close();
              } catch (Exception e) {
                // do nothing
              }
            },
            "FirstRequest");
    @SuppressWarnings("PMD.EmptyControlStatement")
    Thread write2 =
        new Thread(
            () -> {
              try {
                ConcurrentWriteStreamObserver writeStreamObserver =
                    new ConcurrentWriteStreamObserver(write);
                writeStreamObserver.registerCallback();
                writeStreamObserver.ownStream(); // this thread will get the ownership of stream
                barrier.await(); // let both the threads get same write stream.
                while (write1.getState() != WAITING)
                  ; // wait for first request to go in wait state
                writeStreamObserver.write(blob);
                writeStreamObserver.close();
              } catch (Exception e) {
                // do nothing
              }
            },
            "SecondRequest");
    write1.start();
    write2.start();
    barrier.await(); // let both the requests reach the critical section

    // Wait for each write operation to complete, allowing a maximum of 100ms per write.
    // Note: A 100ms wait time allowed 1000 * 8 successful test runs.
    // In certain scenario, even this wait time may not be enough and test still be called flaky.
    // But setting wait time 0 may cause test to wait forever (if there is issue in code) and the
    // build might fail with timeout error.
    write1.join(100);
    write2.join(100);

    assertThat(write1.getState()).isEqualTo(TERMINATED);
    assertThat(write2.getState()).isEqualTo(TERMINATED);
  }

  // -- Block-aligned size tracking tests --

  @Test
  public void evictionTriggersAtBlockAlignedThreshold() throws IOException, InterruptedException {
    // A large blob fills the cache (on-disk: 24576 = maxSizeInBytes).
    // Adding a small blob should trigger eviction.
    byte[] data1 = new byte[22000]; // on-disk: 24576 = maxSizeInBytes
    Arrays.fill(data1, (byte) 1);
    ByteString blob1 = ByteString.copyFrom(data1);
    Digest digest1 = DIGEST_UTIL.compute(blob1);
    blobs.put(digest1, blob1);
    Path path1 = fileCache.put(digest1, false).path();
    decrementReference(path1);

    assertThat(Files.exists(path1)).isTrue();
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(22000));

    // Second blob triggers eviction: 24576 + 4096 = 28672 > 24576
    byte[] data2 = new byte[100];
    Arrays.fill(data2, (byte) 2);
    ByteString blob2 = ByteString.copyFrom(data2);
    Digest digest2 = DIGEST_UTIL.compute(blob2);
    blobs.put(digest2, blob2);
    fileCache.put(digest2, false);

    // Oldest unreferenced entry (blob1) should be evicted
    assertThat(Files.exists(path1)).isFalse();
  }

  @Test
  public void chargeAndDischargeSizeReturnsToZero() throws IOException, InterruptedException {
    // Write a blob, dereference it, write a cache-filling blob to evict it, verify size is exact.
    byte[] data = new byte[100];
    ByteString blob = ByteString.copyFrom(data);
    Digest digest = DIGEST_UTIL.compute(blob);
    blobs.put(digest, blob);
    Path path = fileCache.put(digest, false).path();
    decrementReference(path);

    // Write a large blob that forces eviction of the first
    byte[] bigData = new byte[22000]; // on-disk: 24576 = maxSizeInBytes
    Arrays.fill(bigData, (byte) 99);
    ByteString bigBlob = ByteString.copyFrom(bigData);
    Digest bigDigest = DIGEST_UTIL.compute(bigBlob);
    blobs.put(bigDigest, bigBlob);
    fileCache.put(bigDigest, false);

    // First blob should be evicted, only big blob remains
    assertThat(Files.exists(path)).isFalse();
    assertThat(fileCache.size()).isEqualTo(estimateSizeOnDisk(22000));
  }

  @Test
  public void maxEntrySizeUsesLogicalSizeNotBlockAligned() throws Exception {
    // To test that maxEntrySizeInBytes compares against logical size (not on-disk size),
    // we need: logical < maxEntrySizeInBytes < on-disk.
    // Use maxEntrySizeInBytes=2048, blob=1500 bytes (logical), on-disk=4096.
    // If the check correctly uses logical size: 1500 < 2048 → accepted.
    // If it incorrectly used on-disk size: 4096 > 2048 → rejected.
    CASFileCache smallEntryCache =
        new DirectoryEntryCFC(
            root,
            /* maxSizeInBytes= */ 8192,
            /* maxEntrySizeInBytes= */ 2048,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            Maps.newConcurrentMap(),
            /* zstdBufferPool= */ null,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              ByteString content = blobs.get(digest);
              checkArgument(content != null, "blob not found: %s", digest);
              checkArgument(compressor == Compressor.Value.IDENTITY);
              return content.substring((int) offset).newInput();
            });
    smallEntryCache.initializeRootDirectory();
    smallEntryCache.setBlockSizeForTesting(TEST_BLOCK_SIZE);

    byte[] data = new byte[1500]; // logical: 1500, on-disk: 4096
    ByteString blob = ByteString.copyFrom(data);
    Digest digest = DIGEST_UTIL.compute(blob);
    blobs.put(digest, blob);
    Path path = smallEntryCache.put(digest, false).path();
    assertThat(Files.exists(path)).isTrue();
    assertThat(smallEntryCache.size()).isEqualTo(estimateSizeOnDisk(1500));
  }

  @Test
  public void commitRecoversWhenExistingEntryEvictedBeforeReference() throws Exception {
    ByteString targetContent = ByteString.copyFromUtf8("duplicate writer blob");
    Digest targetDigest = DIGEST_UTIL.compute(targetContent);
    String targetKey = CASFileCache.getKey(targetDigest, /* isExecutable= */ false);

    // 5 blocks (20480 bytes): with targetContent (1 block) and paddingBlob (1 block) both
    // unreferenced in the 6-block (24576-byte) cache, putting this blob always evicts targetKey
    // (oldest in LRU) whether or not the duplicate writer still holds its 1-block reservation.
    Blob paddingBlob = new Blob(ByteString.copyFromUtf8("padding blob"), DIGEST_UTIL);
    byte[] evictingData = new byte[17000];
    Arrays.fill(evictingData, (byte) 7);
    Blob evictingBlob = new Blob(ByteString.copyFrom(evictingData), DIGEST_UTIL);

    CountDownLatch duplicateWriterStarted = new CountDownLatch(1);
    CountDownLatch releaseDuplicateWriter = new CountDownLatch(1);
    AtomicBoolean pauseNextFetch = new AtomicBoolean(true);
    AtomicBoolean evictBeforeReference = new AtomicBoolean(false);
    ConcurrentMap<String, Entry> localStorage = Maps.newConcurrentMap();

    CASFileCache raceCache =
        new DirectoryEntryCFC(
            root.resolve("commit-eviction-race"),
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            localStorage,
            /* zstdBufferPool= */ null,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              checkArgument(compressor == Compressor.Value.IDENTITY);
              assertThat(digest).isEqualTo(targetDigest);
              if (pauseNextFetch.compareAndSet(true, false)) {
                duplicateWriterStarted.countDown();
                try {
                  assertThat(releaseDuplicateWriter.await(5, SECONDS)).isTrue();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException(e);
                }
              }
              return targetContent.substring((int) offset).newInput();
            }) {
          @Override
          protected boolean referenceIfExists(String key) throws IOException {
            if (key.equals(targetKey) && evictBeforeReference.compareAndSet(true, false)) {
              try {
                put(evictingBlob);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
              }
            }
            return super.referenceIfExists(key);
          }
        };
    raceCache.initializeRootDirectory();
    raceCache.setBlockSizeForTesting(TEST_BLOCK_SIZE);

    Future<CASFileCache.PathResult> duplicatePut =
        putService.submit(() -> raceCache.put(targetDigest, /* isExecutable= */ false));
    try {
      // Wait until the duplicate writer has reserved space and opened its temp write file.
      assertThat(duplicateWriterStarted.await(5, SECONDS)).isTrue();

      // Winning writer populates targetKey and releases its reference so the entry is evictable.
      Path winningPath = raceCache.put(targetDigest, /* isExecutable= */ false).path();
      raceCache.decrementReference(targetKey);
      // Add a second unreferenced entry after targetKey so targetKey stays oldest in the LRU.
      raceCache.put(paddingBlob);

      // Arm eviction right before the duplicate writer checks referenceIfExists during commit().
      evictBeforeReference.set(true);
      releaseDuplicateWriter.countDown();

      CASFileCache.PathResult duplicateResult = duplicatePut.get(5, SECONDS);
      assertThat(duplicateResult.path().equals(winningPath)).isTrue();
      assertThat(Files.exists(winningPath)).isTrue();
      assertThat(ByteString.copyFrom(Files.readAllBytes(winningPath))).isEqualTo(targetContent);

      Entry entry = localStorage.get(targetKey);
      assertThat(entry).isNotNull();
      assertThat(entry.referenceCount).isEqualTo(1);

      // No leftover temporary write files and exact space accounting (no leaked reservation).
      try (DirectoryStream<Path> tempFiles =
          Files.newDirectoryStream(winningPath.getParent(), targetKey + ".*")) {
        assertThat(tempFiles).isEmpty();
      }
      assertThat(raceCache.size())
          .isEqualTo(
              estimateSizeOnDisk(targetContent.size()) + estimateSizeOnDisk(evictingData.length));

      raceCache.decrementReference(targetKey);
      assertThat(entry.referenceCount).isEqualTo(0);
    } finally {
      releaseDuplicateWriter.countDown();
    }
  }

  @Test
  public void commitDecrementsReferenceWhenDeleteWritePathFails() throws Exception {
    ByteString targetContent = ByteString.copyFromUtf8("delete writePath failure blob");
    Digest targetDigest = DIGEST_UTIL.compute(targetContent);
    String targetKey = CASFileCache.getKey(targetDigest, /* isExecutable= */ false);

    CountDownLatch duplicateWriterStarted = new CountDownLatch(1);
    CountDownLatch releaseDuplicateWriter = new CountDownLatch(1);
    AtomicBoolean pauseNextFetch = new AtomicBoolean(true);
    AtomicBoolean failDelete = new AtomicBoolean(false);
    AtomicBoolean failDecrement = new AtomicBoolean(false);
    ConcurrentMap<String, Entry> localStorage = Maps.newConcurrentMap();

    CASFileCache failureCache =
        new DirectoryEntryCFC(
            root.resolve("commit-delete-failure"),
            /* maxSizeInBytes= */ 24576,
            /* maxEntrySizeInBytes= */ 24576,
            /* hexBucketLevels= */ 1,
            expireService,
            /* accessRecorder= */ directExecutor(),
            localStorage,
            /* zstdBufferPool= */ null,
            /* onPut= */ digest -> {},
            /* onExpire= */ digests -> {},
            /* delegate= */ null,
            /* delegateSkipLoad= */ false,
            (compressor, digest, offset) -> {
              checkArgument(compressor == Compressor.Value.IDENTITY);
              if (pauseNextFetch.compareAndSet(true, false)) {
                duplicateWriterStarted.countDown();
                try {
                  assertThat(releaseDuplicateWriter.await(5, SECONDS)).isTrue();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException(e);
                }
              }
              return targetContent.substring((int) offset).newInput();
            }) {
          @Override
          protected void deleteWritePath(Path writePath) throws IOException {
            if (failDelete.get()) {
              super.deleteWritePath(writePath);
              throw new IOException("simulated writePath delete failure");
            }
            super.deleteWritePath(writePath);
          }

          @Override
          public synchronized void decrementReference(String inputFile) throws IOException {
            if (failDecrement.compareAndSet(true, false)) {
              super.decrementReference(inputFile);
              throw new IOException("simulated decrementReference failure");
            }
            super.decrementReference(inputFile);
          }
        };
    failureCache.initializeRootDirectory();
    failureCache.setBlockSizeForTesting(TEST_BLOCK_SIZE);

    Future<CASFileCache.PathResult> duplicatePut =
        putService.submit(() -> failureCache.put(targetDigest, /* isExecutable= */ false));
    try {
      assertThat(duplicateWriterStarted.await(5, SECONDS)).isTrue();

      // Winning writer populates targetKey and releases its reference.
      failureCache.put(targetDigest, /* isExecutable= */ false);
      failureCache.decrementReference(targetKey);
      Entry entry = localStorage.get(targetKey);
      assertThat(entry).isNotNull();
      assertThat(entry.referenceCount).isEqualTo(0);

      // Duplicate writer references the winning entry, then fails deleting writePath.
      failDelete.set(true);
      failDecrement.set(true);
      releaseDuplicateWriter.countDown();

      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> duplicatePut.get(5, SECONDS));
      assertThat(thrown.getCause()).isInstanceOf(IOException.class);
      assertThat(thrown.getCause()).hasMessageThat().contains("simulated writePath delete failure");
      assertThat(thrown.getCause().getSuppressed()).hasLength(1);
      assertThat(thrown.getCause().getSuppressed()[0])
          .hasMessageThat()
          .contains("simulated decrementReference failure");

      // Winning entry's reference count was decremented back to 0 and no reservation leaked.
      assertThat(entry.referenceCount).isEqualTo(0);
      assertThat(failureCache.size()).isEqualTo(estimateSizeOnDisk(targetContent.size()));
    } finally {
      releaseDuplicateWriter.countDown();
    }
  }

  static class ConcurrentWriteStreamObserver {
    Write write;
    FeedbackOutputStream out;

    ConcurrentWriteStreamObserver(Write write) {
      this.write = write;
    }

    void registerCallback() {
      Futures.addCallback(
          write.getFuture(),
          new FutureCallback<Long>() {
            @Override
            public void onSuccess(Long committedSize) {
              commit();
            }

            @Override
            public void onFailure(Throwable t) {
              // do nothing
            }
          },
          directExecutor());
    }

    synchronized void ownStream() throws Exception {
      this.out = write.getOutput(10, MILLISECONDS, () -> {});
    }

    /**
     * Request 1 may invoke this method for request 2 or vice-versa via callback on
     * write.getFuture(). Synchronization is necessary to prevent conflicts when this method is
     * called simultaneously by different threads.
     */
    synchronized void commit() {
      // critical section
    }

    void write(ByteString data) throws IOException {
      data.writeTo(out);
    }

    void close() throws IOException {
      out.close();
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class NativeFileDirsIndexInMemoryCASFileCacheTest extends CASFileCacheTest {
    public NativeFileDirsIndexInMemoryCASFileCacheTest() throws IOException {
      super(createTempDirectory());
    }

    private static Path createTempDirectory() throws IOException {
      if (Thread.interrupted()) {
        throw new RuntimeException(new InterruptedException());
      }
      return Files.createTempDirectory("native-cas-test");
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class NativeFileDirsIndexInSqliteCASFileCacheTest extends CASFileCacheTest {
    public NativeFileDirsIndexInSqliteCASFileCacheTest() throws IOException {
      super(createTempDirectory());
    }

    private static Path createTempDirectory() throws IOException {
      if (Thread.interrupted()) {
        throw new RuntimeException(new InterruptedException());
      }
      return Files.createTempDirectory("native-cas-test");
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class OsXFileDirsIndexInMemoryCASFileCacheTest extends CASFileCacheTest {
    public OsXFileDirsIndexInMemoryCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.osX().toBuilder()
                          .setAttributeViews("basic", "owner", "posix", "unix")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class OsXFileDirsIndexInSqliteCASFileCacheTest extends CASFileCacheTest {
    public OsXFileDirsIndexInSqliteCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.osX().toBuilder()
                          .setAttributeViews("basic", "owner", "posix", "unix")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class UnixFileDirsIndexInMemoryCASFileCacheTest extends CASFileCacheTest {
    public UnixFileDirsIndexInMemoryCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.unix().toBuilder()
                          .setAttributeViews("basic", "owner", "posix", "unix")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class UnixFileDirsIndexInSqliteCASFileCacheTest extends CASFileCacheTest {
    public UnixFileDirsIndexInSqliteCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.unix().toBuilder()
                          .setAttributeViews("basic", "owner", "posix", "unix")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class WindowsFileDirsIndexInMemoryCASFileCacheTest extends CASFileCacheTest {
    public WindowsFileDirsIndexInMemoryCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.windows().toBuilder()
                          .setAttributeViews("basic", "owner", "dos", "acl", "posix", "user")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  @RunWith(JUnit4.class)
  @SuppressWarnings("PMD.TestClassWithoutTestCases")
  public static class WindowsFileDirsIndexInSqliteCASFileCacheTest extends CASFileCacheTest {
    public WindowsFileDirsIndexInSqliteCASFileCacheTest() {
      super(
          Iterables.getFirst(
              Jimfs.newFileSystem(
                      Configuration.windows().toBuilder()
                          .setAttributeViews("basic", "owner", "dos", "acl", "posix", "user")
                          .build())
                  .getRootDirectories(),
              null));
    }
  }

  private static final class QueuedExecutorService extends AbstractExecutorService {
    private final Deque<Runnable> tasks = new ArrayDeque<>();
    private boolean shutdown = false;

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    public java.util.List<Runnable> shutdownNow() {
      shutdown = true;
      java.util.List<Runnable> pendingTasks = ImmutableList.copyOf(tasks);
      tasks.clear();
      return pendingTasks;
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown && tasks.isEmpty();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return isTerminated();
    }

    @Override
    public void execute(Runnable command) {
      if (shutdown) {
        throw new java.util.concurrent.RejectedExecutionException();
      }
      tasks.add(command);
    }

    void runNext() {
      tasks.remove().run();
    }

    void runAll() {
      while (!tasks.isEmpty()) {
        runNext();
      }
    }
  }
}
