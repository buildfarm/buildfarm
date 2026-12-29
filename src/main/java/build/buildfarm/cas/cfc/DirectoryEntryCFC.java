// Copyright 2025-2026 The Buildfarm Authors. All rights reserved.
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

import static build.buildfarm.common.io.Directories.disableAllWriteAccess;
import static build.buildfarm.common.io.Directories.makeWritable;
import static build.buildfarm.common.io.EvenMoreFiles.setReadOnlyPerms;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.successfulAsList;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.Futures.transformAsync;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.concurrent.TimeUnit.HOURS;

import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.Directory;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.common.BuildfarmExecutors;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.common.io.Directories;
import build.buildfarm.v1test.Digest;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.io.ByteStreams;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.grpc.Context;
import io.grpc.Deadline;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;
import lombok.extern.java.Log;
import org.jspecify.annotations.Nullable;

@Log
public class DirectoryEntryCFC extends CASFileCache {
  private final Cache<Digest, ListenableFuture<Boolean>> fetchers =
      CacheBuilder.newBuilder().build();

  public DirectoryEntryCFC(
      Path root,
      long maxSizeInBytes,
      long maxEntrySizeInBytes,
      int hexBucketLevels,
      ExecutorService expireService,
      Executor accessRecorder,
      ConcurrentMap<String, Entry> storage,
      FixedBufferPool zstdBufferPool,
      Consumer<Digest> onPut,
      Consumer<Iterable<Digest>> onExpire,
      @Nullable ContentAddressableStorage delegate,
      boolean delegateSkipLoad,
      InputStreamFactory externalInputStreamFactory) {
    super(
        root,
        maxSizeInBytes,
        maxEntrySizeInBytes,
        hexBucketLevels,
        expireService,
        accessRecorder,
        storage,
        zstdBufferPool,
        onPut,
        onExpire,
        delegate,
        delegateSkipLoad,
        externalInputStreamFactory);
  }

  public DirectoryEntryCFC(
      Path root,
      long maxSizeInBytes,
      long maxEntrySizeInBytes,
      int hexBucketLevels,
      ExecutorService expireService,
      Executor accessRecorder,
      ConcurrentMap<String, Entry> storage,
      FixedBufferPool zstdBufferPool,
      Consumer<Digest> onPut,
      Consumer<Iterable<Digest>> onExpire,
      @Nullable ContentAddressableStorage delegate,
      boolean delegateSkipLoad,
      InputStreamFactory externalInputStreamFactory,
      long lowBytes,
      long wakeBudgetNanos,
      long idleHeartbeatNanos,
      java.time.Clock clock) {
    super(
        root,
        maxSizeInBytes,
        maxEntrySizeInBytes,
        hexBucketLevels,
        expireService,
        accessRecorder,
        storage,
        zstdBufferPool,
        onPut,
        onExpire,
        delegate,
        delegateSkipLoad,
        externalInputStreamFactory,
        lowBytes,
        wakeBudgetNanos,
        idleHeartbeatNanos,
        clock);
  }

  public DirectoryEntryCFC(
      Path root,
      long maxSizeInBytes,
      long maxEntrySizeInBytes,
      int hexBucketLevels,
      ExecutorService expireService,
      Executor accessRecorder,
      ConcurrentMap<String, Entry> storage,
      FixedBufferPool zstdBufferPool,
      Consumer<Digest> onPut,
      Consumer<Iterable<Digest>> onExpire,
      @Nullable ContentAddressableStorage delegate,
      boolean delegateSkipLoad,
      InputStreamFactory externalInputStreamFactory,
      long lowBytes,
      long wakeBudgetNanos,
      long idleHeartbeatNanos,
      java.time.Clock clock,
      int shardCount) {
    super(
        root,
        maxSizeInBytes,
        maxEntrySizeInBytes,
        hexBucketLevels,
        expireService,
        accessRecorder,
        storage,
        zstdBufferPool,
        onPut,
        onExpire,
        delegate,
        delegateSkipLoad,
        externalInputStreamFactory,
        lowBytes,
        wakeBudgetNanos,
        idleHeartbeatNanos,
        clock,
        shardCount);
  }

  private void computeDirectory(Path path, ImmutableList.Builder<Path> invalidDirectories) {
    String key = path.getFileName().toString();
    try {
      AtomicLong blobSizeInBytes = new AtomicLong();
      Files.walkFileTree(
          path,
          new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
              blobSizeInBytes.addAndGet(
                  estimateSizeOnDisk(attrs.size(), blockSize, /* isHardlink= */ false));
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
              if (attrs.isRegularFile()) {
                blobSizeInBytes.addAndGet(
                    estimateSizeOnDisk(attrs.size(), blockSize, /* isHardlink= */ false));
              }
              return FileVisitResult.CONTINUE;
            }
          });
      Entry e = Entry.orphan(key, blobSizeInBytes.get(), Deadline.after(10, HOURS));
      // Block-align e.size the same way charge() does so the admission check tests the bytes
      // actually reserved below (estimateSizeOnDisk), not the raw aggregate — otherwise a
      // directory could be admitted whose charged cost slightly exceeds the cap.
      long diskSize = estimateSizeOnDisk(e.size, blockSize, /* isHardlink= */ false);
      if (e.size > maxEntrySizeInBytes || e.size == 0 || !tryReserveStartupBytes(key, diskSize)) {
        synchronized (invalidDirectories) {
          invalidDirectories.add(path);
        }
      } else {
        boolean admitted = false;
        try {
          storage.put(key, e);
          // Startup runs before the evictor threads start, so the per-shard LRU lists are not yet
          // under their single-writer contract. linkAtStartup routes this _dir entry to its owning
          // shard and links it under that shard's header lock (serializing concurrent scan
          // threads).
          casShards.linkAtStartup(e, diskSize);
          admitted = true;
        } finally {
          if (!admitted) {
            releaseStartupBytes(key, diskSize);
          }
        }
      }
    } catch (Exception e) {
      log.log(Level.SEVERE, "error processing directory " + path.toString(), e);
      synchronized (invalidDirectories) {
        invalidDirectories.add(path);
      }
    }
  }

  @Override
  protected List<Path> computeDirectories(CacheScanResults cacheScanResults)
      throws InterruptedException {
    // create thread pool
    ExecutorService pool = BuildfarmExecutors.getComputeCachePool();

    ImmutableList.Builder<Path> invalidDirectories = new ImmutableList.Builder<>();
    CacheLoadProgress progress =
        new CacheLoadProgress("Populating directories", cacheScanResults.computeDirs().size());

    for (Path path : cacheScanResults.computeDirs()) {
      pool.execute(
          () -> {
            try {
              computeDirectory(path, invalidDirectories);
            } finally {
              progress.complete();
            }
          });
    }

    joinThreads(pool, progress);

    return invalidDirectories.build();
  }

  @Override
  protected void deleteExpiredKey(Digest digest, String expiredKey) throws IOException {
    if (expiredKey.endsWith("_dir")) {
      Path path = getRemovingPath(digest, expiredKey);
      Directories.remove(path, fileStore);
      // accounting for expiration metric?
    } else {
      super.deleteExpiredKey(digest, expiredKey);
    }
  }

  private void copyLocalFileAndDereference(Path dst, Path src, boolean isExecutable)
      throws IOException {
    // consider charging here, maybe we deserve a digest size...
    try (InputStream in = Files.newInputStream(src)) {
      try (OutputStream out = Files.newOutputStream(dst)) {
        ByteStreams.copy(in, out);
      }
      setReadOnlyPerms(dst, isExecutable, fileStore);
    } finally {
      decrementReference(src.getFileName().toString());
    }
  }

  private <T> T getCompleted(ListenableFuture<? extends T> future) {
    checkState(future.isDone());
    try {
      return future.get();
    } catch (ExecutionException e) {
      // must not happen
      throw new UncheckedExecutionException(e);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  private ListenableFuture<Void> add(
      Path path,
      Digest digest,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      ExecutorService service) {
    Context context = Context.current();
    String suffix = UUID.randomUUID().toString();
    Path filename = path.getFileName();
    String tmpFilename = filename + ".tmp." + suffix;
    Path tmpPath = path.resolveSibling(tmpFilename);

    ListenableFuture<Long> fetched = fetch(tmpPath, digest, directoriesIndex, service);
    ListenableFuture<Void> limited =
        transformAsync(
            fetched,
            weight -> {
              if (Context.current().isCancelled()) {
                return immediateFailedFuture(Context.current().cancellationCause());
              }
              disableAllWriteAccess(tmpPath, fileStore, /* excludeTopLevel= */ true);
              return immediateFuture(null);
            },
            context.fixedContextExecutor(service));
    ListenableFuture<Void> renamed =
        transformAsync(
            limited,
            result -> {
              if (Context.current().isCancelled()) {
                return immediateFailedFuture(Context.current().cancellationCause());
              }
              Files.move(tmpPath, path);
              makeWritable(path, /* writable= */ false, fileStore);
              return immediateFuture(result);
            },
            context.fixedContextExecutor(service));
    Context.CancellationListener cleanupOnCancellation =
        cancelledContext -> {
          Context previous = Context.ROOT.attach();
          try {
            try {
              Directories.remove(tmpPath, fileStore);
            } catch (IOException e) {
              log.log(Level.WARNING, "error removing cancelled directory fetch " + tmpPath, e);
            }
          } finally {
            Context.ROOT.detach(previous);
          }
        };
    context.addListener(cleanupOnCancellation, directExecutor());
    addCallback(
        renamed,
        new FutureCallback<>() {
          @Override
          public void onSuccess(@Nullable Void result) {
            context.removeListener(cleanupOnCancellation);
          }

          @Override
          public void onFailure(Throwable t) {
            if (context.isCancelled()) {
              return;
            }
            context.removeListener(cleanupOnCancellation);
            try {
              Directories.remove(tmpPath, fileStore);
            } catch (IOException removeException) {
              t.addSuppressed(removeException);
            }
          }
        },
        directExecutor());
    return transformAsync(
        renamed,
        result -> {
          String key = filename.toString();
          long blobSizeInBytes = getCompleted(fetched);

          // might be able to clean this call up, need the expiration, but not the boolean
          // consider the file size being too large for the cas
          // consider just calling a safe 'charge' during the enumeration of the size
          // ... since we're consuming the size anyway, but then we have to worry about rolling the
          // partial charge back
          // ... or we just compute early and charge then, though we run the risk of evicting useful
          // blobs for this fetch
          try {
            checkState(charge(key, blobSizeInBytes, new AtomicBoolean()), true);
          } catch (IOException e) {
            return immediateFailedFuture(e);
          }
          Entry e = new Entry(key, blobSizeInBytes, Deadline.after(10, HOURS));
          safeStorageInsertion(key, e);
          return immediateFuture(result);
        },
        service);
  }

  private ListenableFuture<Long> fetch(
      Path path,
      Digest digest,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      ExecutorService service) {
    ImmutableList.Builder<ListenableFuture<Path>> putFuturesBuilder = ImmutableList.builder();
    AtomicLong weight = new AtomicLong();
    try {
      long dirOverhead =
          fetchDirectory(
              path,
              digest,
              directoriesIndex,
              (dst, src, size, isExecutable) -> {
                copyLocalFileAndDereference(dst, src, isExecutable);
                weight.addAndGet(estimateSizeOnDisk(size, blockSize, /* isHardlink= */ false));
              },
              putFuturesBuilder,
              service);
      weight.addAndGet(dirOverhead);
    } catch (Exception e) {
      return immediateFailedFuture(e);
    }
    ImmutableList<ListenableFuture<Path>> putFutures = putFuturesBuilder.build();

    // is there a better wrapper for this?
    // should probably destroy the directory on failure
    return transformAsync(
        successfulAsList(putFutures),
        paths -> {
          ImmutableList.Builder<Throwable> failures = ImmutableList.builder();
          boolean failed = false;
          for (int i = 0; i < paths.size(); i++) {
            if (Context.current().isCancelled()) {
              return immediateFailedFuture(Context.current().cancellationCause());
            }
            Path putPath = paths.get(i);
            if (putPath == null) {
              failed = true;
              try {
                putFutures.get(i).get();
                // should never get here
              } catch (ExecutionException e) {
                failures.add(e.getCause());
              } catch (Throwable t) {
                // cancelled or interrupted during get
                failures.add(t);
              }
            }
          }
          if (failed) {
            return immediateFailedFuture(new PutDirectoryException(path, digest, failures.build()));
          }
          return immediateFuture(weight.get());
        },
        service);
  }

  public ListenableFuture<PathResult> putDirectory(
      Digest digest,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      ExecutorService service) {
    Path path = getDirectoryPath(digest);
    String key = path.getFileName().toString();
    try {
      if (referenceIfExists(key)) {
        return immediateFuture(new PathResult(path, false));
      }
    } catch (IOException e) {
      return immediateFailedFuture(e);
    }
    // A newly inserted entry owns the fetch creator's reference; followers acquire their own.
    ListenableFuture<Boolean> fetch;
    // true if we were the creator of the fetch
    AtomicBoolean owner = new AtomicBoolean();
    try {
      fetch =
          fetchers.get(
              digest,
              () -> {
                owner.set(true);
                if (referenceIfExists(key)) {
                  return immediateFuture(false);
                }
                return transform(
                    add(path, digest, directoriesIndex, service), result -> true, directExecutor());
              });
    } catch (ExecutionException e) {
      return immediateFailedFuture(e);
    }
    // Register cleanup after get has stored the future, including synchronous completion/failure.
    ListenableFuture<Boolean> pendingFetch = fetch;
    if (owner.get()) {
      fetch.addListener(() -> fetchers.asMap().remove(digest, pendingFetch), directExecutor());
    } else {
      // Followers acquire their own reference; the creator already owns one.
      fetch =
          transformAsync(
              fetch,
              result -> {
                // The owner's reference may have been released and evicted before this callback.
                try {
                  if (!referenceIfExists(key)) {
                    fetchers.asMap().remove(digest, pendingFetch);
                    return transform(
                        putDirectory(digest, directoriesIndex, service),
                        PathResult::isMissed,
                        directExecutor());
                  }
                } catch (IOException e) {
                  return immediateFailedFuture(e);
                }
                return immediateFuture(result);
              },
              directExecutor());
    }
    return transform(fetch, missed -> new PathResult(path, missed), directExecutor());
  }

  @Override
  public void decrementReferences(
      Iterable<String> inputFiles,
      Iterable<build.bazel.remote.execution.v2.Digest> inputDirectories,
      DigestFunction.Value digestFunction)
      throws IOException {
    Iterable<String> directoryDigests =
        Iterables.transform(
            inputDirectories,
            digest -> getDirectoryKey(DigestUtil.fromDigest(digest, digestFunction)));
    decrementInputReferences(Iterables.concat(inputFiles, directoryDigests));
  }

  @Override
  protected List<ListenableFuture<Void>> unlinkAndExpireDirectories(
      Entry entry, ExecutorService service) {
    // The evictor has already detached this entry from the LRU before calling. No
    // directory-table state to drain (DirectoryEntryCFC uses inline trees).
    if (entry.refCount() != 0) {
      log.log(Level.SEVERE, "removed referenced entry " + entry.key);
    }
    return ImmutableList.of(immediateFuture(null));
  }
}
