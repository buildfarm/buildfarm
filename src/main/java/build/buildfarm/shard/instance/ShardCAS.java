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

package build.buildfarm.shard.instance;

import static build.buildfarm.cas.ContentAddressableStorage.POPULATE_SIZE_FOR_HASH;
import static build.buildfarm.cas.ContentAddressableStorage.filterMissingDigests;
import static build.buildfarm.shard.Util.SHARD_IS_RETRIABLE;
import static build.buildfarm.shard.Util.correctMissingBlob;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.Futures.transformAsync;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

import build.bazel.remote.execution.v2.ChunkingFunction;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.Digest;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.cas.BlobReads;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.EntryLimitException;
import build.buildfarm.common.Write;
import build.buildfarm.common.config.BuildfarmConfigs;
import build.buildfarm.common.grpc.UniformDelegateServerCallStreamObserver;
import build.buildfarm.instance.Instance;
import build.buildfarm.instance.stub.StubInstance;
import build.buildfarm.shard.RemoteInputStreamFactory;
import build.buildfarm.shard.Shard;
import build.buildfarm.shard.Util;
import build.buildfarm.shard.WorkerStubs;
import build.buildfarm.shard.WorkersCallback;
import build.buildfarm.shard.Writes;
import com.google.common.base.Stopwatch;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.Status.Code;
import io.grpc.StatusException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.prometheus.client.Counter;
import io.prometheus.client.Histogram;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.AbstractMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.stream.Collectors;
import lombok.extern.java.Log;

/** Routes CAS operations through the shard backplane to the workers that hold the blobs. */
@Log
final class ShardCAS implements ContentAddressableStorage {
  private static final Counter casHitCounter =
      Counter.build()
          .name("cas_hit")
          .help("Number of successful CAS hits from worker-worker.")
          .register();
  private static final Counter casMissCounter =
      Counter.build().name("cas_miss").help("Number of CAS misses from worker-worker.").register();
  private static final Histogram ioMetric =
      Histogram.build()
          .name("io_bytes_read")
          .buckets(new double[] {10, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000})
          .help("Read I/O (bytes)")
          .register();

  private final Backplane backplane;
  private final LoadingCache<String, StubInstance> workerStubs;
  private final Random rand;
  private final RemoteInputStreamFactory remoteInputStreamFactory;
  private final Writes writes = new Writes(this::writeInstanceSupplier);
  private final long maxEntrySizeBytes;

  ShardCAS(
      Backplane backplane,
      LoadingCache<String, StubInstance> workerStubs,
      Random rand,
      long maxEntrySizeBytes) {
    this.backplane = backplane;
    this.workerStubs = workerStubs;
    this.rand = rand;
    this.maxEntrySizeBytes = maxEntrySizeBytes;
    remoteInputStreamFactory =
        new RemoteInputStreamFactory(
            backplane, rand, workerStubs, this::removeMalfunctioningWorker);
  }

  @Override
  public boolean contains(build.buildfarm.v1test.Digest digest, Digest.Builder result) {
    return Futures.getUnchecked(
        Futures.transform(
            findMissingBlobs(
                ImmutableList.of(DigestUtil.toDigest(digest)),
                digest.getDigestFunction(),
                RequestMetadata.getDefaultInstance()),
            missing -> containsResult(digest, result, missing),
            directExecutor()));
  }

  @Override
  public boolean contains(
      build.buildfarm.v1test.Digest digest, Digest.Builder result, RequestMetadata requestMetadata)
      throws InterruptedException {
    return containsResult(
        digest,
        result,
        await(
            findMissingBlobs(
                ImmutableList.of(DigestUtil.toDigest(digest)),
                digest.getDigestFunction(),
                requestMetadata)));
  }

  private static boolean containsResult(
      build.buildfarm.v1test.Digest digest,
      Digest.Builder result,
      Iterable<Digest> missingOrPopulated) {
    if (digest.getSize() == POPULATE_SIZE_FOR_HASH) {
      Digest resolved = Iterables.getOnlyElement(missingOrPopulated, null);
      if (resolved == null || resolved.getSizeBytes() == POPULATE_SIZE_FOR_HASH) {
        return false;
      }
      if (result != null) {
        result.mergeFrom(resolved);
      }
      return true;
    }
    return Iterables.isEmpty(missingOrPopulated);
  }

  private static <T> T await(ListenableFuture<T> future) throws InterruptedException {
    try {
      return future.get();
    } catch (ExecutionException e) {
      throwIfUnchecked(e.getCause());
      throw new UncheckedExecutionException(e.getCause());
    }
  }

  @Override
  public Iterable<Digest> findMissingBlobs(
      Iterable<Digest> digests, DigestFunction.Value digestFunction) throws InterruptedException {
    return await(findMissingBlobs(digests, digestFunction, RequestMetadata.getDefaultInstance()));
  }

  @Override
  public ListenableFuture<Iterable<Digest>> findMissingBlobs(
      Iterable<Digest> digests,
      DigestFunction.Value digestFunction,
      RequestMetadata requestMetadata) {
    Iterable<Digest> nonEmptyDigests =
        Iterables.filter(digests, digest -> digest.getSizeBytes() != 0);
    if (Iterables.isEmpty(nonEmptyDigests)) {
      return immediateFuture(ImmutableList.of());
    }
    return BuildfarmConfigs.getInstance().getServer().isFindMissingBlobsViaBackplane()
        ? findMissingBlobsViaBackplane(nonEmptyDigests, digestFunction, requestMetadata)
        : findMissingBlobsQueryingEachWorker(nonEmptyDigests, digestFunction, requestMetadata);
  }

  class FindMissingResponseEntry {
    final String worker;
    final long elapsedMicros;
    final Throwable exception;
    final int stillMissingAfter;

    FindMissingResponseEntry(
        String worker, long elapsedMicros, Throwable exception, int stillMissingAfter) {
      this.worker = worker;
      this.elapsedMicros = elapsedMicros;
      this.exception = exception;
      this.stillMissingAfter = stillMissingAfter;
    }
  }

  // A more accurate way to verify missing blobs is to ask the CAS participants directly if they
  // have the blobs.  To do this, we get all the worker nodes that are participating in the CAS
  // as a random list to begin our search.  If there are no workers available, tell the client all
  // blobs are missing.
  private ListenableFuture<Iterable<Digest>> findMissingBlobsQueryingEachWorker(
      Iterable<Digest> nonEmptyDigests,
      DigestFunction.Value digestFunction,
      RequestMetadata requestMetadata) {
    Deque<String> workers;
    try {
      List<String> workersList =
          backplane.getStorageWorkers().stream()
              .map(w -> w.getEndpoint())
              .collect(Collectors.toList());
      Collections.shuffle(workersList, rand);
      workers = new ArrayDeque<>(workersList);
    } catch (IOException e) {
      return immediateFailedFuture(Status.fromThrowable(e).asException());
    }
    if (workers.isEmpty()) {
      return immediateFuture(nonEmptyDigests);
    }
    // yup, need to filter and sort these so we know when we're done
    Set<String> completeHashes =
        FluentIterable.from(nonEmptyDigests)
            .filter(digest -> digest.getSizeBytes() == POPULATE_SIZE_FOR_HASH)
            .transform(Digest::getHash)
            .toSet();

    // Search through all of the workers to decide which CAS blobs are missing.
    SettableFuture<Iterable<Digest>> missingDigestsFuture = SettableFuture.create();
    findMissingBlobsOnWorker(
        UUID.randomUUID().toString(),
        nonEmptyDigests,
        completeHashes,
        digestFunction,
        workers,
        /* responses= */ ImmutableList.builder(),
        /* populatedDigests= */ ImmutableList.builder(),
        Iterables.size(nonEmptyDigests),
        Context.current().fixedContextExecutor(directExecutor()),
        missingDigestsFuture,
        requestMetadata);
    return missingDigestsFuture;
  }

  // This is a faster strategy to check missing blobs which does not require querying the CAS.
  // With hundreds of worker machines, it may be too expensive to query all of them for "find
  // missing blobs".
  // Workers register themselves with the backplane for a 30-second window, and if they fail to
  // re-register within this time frame, they are automatically removed from the backplane. While
  // this alternative strategy for finding missing blobs is faster and more cost-effective than
  // the exhaustive approach of querying each worker to find the digest, it comes with a higher
  // risk of returning expired workers despite filtering by active workers below. This is because
  // the strategy may return workers that have expired in the last 30 seconds. However, checking
  // workers directly is not a guarantee either since workers could leave the cluster after being
  // queried. Ultimately, it will come down to the client's resiliency if the backplane is
  // out-of-date and the server lies about which blobs are actually present. We provide this
  // alternative strategy for calculating missing blobs.
  private ListenableFuture<Iterable<Digest>> findMissingBlobsViaBackplane(
      Iterable<Digest> nonEmptyDigests,
      DigestFunction.Value digestFunction,
      RequestMetadata requestMetadata) {
    try {
      Set<Digest> uniqueDigests = new HashSet<>();
      nonEmptyDigests.forEach(uniqueDigests::add);
      // convert in, convert out?
      Map<build.buildfarm.v1test.Digest, Set<String>> foundBlobs =
          backplane.getBlobDigestsWorkers(
              Iterables.transform(uniqueDigests, d -> DigestUtil.fromDigest(d, digestFunction)));
      Set<String> workerSet =
          backplane.getStorageWorkers().stream()
              .map(w -> w.getEndpoint())
              .collect(Collectors.toSet());
      Map<String, Long> workersStartTime = backplane.getWorkersStartTimeInEpochSecs(workerSet);
      Map<Digest, Set<String>> digestAndWorkersMap =
          uniqueDigests.stream()
              .map(
                  digest -> {
                    Set<String> initialWorkers =
                        foundBlobs.getOrDefault(
                            DigestUtil.fromDigest(digest, digestFunction), Collections.emptySet());
                    return new AbstractMap.SimpleEntry<>(
                        digest,
                        filterAndAdjustWorkersForDigest(
                            DigestUtil.fromDigest(digest, digestFunction),
                            initialWorkers,
                            workerSet,
                            workersStartTime));
                  })
              .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

      ListenableFuture<Iterable<Digest>> missingDigestFuture =
          immediateFuture(
              digestAndWorkersMap.entrySet().stream()
                  .filter(entry -> entry.getValue().isEmpty())
                  .map(Map.Entry::getKey)
                  .collect(Collectors.toList()));
      return transformAsync(
          missingDigestFuture,
          (missingDigest) -> {
            extendLeaseForDigests(digestAndWorkersMap, digestFunction, requestMetadata);
            return immediateFuture(missingDigest);
          },
          // Propagate context values but don't cascade its cancellation for downstream calls.
          Context.current().fork().fixedContextExecutor(directExecutor()));
    } catch (Exception e) {
      log.log(Level.SEVERE, "find missing blob via backplane failed", e);
      return immediateFailedFuture(Status.fromThrowable(e).asException());
    }
  }

  private Set<String> filterAndAdjustWorkersForDigest(
      build.buildfarm.v1test.Digest digest,
      Set<String> originalWorkerSetWithDigest,
      Set<String> activeWorkers,
      Map<String, Long> workersStartTime) {
    long insertTime;
    try {
      insertTime = backplane.getDigestInsertTime(digest);
    } catch (IOException e) {
      log.log(
          Level.WARNING,
          format("failed to get digest (%s) insertion time", DigestUtil.toString(digest)));
      return Collections.emptySet();
    }
    Set<String> activeWorkersWithDigest =
        Sets.intersection(originalWorkerSetWithDigest, activeWorkers);
    Set<String> workersStartedBeforeDigestInsertion =
        activeWorkersWithDigest.stream()
            .filter(
                worker ->
                    workersStartTime.getOrDefault(worker, Instant.now().getEpochSecond())
                        < insertTime)
            .collect(Collectors.toSet());
    Set<String> workersToBeRemoved =
        Sets.difference(originalWorkerSetWithDigest, workersStartedBeforeDigestInsertion)
            .immutableCopy();
    if (!workersToBeRemoved.isEmpty()) {
      try {
        log.log(
            Level.FINE,
            format("adjusting locations for the digest %s", DigestUtil.toString(digest)));
        backplane.adjustBlobLocations(digest, Collections.emptySet(), workersToBeRemoved);
      } catch (IOException e) {
        log.log(
            Level.WARNING,
            format("error adjusting blob location for %s", DigestUtil.toString(digest)),
            e);
      }
    }
    return workersStartedBeforeDigestInsertion;
  }

  private void extendLeaseForDigests(
      Map<Digest, Set<String>> digestAndWorkersMap,
      DigestFunction.Value digestFunction,
      RequestMetadata requestMetadata) {
    Map<String, Set<Digest>> workerAndDigestMap = new HashMap<>();
    digestAndWorkersMap.forEach(
        (digest, workers) ->
            workers.forEach(
                worker ->
                    workerAndDigestMap.computeIfAbsent(worker, w -> new HashSet<>()).add(digest)));

    workerAndDigestMap.forEach(
        (worker, digests) ->
            workerStub(worker).findMissingBlobs(digests, digestFunction, requestMetadata));

    try {
      backplane.updateDigestsExpiry(
          Iterables.transform(
              digestAndWorkersMap.keySet(), d -> DigestUtil.fromDigest(d, digestFunction)));
    } catch (IOException e) {
      log.log(
          Level.WARNING,
          format(
              "Failed to update expiry duration for digests (%s) insertion time",
              digestAndWorkersMap.keySet()));
    }
  }

  private void findMissingBlobsOnWorker(
      String requestId,
      Iterable<Digest> blobDigests,
      Set<String> completeHashes,
      DigestFunction.Value digestFunction,
      Deque<String> workers,
      ImmutableList.Builder<FindMissingResponseEntry> responses,
      ImmutableList.Builder<Digest> populatedDigests,
      int originalSize,
      Executor executor,
      SettableFuture<Iterable<Digest>> missingDigestsFuture,
      RequestMetadata requestMetadata) {
    String worker = workers.removeFirst();
    ListenableFuture<Iterable<Digest>> workerMissingBlobsFuture =
        workerStub(worker).findMissingBlobs(blobDigests, digestFunction, requestMetadata);

    Stopwatch stopwatch = Stopwatch.createStarted();
    addCallback(
        workerMissingBlobsFuture,
        new FutureCallback<>() {
          @Override
          public void onSuccess(Iterable<Digest> missingDigests) {
            // filter digests for members of completeHashes
            // any matching are added to the populatedDigests
            // any not matching remain as missingDigests
            missingDigests =
                filterMissingDigests(missingDigests, completeHashes, populatedDigests::add);
            // no more missingDigests means our result is set
            if (Iterables.isEmpty(missingDigests) || workers.isEmpty()) {
              missingDigestsFuture.set(Iterables.concat(populatedDigests.build(), missingDigests));
            } else {
              responses.add(
                  new FindMissingResponseEntry(
                      worker,
                      stopwatch.elapsed(MICROSECONDS),
                      null,
                      Iterables.size(missingDigests)));
              findMissingBlobsOnWorker(
                  requestId,
                  missingDigests,
                  completeHashes,
                  digestFunction,
                  workers,
                  responses,
                  populatedDigests,
                  originalSize,
                  executor,
                  missingDigestsFuture,
                  requestMetadata);
            }
          }

          @Override
          public void onFailure(Throwable t) {
            responses.add(
                new FindMissingResponseEntry(
                    worker, stopwatch.elapsed(MICROSECONDS), t, Iterables.size(blobDigests)));
            Status status = Status.fromThrowable(t);
            if (status.getCode() == Code.UNAVAILABLE || status.getCode() == Code.UNIMPLEMENTED) {
              removeMalfunctioningWorker(worker, t, "findMissingBlobs(" + requestId + ")");
            } else if (status.getCode() == Code.DEADLINE_EXCEEDED) {
              for (FindMissingResponseEntry response : responses.build()) {
                log.log(
                    response.exception == null ? Level.WARNING : Level.SEVERE,
                    format(
                        "DEADLINE_EXCEEDED: findMissingBlobs(%s) %s: %d remaining of %d %dus%s",
                        requestId,
                        response.worker,
                        response.stillMissingAfter,
                        originalSize,
                        response.elapsedMicros,
                        response.exception != null ? ": " + response.exception.toString() : ""));
              }
              missingDigestsFuture.setException(status.asException());
            } else if (status.getCode() == Code.CANCELLED
                || Context.current().isCancelled()
                || !SHARD_IS_RETRIABLE.test(status)) {
              // do nothing further if we're cancelled
              missingDigestsFuture.setException(status.asException());
            } else {
              // why not, always
              workers.addLast(worker);
            }

            if (!missingDigestsFuture.isDone()) {
              if (workers.isEmpty()) {
                missingDigestsFuture.set(Iterables.concat(populatedDigests.build(), blobDigests));
              } else {
                findMissingBlobsOnWorker(
                    requestId,
                    blobDigests,
                    completeHashes,
                    digestFunction,
                    workers,
                    responses,
                    populatedDigests,
                    originalSize,
                    executor,
                    missingDigestsFuture,
                    requestMetadata);
              }
            }
          }
        },
        executor);
  }

  private void fetchBlobFromWorker(
      Compressor.Value compressor,
      build.buildfarm.v1test.Digest blobDigest,
      Deque<String> workers,
      long offset,
      long count,
      ServerCallStreamObserver<ByteString> blobObserver,
      RequestMetadata requestMetadata) {
    String worker = workers.removeFirst();
    workerStub(worker)
        .getBlob(
            compressor,
            blobDigest,
            offset,
            count,
            new UniformDelegateServerCallStreamObserver<ByteString>(blobObserver) {
              long received = 0;

              @Override
              public void onNext(ByteString nextChunk) {
                blobObserver.onNext(nextChunk);
                received += nextChunk.size();
                ioMetric.observe(nextChunk.size());
              }

              @Override
              public void onError(Throwable t) {
                Status status = Status.fromThrowable(t);
                if (status.getCode() == Code.UNAVAILABLE
                    || status.getCode() == Code.UNIMPLEMENTED) {
                  removeMalfunctioningWorker(
                      worker, t, "getBlob(" + DigestUtil.toString(blobDigest) + ")");
                } else if (status.getCode() == Code.NOT_FOUND) {
                  casMissCounter.inc();
                  log.log(
                      BuildfarmConfigs.getInstance().getServer().isEnsureOutputsPresent()
                          ? Level.WARNING
                          : Level.FINER,
                      worker + " did not contain " + DigestUtil.toString(blobDigest));
                  // ignore this, the worker will update the backplane eventually
                } else if (status.getCode() != Code.DEADLINE_EXCEEDED
                    && SHARD_IS_RETRIABLE.test(status)) {
                  // why not, always
                  workers.addLast(worker);
                } else {
                  log.log(
                      Level.WARNING,
                      format(
                          "%s: read(%s) on worker %s after %d bytes of content",
                          status.getCode().name(),
                          DigestUtil.toString(blobDigest),
                          worker,
                          received));
                  blobObserver.onError(t);
                  return;
                }

                if (workers.isEmpty()) {
                  blobObserver.onError(Status.NOT_FOUND.asException());
                } else {
                  if (count < received) {
                    blobObserver.onError(
                        new IllegalArgumentException(
                            format("count (%d) < received (%d)", count, received)));
                  } else {
                    long nextCount = count - received;
                    if (nextCount == 0) {
                      // be gracious and terminate the blobObserver here
                      onCompleted();
                    } else {
                      try {
                        fetchBlobFromWorker(
                            compressor,
                            blobDigest,
                            workers,
                            offset + received,
                            nextCount,
                            blobObserver,
                            requestMetadata);
                      } catch (Exception e) {
                        blobObserver.onError(e);
                      }
                    }
                  }
                }
              }

              @Override
              public void onCompleted() {
                blobObserver.onCompleted();
                casHitCounter.inc();
              }
            },
            requestMetadata);
  }

  @Override
  public void get(
      Compressor.Value compressor,
      build.buildfarm.v1test.Digest blobDigest,
      long offset,
      long count,
      ServerCallStreamObserver<ByteString> blobObserver,
      RequestMetadata requestMetadata) {
    List<String> workersList;
    Set<String> workerSet;
    Set<String> locationSet;
    try {
      workerSet =
          backplane.getStorageWorkers().stream()
              .map(w -> w.getEndpoint())
              .collect(Collectors.toSet());
      locationSet = backplane.getBlobLocationSet(blobDigest);
      workersList = new ArrayList<>(Sets.intersection(locationSet, workerSet));
    } catch (IOException e) {
      blobObserver.onError(e);
      return;
    }
    boolean emptyWorkerList = workersList.isEmpty();
    final ListenableFuture<List<String>> populatedWorkerListFuture;
    if (emptyWorkerList) {
      log.log(
          Level.FINER,
          format(
              "worker list was initially empty for %s, attempting to correct",
              DigestUtil.toString(blobDigest)));
      populatedWorkerListFuture =
          transform(
              correctMissingBlob(
                  backplane,
                  workerSet,
                  locationSet,
                  this::workerStub,
                  blobDigest,
                  directExecutor(),
                  RequestMetadata.getDefaultInstance()),
              (foundOnWorkers) -> {
                log.log(
                    Level.FINER,
                    format(
                        "worker list was corrected for %s to be %s",
                        DigestUtil.toString(blobDigest), foundOnWorkers.toString()));
                Iterables.addAll(workersList, foundOnWorkers);
                return workersList;
              },
              directExecutor());
    } else {
      populatedWorkerListFuture = immediateFuture(workersList);
    }

    Context ctx = Context.current();
    ServerCallStreamObserver<ByteString> chunkObserver =
        new UniformDelegateServerCallStreamObserver<ByteString>(blobObserver) {
          boolean triedCheck = emptyWorkerList;

          @Override
          public void onNext(ByteString nextChunk) {
            blobObserver.onNext(nextChunk);
          }

          @Override
          public void onError(Throwable t) {
            Status status = Status.fromThrowable(t);
            if (status.getCode() == Code.NOT_FOUND && !triedCheck) {
              triedCheck = true;
              workersList.clear();
              final ListenableFuture<List<String>> workersListFuture;
              log.log(
                  Level.FINER,
                  format(
                      "worker list was depleted for %s, attempting to correct",
                      DigestUtil.toString(blobDigest)));
              workersListFuture =
                  transform(
                      correctMissingBlob(
                          backplane,
                          workerSet,
                          locationSet,
                          ShardCAS.this::workerStub,
                          blobDigest,
                          directExecutor(),
                          RequestMetadata.getDefaultInstance()),
                      (foundOnWorkers) -> {
                        log.log(
                            Level.FINER,
                            format(
                                "worker list was corrected after depletion for %s to be %s",
                                DigestUtil.toString(blobDigest), foundOnWorkers.toString()));
                        Iterables.addAll(workersList, foundOnWorkers);
                        return workersList;
                      },
                      directExecutor());
              final ServerCallStreamObserver<ByteString> checkedChunkObserver = this;
              addCallback(
                  workersListFuture,
                  new WorkersCallback(rand) {
                    @Override
                    public void onQueue(Deque<String> workers) {
                      ctx.run(
                          () -> {
                            try {
                              fetchBlobFromWorker(
                                  compressor,
                                  blobDigest,
                                  workers,
                                  offset,
                                  count,
                                  checkedChunkObserver,
                                  requestMetadata);
                            } catch (Exception e) {
                              onFailure(e);
                            }
                          });
                    }

                    @Override
                    public void onFailure(Throwable t) {
                      blobObserver.onError(t);
                    }
                  },
                  directExecutor());
            } else {
              blobObserver.onError(t);
            }
          }

          @Override
          public void onCompleted() {
            blobObserver.onCompleted();
          }
        };
    addCallback(
        populatedWorkerListFuture,
        new WorkersCallback(rand) {
          @Override
          public void onQueue(Deque<String> workers) {
            ctx.run(
                () -> {
                  try {
                    fetchBlobFromWorker(
                        compressor,
                        blobDigest,
                        workers,
                        offset,
                        count,
                        chunkObserver,
                        requestMetadata);
                  } catch (Exception e) {
                    onFailure(e);
                  }
                });
          }

          @Override
          public void onFailure(Throwable t) {
            blobObserver.onError(t);
          }
        },
        directExecutor());
  }

  private Instance writeInstanceSupplier() {
    String worker = getRandomWritingWorker();
    return workerStub(worker);
  }

  String getRandomWritingWorker() {
    try {
      return Shard.getRandomWritingWorker(backplane, rand);
    } catch (NoAvailableWorkersException e) {
      throw Status.UNAVAILABLE.withDescription(e.getMessage()).withCause(e).asRuntimeException();
    } catch (IOException e) {
      throw Status.fromThrowable(e).asRuntimeException();
    }
  }

  private Instance workerStub(String worker) {
    return WorkerStubs.get(workerStubs, worker);
  }

  @Override
  public InputStream newInput(
      Compressor.Value compressor, build.buildfarm.v1test.Digest digest, long offset)
      throws IOException {
    return remoteInputStreamFactory.newInput(compressor, digest, offset);
  }

  @Override
  public InputStream newInput(
      Compressor.Value compressor,
      build.buildfarm.v1test.Digest digest,
      long offset,
      long deadlineAfter,
      TimeUnit deadlineAfterUnits,
      RequestMetadata requestMetadata)
      throws IOException {
    return remoteInputStreamFactory.newInput(
        compressor, digest, offset, deadlineAfter, deadlineAfterUnits, requestMetadata);
  }

  @Override
  public ListenableFuture<ByteString> getFuture(
      Compressor.Value compressor,
      build.buildfarm.v1test.Digest digest,
      long count,
      RequestMetadata requestMetadata) {
    return BlobReads.fromStream(
        observer -> get(compressor, digest, 0, count, observer, requestMetadata));
  }

  @Override
  public Blob get(build.buildfarm.v1test.Digest digest) {
    try (InputStream input = newInput(Compressor.Value.IDENTITY, digest, 0)) {
      return new Blob(ByteString.readFrom(input), digest);
    } catch (NoSuchFileException e) {
      return null;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public boolean isReadOnly() {
    return false;
  }

  @Override
  public void waitForWritable(java.time.Duration timeout) {
    // Writes are routed to an eligible worker when they are opened.
  }

  @Override
  public Write getWrite(
      Compressor.Value compressor,
      build.buildfarm.v1test.Digest digest,
      UUID uuid,
      RequestMetadata requestMetadata)
      throws EntryLimitException {
    return writes.get(compressor, digest, uuid, requestMetadata);
  }

  @Override
  public void put(Blob blob) throws InterruptedException {
    try {
      build.buildfarm.instance.Utils.putBlob(
          this::getWrite,
          Compressor.Value.IDENTITY,
          blob.getDigest(),
          blob.getData(),
          BuildfarmConfigs.getInstance().getServer().getCasWriteTimeout(),
          SECONDS,
          RequestMetadata.getDefaultInstance());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (StatusException e) {
      throw e.getStatus().asRuntimeException();
    }
  }

  @Override
  public void put(Blob blob, Runnable onExpiration) {
    throw new UnsupportedOperationException("Shard CAS does not provide expiration callbacks");
  }

  @Override
  public long maxEntrySize() {
    return maxEntrySizeBytes;
  }

  private void removeMalfunctioningWorker(String worker, Throwable t, String context) {
    Util.removeMalfunctioningWorker(backplane, worker, t, context, workerStubs);
  }

  private void splitBlobOnWorker(
      build.buildfarm.v1test.Digest blobDigest,
      ChunkingFunction.Value chunkingFunction,
      Deque<String> workers,
      StreamObserver<Digest> digestObserver,
      RequestMetadata requestMetadata) {
    String worker = workers.removeFirst();
    workerStub(worker)
        .splitBlob(
            blobDigest,
            chunkingFunction,
            new StreamObserver<Digest>() {
              @Override
              public void onNext(Digest digest) {
                digestObserver.onNext(digest);
              }

              @Override
              public void onError(Throwable t) {
                Status status = Status.fromThrowable(t);
                if (status.getCode() == Code.UNAVAILABLE) {
                  removeMalfunctioningWorker(
                      worker, t, "splitBlob(" + DigestUtil.toString(blobDigest) + ")");
                } else if (status.getCode() == Code.NOT_FOUND) {
                  casMissCounter.inc();
                  log.log(
                      BuildfarmConfigs.getInstance().getServer().isEnsureOutputsPresent()
                          ? Level.WARNING
                          : Level.FINER,
                      worker + " did not contain " + DigestUtil.toString(blobDigest));
                  // ignore this, the worker will update the backplane eventually
                } else if (status.getCode() != Code.DEADLINE_EXCEEDED
                    && SHARD_IS_RETRIABLE.test(status)) {
                  // SPECIAL splitBlob - we may want to increase the timeout for this - we have a
                  // potentially variable amount of processing to do here

                  // why not, always
                  workers.addLast(worker);
                } else {
                  log.log(
                      Level.WARNING,
                      format(
                          "%s: splitBlob(%s) on worker %s",
                          status.getCode().name(), DigestUtil.toString(blobDigest), worker));
                  digestObserver.onError(t);
                  return;
                }

                // in failover, above is mostly boilerplate
                if (workers.isEmpty()) {
                  digestObserver.onError(Status.NOT_FOUND.asException());
                  return;
                }

                try {
                  splitBlobOnWorker(
                      blobDigest, chunkingFunction, workers, digestObserver, requestMetadata);
                } catch (Exception e) {
                  digestObserver.onError(e);
                }
              }

              @Override
              public void onCompleted() {
                digestObserver.onCompleted();
              }
            },
            requestMetadata);
  }

  private ListenableFuture<List<String>> blobDigestWorkers(
      build.buildfarm.v1test.Digest blobDigest) {
    /* snip this below into something sensible */
    List<String> workersList;
    Set<String> workerSet;
    Set<String> locationSet;
    try {
      // this needs to be async'd
      workerSet =
          backplane.getStorageWorkers().stream()
              .map(w -> w.getEndpoint())
              .collect(Collectors.toSet());
      locationSet = backplane.getBlobLocationSet(blobDigest);
      workersList = new ArrayList<>(Sets.intersection(locationSet, workerSet));
    } catch (IOException e) {
      return immediateFailedFuture(e);
    }
    if (!workersList.isEmpty()) {
      return immediateFuture(workersList);
    }

    log.log(
        Level.FINER,
        format(
            "worker list was initially empty for %s, attempting to correct",
            DigestUtil.toString(blobDigest)));
    return transform(
        correctMissingBlob(
            backplane,
            workerSet,
            locationSet,
            this::workerStub,
            blobDigest,
            directExecutor(),
            RequestMetadata.getDefaultInstance()),
        foundOnWorkers -> {
          log.log(
              Level.FINER,
              format(
                  "worker list was corrected for %s to be %s",
                  DigestUtil.toString(blobDigest), foundOnWorkers.toString()));
          Iterables.addAll(workersList, foundOnWorkers);
          return workersList;
        },
        directExecutor());
  }

  @Override
  public void splitBlob(
      build.buildfarm.v1test.Digest blobDigest,
      ChunkingFunction.Value chunkingFunction,
      StreamObserver<Digest> digestObserver,
      RequestMetadata requestMetadata) {
    // try to land this request on a shard with the digest
    Context ctx = Context.current();
    addCallback(
        blobDigestWorkers(blobDigest),
        new WorkersCallback(rand) {
          void request(Deque<String> workers) {
            try {
              splitBlobOnWorker(
                  blobDigest, chunkingFunction, workers, digestObserver, requestMetadata);
            } catch (Exception e) {
              onFailure(e);
            }
          }

          @Override
          public void onQueue(Deque<String> workers) {
            ctx.run(() -> request(workers));
          }

          @Override
          public void onFailure(Throwable t) {
            digestObserver.onError(t);
          }
        },
        directExecutor());
  }
}
