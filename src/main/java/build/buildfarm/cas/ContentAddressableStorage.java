// Copyright 2017-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.cas;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;

import build.bazel.remote.execution.v2.BatchReadBlobsResponse.Response;
import build.bazel.remote.execution.v2.ChunkingFunction;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.EntryLimitException;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.Write;
import build.buildfarm.v1test.Digest;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.io.ByteStreams;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import com.google.rpc.Code;
import com.google.rpc.Status;
import io.grpc.Context;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import lombok.Getter;
import net.jcip.annotations.ThreadSafe;
import org.jspecify.annotations.Nullable;

@ThreadSafe
public interface ContentAddressableStorage extends InputStreamFactory {
  long UNLIMITED_ENTRY_SIZE_MAX = -1;
  long POPULATE_SIZE_FOR_HASH = -1;

  Status OK = Status.newBuilder().setCode(Code.OK.getNumber()).build();

  Status NOT_FOUND = Status.newBuilder().setCode(Code.NOT_FOUND.getNumber()).build();

  /**
   * Blob storage for the CAS. This class should be used at all times when interacting with complete
   * blobs in order to cut down on independent digest computation.
   */
  @Getter
  final class Blob {
    private final Digest digest;
    private final ByteString data;

    public Blob(ByteString data, DigestUtil digestUtil) {
      this.data = data;
      digest = digestUtil.compute(data);
    }

    public Blob(ByteString data, Digest digest) {
      this.data = data;
      this.digest = digest;
    }

    public long size() {
      return digest.getSize();
    }

    public boolean isEmpty() {
      return size() == 0;
    }
  }

  /**
   * Indicates presence in the CAS for a single digest.
   *
   * <p>If supported, a size_bytes of -1 may be used to look up the size of a digest A size
   * mismatch, if partial key selection is supported, may result in correction
   */
  boolean contains(Digest digest, build.bazel.remote.execution.v2.Digest.Builder result);

  default boolean contains(
      Digest digest,
      build.bazel.remote.execution.v2.Digest.Builder result,
      RequestMetadata requestMetadata)
      throws InterruptedException {
    return contains(digest, result);
  }

  /** Indicates presence in the CAS for a sequence of digests. */
  Iterable<build.bazel.remote.execution.v2.Digest> findMissingBlobs(
      Iterable<build.bazel.remote.execution.v2.Digest> digests, DigestFunction.Value digestFunction)
      throws InterruptedException;

  default ListenableFuture<Iterable<build.bazel.remote.execution.v2.Digest>> findMissingBlobs(
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestFunction.Value digestFunction,
      RequestMetadata requestMetadata) {
    Thread lookup = Thread.currentThread();
    Context context = Context.current();
    Context.CancellationListener cancellation = ignored -> lookup.interrupt();
    context.addListener(cancellation, directExecutor());
    try {
      Iterable<build.bazel.remote.execution.v2.Digest> nonEmptyDigests =
          Iterables.filter(digests, digest -> digest.getSizeBytes() != 0);
      return immediateFuture(
          Iterables.isEmpty(nonEmptyDigests)
              ? ImmutableList.of()
              : findMissingBlobs(nonEmptyDigests, digestFunction));
    } catch (InterruptedException e) {
      return immediateFailedFuture(e);
    } finally {
      context.removeListener(cancellation);
    }
  }

  default InputStream newInput(
      Compressor.Value compressor,
      Digest digest,
      long offset,
      long deadlineAfter,
      TimeUnit deadlineAfterUnits,
      RequestMetadata requestMetadata)
      throws IOException {
    return newInput(compressor, digest, offset);
  }

  /** Read a blob for an in-process consumer without waiting on transport readiness. */
  default ListenableFuture<ByteString> getFuture(
      Compressor.Value compressor, Digest digest, long count, RequestMetadata requestMetadata) {
    if (digest.getSize() == 0) {
      return immediateFuture(ByteString.EMPTY);
    }
    try (InputStream input = newInput(compressor, digest, 0)) {
      return immediateFuture(
          ByteString.readFrom(count > 0 ? ByteStreams.limit(input, count) : input));
    } catch (NoSuchFileException e) {
      return immediateFailedFuture(io.grpc.Status.NOT_FOUND.withCause(e).asException());
    } catch (IOException e) {
      return immediateFailedFuture(e);
    }
  }

  /** Retrieve a value from the CAS. */
  Blob get(Digest digest);

  /** Retrieve a set of blobs from the CAS represented by a future. */
  default ListenableFuture<List<Response>> getAllFuture(
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestFunction.Value digestFunction) {
    return BlobReads.batchRead(this, digests, digestFunction);
  }

  default void splitBlob(
      Digest digest,
      ChunkingFunction.Value chunkingFunction,
      StreamObserver<build.bazel.remote.execution.v2.Digest> observer,
      RequestMetadata requestMetadata) {
    BlobSplitter.split(this, digest, chunkingFunction, observer, requestMetadata);
  }

  /** Retrieve a value from the CAS by streaming content when ready */
  void get(
      Compressor.Value compression,
      Digest digest,
      long offset,
      long count,
      ServerCallStreamObserver<ByteString> blobObserver,
      RequestMetadata requestMetadata);

  /** Whether attempts to write will fail */
  boolean isReadOnly();

  void waitForWritable(Duration timeout) throws InterruptedException;

  /** Acquire a write associated with the blob, may return null if readonly */
  @Nullable Write getWrite(
      Compressor.Value compression, Digest digest, UUID uuid, RequestMetadata requestMetadata)
      throws EntryLimitException;

  /** Insert a blob into the CAS. */
  void put(Blob blob) throws InterruptedException;

  /**
   * Insert a value into the CAS with expiration callback.
   *
   * <p>The callback provided will be run after the value is expired and removed from the storage.
   * Successive calls to this method for a unique blob digest will register additional callbacks,
   * does not deduplicate by callback, and the order of which is not guaranteed for invocation.
   */
  void put(Blob blob, Runnable onExpiration) throws InterruptedException;

  long maxEntrySize();

  /** Clear the members of completeHashes from missingDigests and call onPopulated for each match */
  static Iterable<build.bazel.remote.execution.v2.Digest> filterMissingDigests(
      Iterable<build.bazel.remote.execution.v2.Digest> missingDigests,
      Set<String> completeHashes,
      Consumer<build.bazel.remote.execution.v2.Digest> onPopulated) {
    // happy path, most likely
    if (completeHashes.isEmpty()) {
      return missingDigests;
    }

    ImmutableList.Builder<build.bazel.remote.execution.v2.Digest> filteredDigests =
        ImmutableList.builder();
    // successive short circuit might be able to avoid some paths through here, but not that
    // exciting
    for (build.bazel.remote.execution.v2.Digest digest : missingDigests) {
      if (digest.getSizeBytes() != POPULATE_SIZE_FOR_HASH
          && completeHashes.contains(digest.getHash())) {
        onPopulated.accept(digest);
      } else {
        filteredDigests.add(digest);
      }
    }
    return filteredDigests.build();
  }
}
