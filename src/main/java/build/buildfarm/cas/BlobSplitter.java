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

package build.buildfarm.cas;

import static build.buildfarm.instance.Utils.putBlob;
import static com.google.common.base.Throwables.propagateIfInstanceOf;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.SECONDS;

import build.bazel.remote.execution.v2.ChunkingFunction;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.cas.ContentAddressableStorage.Blob;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.config.BuildfarmConfigs;
import build.buildfarm.common.config.Server;
import build.buildfarm.v1test.Digest;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class BlobSplitter {
  private static final Logger log = Logger.getLogger(BlobSplitter.class.getName());

  private BlobSplitter() {}

  public static Iterator<Blob> createChunker(
      ChunkingFunction.Value chunkingFunction, DigestUtil digestUtil, InputStream in) {
    Server server = BuildfarmConfigs.getInstance().getServer();
    if (chunkingFunction == ChunkingFunction.Value.FAST_CDC_2020) {
      return new FastCDCChunker(
          digestUtil,
          in,
          server.getFastCdc2020AvgChunkSizeBytes(),
          server.getFastCdc2020Normalization());
    }
    if (chunkingFunction == ChunkingFunction.Value.REP_MAX_CDC) {
      return new RepMaxCDCChunker(digestUtil, in);
    }
    throw new UnsupportedOperationException(
        format("chunking_function '%s' is not supported", chunkingFunction));
  }

  static void split(
      ContentAddressableStorage storage,
      Digest digest,
      ChunkingFunction.Value chunkingFunction,
      StreamObserver<build.bazel.remote.execution.v2.Digest> observer,
      RequestMetadata requestMetadata) {
    DigestUtil digestUtil = new DigestUtil(HashFunction.get(digest.getDigestFunction()));
    try (InputStream input =
        storage.newInput(Compressor.Value.IDENTITY, digest, 0, 10, DAYS, requestMetadata)) {
      Iterator<Blob> chunks = createChunker(chunkingFunction, digestUtil, input);
      Set<Digest> uploaded = new HashSet<>();
      try {
        while (chunks.hasNext()) {
          Blob chunk = chunks.next();
          Digest chunkDigest = chunk.getDigest();
          if (chunkDigest.getSize() == 0) {
            continue;
          }
          observer.onNext(DigestUtil.toDigest(chunkDigest));
          if (uploaded.add(chunkDigest) && !storage.contains(chunkDigest, null, requestMetadata)) {
            putBlob(
                storage::getWrite,
                Compressor.Value.IDENTITY,
                chunkDigest,
                chunk.getData(),
                1,
                SECONDS,
                requestMetadata);
          }
        }
      } catch (RuntimeException e) {
        propagateIfInstanceOf(e.getCause(), IOException.class);
        throw e;
      }
      observer.onCompleted();
    } catch (IOException | InterruptedException | StatusException e) {
      log.log(
          Level.WARNING,
          format("Split %s, %s failed", DigestUtil.toString(digest), chunkingFunction),
          e);
      observer.onError(e);
    }
  }
}
