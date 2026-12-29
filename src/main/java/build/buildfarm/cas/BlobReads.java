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

import static build.buildfarm.cas.ContentAddressableStorage.NOT_FOUND;
import static build.buildfarm.cas.ContentAddressableStorage.OK;
import static com.google.common.util.concurrent.Futures.allAsList;
import static com.google.common.util.concurrent.Futures.catching;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;

import build.bazel.remote.execution.v2.BatchReadBlobsResponse.Response;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.Digest;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.DigestUtil;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

public final class BlobReads {
  private BlobReads() {}

  public static ListenableFuture<ByteString> fromStream(
      Consumer<ServerCallStreamObserver<ByteString>> read) {
    SettableFuture<ByteString> future = SettableFuture.create();
    read.accept(
        new ServerCallStreamObserver<ByteString>() {
          ByteString content = ByteString.EMPTY;

          @Override
          public boolean isCancelled() {
            return false;
          }

          @Override
          public void setCompression(String compression) {}

          @Override
          public void setOnCancelHandler(Runnable onCancelHandler) {}

          @Override
          public void disableAutoInboundFlowControl() {}

          @Override
          public boolean isReady() {
            return true;
          }

          @Override
          public void request(int count) {}

          @Override
          public void setMessageCompression(boolean enable) {}

          @Override
          public void setOnReadyHandler(Runnable onReadyHandler) {
            onReadyHandler.run();
          }

          @Override
          public void onNext(ByteString chunk) {
            content = content.concat(chunk);
          }

          @Override
          public void onCompleted() {
            future.set(content);
          }

          @Override
          public void onError(Throwable t) {
            future.setException(t);
          }
        });
    return future;
  }

  static ListenableFuture<List<Response>> batchRead(
      ContentAddressableStorage storage,
      Iterable<Digest> digests,
      DigestFunction.Value digestFunction) {
    Executor executor = Context.current().fixedContextExecutor(directExecutor());
    return allAsList(
        Iterables.transform(
            digests,
            digest ->
                catching(
                    transform(
                        storage.getFuture(
                            Compressor.Value.IDENTITY,
                            DigestUtil.fromDigest(digest, digestFunction),
                            digest.getSizeBytes(),
                            RequestMetadata.getDefaultInstance()),
                        blob ->
                            blob == null
                                ? Response.newBuilder()
                                    .setDigest(digest)
                                    .setStatus(NOT_FOUND)
                                    .build()
                                : Response.newBuilder()
                                    .setDigest(digest)
                                    .setData(blob)
                                    .setStatus(OK)
                                    .build(),
                        executor),
                    Exception.class,
                    error -> {
                      com.google.rpc.Status status = StatusProto.fromThrowable(error);
                      if (status == null) {
                        status =
                            com.google.rpc.Status.newBuilder()
                                .setCode(Status.fromThrowable(error).getCode().value())
                                .build();
                      }
                      return Response.newBuilder().setDigest(digest).setStatus(status).build();
                    },
                    executor)));
  }
}
