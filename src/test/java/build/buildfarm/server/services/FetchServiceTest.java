// Copyright 2023-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.server.services;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import build.bazel.remote.asset.v1.FetchBlobRequest;
import build.bazel.remote.asset.v1.FetchBlobResponse;
import build.bazel.remote.asset.v1.Qualifier;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.instance.Instance;
import build.buildfarm.v1test.Digest;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.BaseEncoding;
import com.google.common.util.concurrent.Futures;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.stubbing.Answer;

@RunWith(JUnit4.class)
public class FetchServiceTest {
  private static final DigestUtil DIGEST_UTIL = new DigestUtil(HashFunction.SHA256);

  @Test
  public void existingEntryShouldCompleteWithoutFetch() throws InterruptedException {
    Instance instance = mock(Instance.class);
    FetchService service = new FetchService(instance);

    ByteString content = ByteString.copyFromUtf8("Fetch Blob Content");
    Digest contentDigest = DIGEST_UTIL.compute(content);
    Digest containsDigest = contentDigest.toBuilder().setSize(-1).build();

    Iterable<String> uris =
        ImmutableList.of(
            "http://example.com/a", "http://example.com/b", "file:/not/limited/to/http");
    String authorizationHeader = FetchService.QUALIFIER_HTTP_HEADER_PREFIX + "Authorization";
    String authorization = "Basic Zm9vOmJhcg==";
    String customTokenHeader = FetchService.QUALIFIER_HTTP_HEADER_PREFIX + "X-Custom-Token";
    String customToken = "foo,bar";
    FetchBlobRequest request =
        FetchBlobRequest.newBuilder()
            .addAllUris(uris)
            .addQualifiers(
                Qualifier.newBuilder()
                    .setName(FetchService.QUALIFIER_CHECKSUM_SRI)
                    .setValue(hashChecksumSRI(contentDigest.getHash()))
                    .build())
            .addQualifiers(
                Qualifier.newBuilder()
                    .setName(FetchService.QUALIFIER_CANONICAL_ID)
                    .setValue("Canonical ID")
                    .build())
            .addQualifiers(
                Qualifier.newBuilder().setName(authorizationHeader).setValue(authorization))
            .addQualifiers(Qualifier.newBuilder().setName(customTokenHeader).setValue(customToken))
            .setDigestFunction(DigestFunction.Value.SHA256)
            .build();

    doAnswer(
            (Answer<Boolean>)
                invocation -> {
                  build.bazel.remote.execution.v2.Digest.Builder result =
                      (build.bazel.remote.execution.v2.Digest.Builder) invocation.getArguments()[1];
                  result.mergeFrom(DigestUtil.toDigest(contentDigest));
                  return true;
                })
        .when(instance)
        .containsBlob(
            eq(containsDigest),
            any(build.bazel.remote.execution.v2.Digest.Builder.class),
            any(RequestMetadata.class));
    StreamObserver<FetchBlobResponse> response = mock(StreamObserver.class);
    service.fetchBlob(request, response);
    verify(instance, never())
        .fetchBlob(
            eq(uris),
            eq(ImmutableMap.of(authorizationHeader, authorization, customTokenHeader, customToken)),
            eq(contentDigest),
            eq(Digest.newBuilder().setDigestFunction(DigestFunction.Value.SHA256).build()),
            any(RequestMetadata.class));
    verify(response, times(1)).onCompleted();
    verify(response, times(1))
        .onNext(
            FetchBlobResponse.newBuilder()
                .setBlobDigest(DigestUtil.toDigest(contentDigest))
                .setDigestFunction(DigestFunction.Value.SHA256)
                .build());
  }

  @Test
  public void mixedDigestFunctionPassesOriginIntegrityAndCasDigestSeparately()
      throws InterruptedException {
    Instance instance = mock(Instance.class);
    FetchService service = new FetchService(instance);
    ByteString content = ByteString.copyFromUtf8("Fetch Blob Content");
    Digest originDigest = DIGEST_UTIL.compute(content);
    Digest casDigest = new DigestUtil(HashFunction.BLAKE3).compute(content);
    FetchBlobRequest request =
        FetchBlobRequest.newBuilder()
            .addUris("http://example.com/a")
            .addQualifiers(
                Qualifier.newBuilder()
                    .setName(FetchService.QUALIFIER_CHECKSUM_SRI)
                    .setValue(hashChecksumSRI(originDigest.getHash())))
            .setDigestFunction(DigestFunction.Value.BLAKE3)
            .build();
    Digest parsedOriginDigest = originDigest.toBuilder().setSize(-1).build();
    Digest expectedCasDigest =
        Digest.newBuilder().setDigestFunction(DigestFunction.Value.BLAKE3).build();
    when(instance.fetchBlob(any(), any(), eq(parsedOriginDigest), eq(expectedCasDigest), any()))
        .thenReturn(Futures.immediateFuture(casDigest));
    StreamObserver<FetchBlobResponse> response = mock(StreamObserver.class);

    service.fetchBlob(request, response);

    verify(instance)
        .fetchBlob(
            eq(ImmutableList.of("http://example.com/a")),
            eq(ImmutableMap.of()),
            eq(parsedOriginDigest),
            eq(expectedCasDigest),
            any(RequestMetadata.class));
    verify(response)
        .onNext(
            FetchBlobResponse.newBuilder()
                .setBlobDigest(DigestUtil.toDigest(casDigest))
                .setDigestFunction(DigestFunction.Value.BLAKE3)
                .build());
    verify(response).onCompleted();
  }

  @Test
  public void plainExceptionMessageIsReturnedToCaller() {
    io.grpc.StatusRuntimeException e =
        FetchService.toStatusException(new IOException("Download Failed: Unauthorized"));
    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNKNOWN);
    assertThat(e.getStatus().getDescription())
        .isEqualTo("fetch blob failed: IOException: Download Failed: Unauthorized");
  }

  @Test
  public void messagelessExceptionReportsTypeOnly() {
    io.grpc.StatusRuntimeException e = FetchService.toStatusException(new IOException());
    assertThat(e.getStatus().getDescription()).isEqualTo("fetch blob failed: IOException");
  }

  @Test
  public void existingGrpcStatusIsPreserved() {
    io.grpc.StatusRuntimeException e =
        FetchService.toStatusException(
            Status.NOT_FOUND.withDescription("gone").asRuntimeException());
    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
    assertThat(e.getStatus().getDescription()).isEqualTo("gone");
  }

  private String hashChecksumSRI(String hash) {
    return "sha256-" + BaseEncoding.base64().encode(BaseEncoding.base16().lowerCase().decode(hash));
  }
}
