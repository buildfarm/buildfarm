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

import static build.buildfarm.common.Errors.MISSING_INPUT;
import static build.buildfarm.common.Errors.VIOLATION_TYPE_INVALID;
import static build.buildfarm.common.Errors.VIOLATION_TYPE_MISSING;
import static com.google.common.truth.Truth.assertThat;
import static com.google.protobuf.ByteString.EMPTY;

import build.bazel.remote.execution.v2.DigestFunction;
import build.buildfarm.cas.cfc.PutDirectoryException;
import build.buildfarm.common.BlobNotFoundException;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.v1test.Digest;
import build.buildfarm.worker.ExecDirException.ViolationException;
import com.google.rpc.Code;
import com.google.rpc.PreconditionFailure;
import com.google.rpc.PreconditionFailure.Violation;
import com.google.rpc.Status;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ExecDirExceptionTest {
  private static final Digest DIGEST = Digest.newBuilder().setHash("hash").setSize(1).build();
  private static final Digest MISSING_DIGEST =
      Digest.newBuilder()
          .setHash("f586cfe510874cc75303ae9ac16438a218ce7fbea94075c305d6fbf539245cf4")
          .setSize(239289056)
          .setDigestFunction(DigestFunction.Value.SHA256)
          .build();

  @Test
  public void directBlobNotFoundIsMissing() {
    ViolationException e =
        new ViolationException(
            DIGEST,
            Path.of("file"),
            /* isExecutable= */ false,
            new BlobNotFoundException("file", new IOException("not found")));
    assertThat(e.getViolation().getType()).isEqualTo(VIOLATION_TYPE_MISSING);
  }

  @Test
  public void noSuchFileIsMissing() {
    ViolationException e =
        new ViolationException(
            DIGEST, Path.of("file"), /* isExecutable= */ false, new NoSuchFileException("file"));
    assertThat(e.getViolation().getType()).isEqualTo(VIOLATION_TYPE_MISSING);
  }

  @Test
  public void wrappedBlobNotFoundIsMissing() {
    // Issue #1964: a BlobNotFoundException, wrapped (possibly at multiple layers) by the stream
    // class reporting exceptions, must still be classified as a MISSING violation rather than an
    // INVALID precondition failure.
    Throwable wrapped =
        new IOException(
            "outer",
            new IOException(
                "inner",
                new BlobNotFoundException(
                    "file", new RejectedExecutionException("could not retry read"))));
    ViolationException e =
        new ViolationException(DIGEST, Path.of("file"), /* isExecutable= */ false, wrapped);
    Violation violation = e.getViolation();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getDescription()).contains("was not found in the CAS");
  }

  @Test
  public void unrelatedCauseIsInvalid() {
    ViolationException e =
        new ViolationException(
            DIGEST,
            Path.of("file"),
            /* isExecutable= */ false,
            new IOException("some other failure"));
    Violation violation = e.getViolation();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getDescription()).isEqualTo("some other failure");
  }

  @Test
  public void missingDirectoryInputWithInstanceHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException("shard/blobs/" + DigestUtil.toString(MISSING_DIGEST)),
        MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithoutInstanceHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException("blobs/" + DigestUtil.toString(MISSING_DIGEST)), MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithMultiSegmentInstanceHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException(
            "projects/test/instances/default/blobs/" + MISSING_DIGEST.getHash() + "/239289056"),
        MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithExplicitDigestFunctionHasCanonicalSubject()
      throws Exception {
    Digest missing =
        MISSING_DIGEST.toBuilder().setDigestFunction(DigestFunction.Value.BLAKE3).build();
    assertMissingDirectoryInputSubject(
        new NoSuchFileException("shard/blobs/" + DigestUtil.toString(missing)), missing);
  }

  @Test
  public void missingDirectoryInputWithExplicitSha256OmitsDigestFunction() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException("shard/blobs/sha256/" + MISSING_DIGEST.getHash() + "/239289056"),
        MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithCompressedResourceHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException(
            "shard/compressed-blobs/zstd/" + DigestUtil.toString(MISSING_DIGEST)),
        MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithEmptyBlobHasCanonicalSubject() throws Exception {
    Digest missing = DigestUtil.forHash("SHA256").compute(EMPTY);
    assertMissingDirectoryInputSubject(
        new NoSuchFileException("shard/blobs/" + DigestUtil.toString(missing)), missing);
  }

  @Test
  public void missingDirectoryInputWithBareDigestHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException(DigestUtil.toString(MISSING_DIGEST)), MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithBareExplicitDigestHasCanonicalSubject() throws Exception {
    Digest missing =
        MISSING_DIGEST.toBuilder().setDigestFunction(DigestFunction.Value.BLAKE3).build();
    assertMissingDirectoryInputSubject(
        new NoSuchFileException(DigestUtil.toString(missing)), missing);
  }

  @Test
  public void missingDirectoryInputWithReasonHasCanonicalSubject() throws Exception {
    assertMissingDirectoryInputSubject(
        new NoSuchFileException(
            "shard/blobs/" + DigestUtil.toString(MISSING_DIGEST), null, "not found"),
        MISSING_DIGEST);
  }

  @Test
  public void missingDirectoryInputWithInvalidResourceFallsBackToDirectoryDigest()
      throws Exception {
    assertMissingDirectoryInputSubject(new NoSuchFileException("shard/blobs/not-a-digest"), DIGEST);
  }

  private static void assertMissingDirectoryInputSubject(
      NoSuchFileException cause, Digest expectedDigest) throws Exception {
    Path directory = Path.of("exec");
    PutDirectoryException putDirectoryException =
        new PutDirectoryException(directory, DIGEST, List.of(cause));
    ExecDirException exception = new ExecDirException(directory, List.of(putDirectoryException));
    Status status = exception.toStatus(Status.newBuilder()).build();

    assertThat(status.getCode()).isEqualTo(Code.FAILED_PRECONDITION.getNumber());
    assertThat(status.getDetailsCount()).isEqualTo(1);
    PreconditionFailure failure = status.getDetails(0).unpack(PreconditionFailure.class);
    assertThat(failure.getViolationsCount()).isEqualTo(1);
    Violation violation = failure.getViolations(0);
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getSubject()).isEqualTo("blobs/" + DigestUtil.toString(expectedDigest));
    assertThat(violation.getDescription()).isEqualTo(MISSING_INPUT);
  }
}
