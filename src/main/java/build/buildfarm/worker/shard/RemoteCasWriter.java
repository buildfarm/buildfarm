// Copyright 2022-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.worker.shard;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.DAYS;

import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.common.Size;
import build.buildfarm.common.Write;
import build.buildfarm.common.ZstdCompressingInputStream;
import build.buildfarm.common.grpc.Retrier;
import build.buildfarm.common.grpc.RetryException;
import build.buildfarm.common.io.FeedbackOutputStream;
import build.buildfarm.instance.Instance;
import build.buildfarm.instance.stub.StubInstance;
import build.buildfarm.shard.Shard;
import build.buildfarm.v1test.Digest;
import com.google.common.base.Throwables;
import com.google.common.cache.LoadingCache;
import com.google.common.io.ByteStreams;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.logging.Level;
import lombok.extern.java.Log;

@Log
public class RemoteCasWriter implements CasWriter {
  private final Backplane backplane;
  private final LoadingCache<String, StubInstance> workerStubs;
  private final Retrier retrier;
  private final boolean compressedBlobTransfer;
  private final Random rand = new Random();

  public RemoteCasWriter(
      Backplane backplane,
      LoadingCache<String, StubInstance> workerStubs,
      Retrier retrier,
      boolean compressedBlobTransfer) {
    this.backplane = backplane;
    this.workerStubs = workerStubs;
    this.retrier = retrier;
    this.compressedBlobTransfer = compressedBlobTransfer;
  }

  @Override
  public void write(Digest digest, Path file) throws IOException, InterruptedException {
    if (digest.getSize() > 0) {
      insertFileToCasMember(digest, file);
    }
  }

  private void insertFileToCasMember(Digest digest, Path file)
      throws IOException, InterruptedException {
    try (InputStream in = maybeCompress(Files.newInputStream(file))) {
      retrier.execute(() -> writeToCasMember(digest, in));
    } catch (RetryException e) {
      Throwable cause = e.getCause();
      Throwables.throwIfInstanceOf(cause, IOException.class);
      Throwables.throwIfUnchecked(cause);
      throw new IOException(cause);
    }
  }

  private long writeToCasMember(Digest digest, InputStream in)
      throws IOException, InterruptedException {
    // create a write for inserting into another CAS member.
    String workerName = getRandomWorker();
    Write write = getCasMemberWrite(digest, workerName);

    write.reset();
    try {
      return streamIntoWriteFuture(in, write, digest).get();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      Throwables.throwIfInstanceOf(cause, IOException.class);
      // prevent a discard of this frame
      Status status = Status.fromThrowable(cause);
      throw new IOException(status.asException());
    }
  }

  private Write getCasMemberWrite(Digest digest, String workerName) throws IOException {
    Instance casMember = workerStub(workerName);
    Compressor.Value compressor =
        compressedBlobTransfer ? Compressor.Value.ZSTD : Compressor.Value.IDENTITY;

    return casMember.getBlobWrite(
        compressor, digest, UUID.randomUUID(), RequestMetadata.getDefaultInstance());
  }

  private InputStream maybeCompress(InputStream in) throws IOException {
    if (compressedBlobTransfer) {
      return new ZstdCompressingInputStream(in);
    }
    return in;
  }

  @Override
  public void insertBlob(Digest digest, ByteString content)
      throws IOException, InterruptedException {
    try (InputStream in = maybeCompress(content.newInput())) {
      retrier.execute(() -> writeToCasMember(digest, in));
    } catch (RetryException e) {
      Throwable cause = e.getCause();
      Throwables.throwIfInstanceOf(cause, IOException.class);
      Throwables.throwIfUnchecked(cause);
      throw new IOException(cause);
    }
  }

  private String getRandomWorker() throws IOException {
    return Shard.getRandomWritingWorker(backplane, rand);
  }

  private Instance workerStub(String worker) {
    try {
      StubInstance stubInstance = workerStubs.get(worker);
      stubInstance.setOnStopped(() -> workerStubs.invalidate(worker));
      return stubInstance;
    } catch (ExecutionException e) {
      log.log(Level.SEVERE, "error getting worker stub for " + worker, e.getCause());
      throw new IllegalStateException("stub instance creation must not fail");
    }
  }

  private ListenableFuture<Long> streamIntoWriteFuture(InputStream in, Write write, Digest digest)
      throws IOException {
    SettableFuture<Long> writtenFuture = SettableFuture.create();
    int chunkSizeBytes = (int) Size.kbToBytes(128);

    // The following callback is performed each time the write stream is ready.
    // For each callback we only transfer a small part of the input stream in order to avoid
    // accumulating a large buffer.  When the file is done being transfered,
    // the callback closes the stream and prepares the future.
    FeedbackOutputStream out =
        write.getOutput(
            /* deadlineAfter= */ 1,
            /* deadlineAfterUnits= */ DAYS,
            () -> {
              try {
                FeedbackOutputStream outStream = (FeedbackOutputStream) write;
                while (outStream.isReady()) {
                  if (!copyBytes(in, outStream, chunkSizeBytes)) {
                    // Explicitly close the stream to ensure a finish_write is sent.
                    // This happens automatically when expectedSize bytes are sent,
                    // but expectedSize can't be known ahead of time for compressed streams.
                    outStream.close();
                    return;
                  }
                }

              } catch (IOException e) {
                if (!write.isComplete()) {
                  write.reset();
                  log.log(Level.SEVERE, "unexpected error transferring file for " + digest, e);
                }
              }
            });

    write
        .getFuture()
        .addListener(
            () -> {
              try {
                try {
                  out.close();
                } catch (IOException e) {
                  // ignore
                }
                long committedSize = write.getCommittedSize();
                if (committedSize != digest.getSize()) {
                  log.log(
                      Level.WARNING,
                      format(
                          "committed size %d did not match expectation for digestUtil",
                          committedSize));
                }
                writtenFuture.set(digest.getSize());
              } catch (RuntimeException e) {
                writtenFuture.setException(e);
              }
            },
            directExecutor());

    return writtenFuture;
  }

  /**
   * Copy some limited bytes from <code>in</code> to <code>out</code>.
   *
   * @param in Input source, must not be null
   * @param out Output sink, must be write-able
   * @param bytesAmount Bytes to write, must be non-negative
   * @return <code>true</code> if at least one byte was written.
   * @throws IOException
   */
  private boolean copyBytes(InputStream in, OutputStream out, int bytesAmount) throws IOException {
    return ByteStreams.copy(ByteStreams.limit(in, bytesAmount), out) > 0;
  }
}
