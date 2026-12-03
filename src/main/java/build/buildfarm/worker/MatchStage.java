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

package build.buildfarm.worker;

import static build.bazel.remote.execution.v2.ExecutionStage.Value.QUEUED;
import static java.lang.String.format;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.MINUTES;

import build.bazel.remote.execution.v2.ExecuteOperationMetadata;
import build.bazel.remote.execution.v2.ExecuteResponse;
import build.bazel.remote.execution.v2.ExecutedActionMetadata;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.Claim;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.Poller;
import build.buildfarm.v1test.ExecuteEntry;
import build.buildfarm.v1test.QueueEntry;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.logging.Level;
import java.util.logging.Logger;
import lombok.extern.java.Log;
import org.jspecify.annotations.Nullable;

@Log
public class MatchStage extends PipelineStage {
  private ExecutorService pollerExecutor = newSingleThreadExecutor();

  public MatchStage(WorkerContext workerContext, PipelineStage output, PipelineStage error) {
    super("MatchStage", workerContext, output, error);
  }

  class MatchOperationListener implements MatchListener {
    private ExecutionContext executionContext;
    private final long startedAtNanos;
    private long waitStart;
    private long waitDuration;
    private Poller poller = null;
    private boolean matched = false;

    public MatchOperationListener(ExecutionContext executionContext, long startedAtNanos) {
      this.executionContext = executionContext;
      this.startedAtNanos = startedAtNanos;
      waitDuration = elapsedMicros();
    }

    boolean wasMatched() {
      return matched;
    }

    @Override
    public boolean onWaitStart() {
      waitStart = elapsedMicros();
      return !workerContext.inGracefulShutdown();
    }

    @Override
    public void onWaitEnd() {
      long elapsedUSecs = elapsedMicros();
      waitDuration += elapsedUSecs - waitStart;
      waitStart = elapsedUSecs;
    }

    @SuppressWarnings("ConstantConditions")
    @Override
    public boolean onEntry(@Nullable QueueEntry queueEntry, Claim claim)
        throws InterruptedException {
      if (workerContext.inGracefulShutdown()) {
        throw new InterruptedException();
      }

      if (queueEntry == null) {
        return false;
      }

      ExecuteEntry executeEntry = queueEntry.getExecuteEntry();
      RequestMetadata requestMetadata = executeEntry.getRequestMetadata();
      if (requestMetadata.getActionMnemonic().equals("buildfarm:halt-on-dequeue")) {
        putOperation(
            Operation.newBuilder()
                .setName(executeEntry.getOperationName())
                .setDone(true)
                .setMetadata(Any.pack(ExecuteOperationMetadata.getDefaultInstance()))
                .setResponse(Any.pack(ExecuteResponse.getDefaultInstance()))
                .build());
        return false;
      }

      executionContext
          .metadata
          .setQueuedOperationDigest(queueEntry.getQueuedOperationDigest())
          .setRequestMetadata(requestMetadata)
          .getExecuteOperationMetadataBuilder()
          .setDigestFunction(queueEntry.getExecuteEntry().getActionDigest().getDigestFunction());

      Preconditions.checkState(poller == null);
      executionContext =
          executionContext.toBuilder()
              .setQueueEntry(queueEntry)
              .setClaim(claim)
              .setExecutionPolicyInterpolations(
                  workerContext.getExecutionPolicyInterpolations(
                      queueEntry.getExecuteEntry().getOperationName()))
              .setPoller(
                  workerContext.createPoller("MatchStage", queueEntry, QUEUED, pollerExecutor))
              .build();
      return onOperationPolled();
    }

    @Override
    public void onError(Throwable t) {
      Throwables.throwIfUnchecked(t);
      throw new RuntimeException(t);
    }

    @SuppressWarnings("SameReturnValue")
    private boolean onOperationPolled() throws InterruptedException {
      String operationName = executionContext.queueEntry.getExecuteEntry().getOperationName();
      start(operationName);

      Span span = PipelineSpan.start("buildfarm.pipeline.match", executionContext);
      try (Scope ignored = span.makeCurrent()) {
        long matchingAtUSecs = elapsedMicros();
        ExecutionContext matchedExecutionContext =
            match(executionContext).toBuilder()
                .setPipelineSpanContext(span.getSpanContext())
                .build();
        long matchedInUSecs = elapsedMicros() - matchingAtUSecs;
        complete(operationName, matchedInUSecs, waitDuration, true);
        matchedExecutionContext.poller.pause();
        try {
          output.put(matchedExecutionContext);
        } catch (InterruptedException e) {
          error.put(matchedExecutionContext);
          throw e;
        }
        matched = true;
        return true;
      } finally {
        span.end();
      }
    }

    private long elapsedMicros() {
      return (System.nanoTime() - startedAtNanos) / 1_000;
    }
  }

  @Override
  protected Logger getLogger() {
    return log;
  }

  @Override
  protected void iterate() throws InterruptedException {
    start(); // clear any previous operation
    // stop matching and picking up any works if the worker is in graceful shutdown.
    if (workerContext.inGracefulShutdown() || isPaused() || output.isStalled()) {
      return;
    }
    long startedAtNanos = System.nanoTime();
    ExecutionContext executionContext = ExecutionContext.newBuilder().build();
    if (!output.claim(executionContext)) {
      return;
    }
    MatchOperationListener listener = new MatchOperationListener(executionContext, startedAtNanos);
    try {
      workerContext.match(listener);
    } finally {
      if (!listener.wasMatched()) {
        output.release();
      }
    }
  }

  private void putOperation(Operation operation) throws InterruptedException {
    boolean operationUpdateSuccess = false;
    try {
      operationUpdateSuccess = workerContext.putOperation(operation);
    } catch (IOException e) {
      log.log(Level.SEVERE, format("error putting operation %s", operation.getName()), e);
    }

    if (!operationUpdateSuccess) {
      log.log(
          Level.WARNING,
          String.format("MatchStage::run(%s): could not record update", operation.getName()));
    }
  }

  private ExecutionContext match(ExecutionContext executionContext) throws InterruptedException {
    Timestamp workerStartTimestamp = Timestamps.now();

    ExecuteEntry executeEntry = executionContext.queueEntry.getExecuteEntry();
    executionContext
        .metadata
        .getExecuteOperationMetadataBuilder()
        .setActionDigest(DigestUtil.toDigest(executeEntry.getActionDigest()))
        .setStage(QUEUED)
        .setStdoutStreamName(executeEntry.getStdoutStreamName())
        .setStderrStreamName(executeEntry.getStderrStreamName())
        .setPartialExecutionMetadata(
            ExecutedActionMetadata.newBuilder()
                .setWorker(workerContext.getName())
                .setQueuedTimestamp(executeEntry.getQueuedTimestamp())
                .setWorkerStartTimestamp(workerStartTimestamp));

    Operation operation =
        Operation.newBuilder()
            .setName(executeEntry.getOperationName())
            .setMetadata(Any.pack(executionContext.metadata.build()))
            .build();

    putOperation(operation);

    return executionContext.toBuilder().setOperation(operation).build();
  }

  @Override
  public ExecutionContext take() {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean claim(ExecutionContext executionContext) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void release() {
    throw new UnsupportedOperationException();
  }

  @Override
  public void put(ExecutionContext operation) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void close() {
    super.close();
    pollerExecutor.shutdownNow();
    try {
      if (!pollerExecutor.awaitTermination(1, MINUTES)) {
        log.severe("pollerExecutor did not terminate");
      }
    } catch (InterruptedException e) {
      log.severe("pollerExecutor await shutdown interrupted");
      Thread.currentThread().interrupt();
    }
  }
}
