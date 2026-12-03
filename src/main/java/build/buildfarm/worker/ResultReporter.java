// Copyright 2024-2026 The Buildfarm Authors. All rights reserved.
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

import static build.bazel.remote.execution.v2.ExecutionStage.Value.COMPLETED;
import static build.bazel.remote.execution.v2.ExecutionStage.Value.EXECUTING;
import static build.buildfarm.common.Actions.asExecutionStatus;
import static build.buildfarm.common.Actions.isRetriable;
import static build.buildfarm.common.Claim.Stage.REPORT_RESULT_STAGE;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.SECONDS;

import build.bazel.remote.execution.v2.ExecuteResponse;
import build.bazel.remote.execution.v2.ExecutedActionMetadata;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.ActionKey;
import build.buildfarm.v1test.Digest;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import com.google.rpc.Code;
import com.google.rpc.Status;
import io.grpc.Deadline;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.concurrent.Executor;
import java.util.logging.Level;
import lombok.extern.java.Log;

@Log
class ResultReporter implements Runnable {
  private final WorkerContext workerContext;
  private final ExecutionContext executionContext;
  private final ReportResultStage owner;
  private final Executor pollerExecutor;
  private boolean success = false;

  ResultReporter(
      WorkerContext workerContext,
      ExecutionContext executionContext,
      ReportResultStage owner,
      Executor pollerExecutor) {
    this.workerContext = workerContext;
    this.executionContext = executionContext;
    this.owner = owner;
    this.pollerExecutor = pollerExecutor;
  }

  @Override
  public void run() {
    long stallUSecs = 0;
    String executionName = executionContext.queueEntry.getExecuteEntry().getOperationName();
    long startedAtNanos = System.nanoTime();
    Span span =
        PipelineSpan.start("buildfarm.pipeline.report_results", executionContext)
            .setAttribute(
                "buildfarm.report_result.deadline.seconds",
                workerContext.getReportResultDeadline());
    try (Scope ignored = span.makeCurrent()) {
      try {
        stallUSecs = runInterruptibly(startedAtNanos);
      } catch (InterruptedException e) {
        /* we can be interrupted when the poller fails */
        try {
          owner.error().put(executionContext);
        } catch (InterruptedException errorEx) {
          log.log(Level.SEVERE, format("interrupted while erroring %s", executionName), errorEx);
        } finally {
          Thread.currentThread().interrupt();
        }
      } catch (Exception e) {
        span.setStatus(StatusCode.ERROR, e.getClass().getSimpleName());
        span.recordException(e);
        log.log(Level.WARNING, format("error while reporting results: %s", executionName), e);
        try {
          owner.error().put(executionContext);
        } catch (InterruptedException errorEx) {
          log.log(Level.SEVERE, format("interrupted while erroring %s", executionName), errorEx);
        }
        throw new RuntimeException(e);
      } finally {
        boolean wasInterrupted = Thread.interrupted();
        // allow release to occur without interrupted state
        try {
          after(executionContext);
        } finally {
          executionContext.claim.release(REPORT_RESULT_STAGE);
          owner.releaseResultReporter(
              executionName, elapsedMicros(startedAtNanos), stallUSecs, success);
          span.setAttribute("buildfarm.report_result.success", success);
          span.setAttribute("buildfarm.report_result.duration.us", elapsedMicros(startedAtNanos));
          span.setAttribute("buildfarm.report_result.stall.us", stallUSecs);
          if (wasInterrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }
    } finally {
      span.end();
    }
  }

  private long runInterruptibly(long startedAtNanos) throws Exception {
    inSpan(
        "buildfarm.report_result.resume_poller",
        () ->
            workerContext.resumePoller(
                executionContext.poller,
                "ReportResultStage",
                executionContext.queueEntry,
                EXECUTING,
                Thread.currentThread()::interrupt,
                Deadline.after(workerContext.getReportResultDeadline(), SECONDS),
                pollerExecutor));
    try {
      return reportPolled(startedAtNanos);
    } finally {
      executionContext.poller.pause();
    }
  }

  private void putOperation(ExecutionContext executionContext) throws Exception {
    Operation operation =
        executionContext.operation.toBuilder()
            .setMetadata(Any.pack(executionContext.metadata.build()))
            .build();

    boolean operationUpdateSuccess = false;
    try {
      operationUpdateSuccess =
          inSpan(
              "buildfarm.report_result.put_executing_operation",
              () -> workerContext.putOperation(operation));
    } catch (IOException e) {
      log.log(Level.SEVERE, format("error putting operation %s", operation.getName()), e);
    }

    if (!operationUpdateSuccess) {
      log.log(
          Level.WARNING,
          String.format(
              "ReportResultStage::run(%s): could not record update", operation.getName()));
    }
  }

  private long reportPolled(long startedAtNanos) throws Exception {
    String operationName = executionContext.operation.getName();

    ExecutedActionMetadata.Builder executedAction =
        executionContext
            .metadata
            .getExecuteOperationMetadataBuilder()
            .getPartialExecutionMetadataBuilder()
            .setOutputUploadStartTimestamp(Timestamps.now())
            .addAuxiliaryMetadata(Any.pack(executionContext.workerExecutedMetadata.build()));
    putOperation(executionContext);

    boolean blocklist = false;
    Digest actionDigest = executionContext.queueEntry.getExecuteEntry().getActionDigest();
    try {
      inSpan(
          "buildfarm.report_result.upload_outputs",
          () ->
              workerContext.uploadOutputs(
                  actionDigest,
                  executionContext.executeResponse.getResultBuilder(),
                  executionContext.execDir,
                  executionContext.command));
    } catch (StatusException | StatusRuntimeException e) {
      ExecuteResponse.Builder executeResponse = executionContext.executeResponse;
      if (executeResponse.getStatus().getCode() == Code.OK.getNumber()
          && executeResponse.getResult().getExitCode() == 0) {
        // something about the outputs was malformed - fail the operation with this status if not
        // already failing
        Status status = StatusProto.fromThrowable(e);
        if (status == null) {
          log.log(
              Level.SEVERE, String.format("no rpc status from exception for %s", operationName), e);
          status = asExecutionStatus(e);
        }
        executeResponse.setStatus(status);
        if (isRetriable(status)) {
          blocklist = true;
        }
      }
    } catch (InterruptedException | ClosedByInterruptException e) {
      // cancellation here should not be logged
      return 0;
    } catch (IOException e) {
      log.log(Level.SEVERE, String.format("error uploading outputs for %s", operationName), e);
      owner.error().put(executionContext);
      return 0;
    }

    Timestamp completed = Timestamps.now();
    executedAction
        .setWorkerCompletedTimestamp(completed)
        .setOutputUploadCompletedTimestamp(completed);

    executionContext.executeResponse.getResultBuilder().setExecutionMetadata(executedAction);
    // remove partial metadata in favor of result
    executionContext.metadata.getExecuteOperationMetadataBuilder().clearPartialExecutionMetadata();
    ExecuteResponse executeResponse = executionContext.executeResponse.build();

    ActionKey actionKey = DigestUtil.asActionKey(actionDigest);
    if (blocklist
        || (!executionContext.action.getDoNotCache()
            && executeResponse.getStatus().getCode() == Code.OK.getNumber()
            && executeResponse.getResult().getExitCode() == 0)) {
      try {
        if (blocklist) {
          inSpan(
              "buildfarm.report_result.blocklist_action",
              () -> workerContext.blocklistAction(actionDigest.getHash()));
        } else {
          inSpan(
              "buildfarm.report_result.put_action_result",
              () -> workerContext.putActionResult(actionKey, executeResponse.getResult()));
        }
      } catch (IOException | StatusException e) {
        log.log(
            Level.SEVERE, String.format("error reporting action result for %s", operationName), e);
        return 0;
      }
    }

    executionContext.metadata.getExecuteOperationMetadataBuilder().setStage(COMPLETED);

    Operation completedOperation =
        executionContext.operation.toBuilder()
            .setDone(true)
            .setMetadata(Any.pack(executionContext.metadata.build()))
            .setResponse(Any.pack(executeResponse))
            .build();

    executionContext.poller.pause();

    try {
      inSpan(
          "buildfarm.report_result.unmerge_execution",
          () -> workerContext.unmergeExecution(actionKey));
      if (!inSpan(
          "buildfarm.report_result.put_completed_operation",
          () -> workerContext.putOperation(completedOperation))) {
        return 0;
      }
    } catch (IOException | StatusException e) {
      log.log(
          Level.SEVERE,
          String.format("error reporting operation complete for %s", operationName),
          e);
      return 0;
    }
    success = true;

    long reportUSecs = elapsedMicros(startedAtNanos);
    proceedToOutput(completedOperation);
    return elapsedMicros(startedAtNanos) - reportUSecs;
  }

  private void proceedToOutput(Operation completedExecution) throws Exception {
    ExecutionContext completedExecutionContext =
        executionContext.toBuilder().setOperation(completedExecution).build();
    boolean claimed =
        inSpan(
            "buildfarm.report_result.claim_output",
            () -> owner.output().claim(completedExecutionContext));
    if (claimed) {
      try {
        inSpan(
            "buildfarm.report_result.put_output",
            () -> owner.output().put(completedExecutionContext));
      } catch (InterruptedException e) {
        owner.output().release();
        throw e;
      }
    } else {
      String executionName = executionContext.queueEntry.getExecuteEntry().getOperationName();
      log.log(
          Level.FINER, "ResultReporter: Execution " + executionName + " Failed to claim output");

      owner.error().put(executionContext);
    }
  }

  protected void after(ExecutionContext executionContext) {
    try {
      inSpan(
          "buildfarm.report_result.destroy_exec_dir",
          () -> workerContext.destroyExecDir(executionContext.execDir));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (IOException | StatusException e) {
      log.log(
          Level.SEVERE,
          String.format("error destroying exec dir %s", executionContext.execDir.toString()),
          e);
    }
  }

  @FunctionalInterface
  private interface InterruptibleSupplier<T> {
    T get() throws IOException, InterruptedException, StatusException;
  }

  private static <T> T inSpan(String name, InterruptibleSupplier<T> supplier)
      throws IOException, InterruptedException, StatusException {
    Span child =
        io.opentelemetry.api.GlobalOpenTelemetry.getTracer("build.buildfarm.worker")
            .spanBuilder(name)
            .startSpan();
    try (Scope ignored = child.makeCurrent()) {
      return supplier.get();
    } catch (IOException | InterruptedException | StatusException e) {
      child.setStatus(StatusCode.ERROR, e.getClass().getSimpleName());
      child.recordException(e);
      throw e;
    } catch (RuntimeException e) {
      child.setStatus(StatusCode.ERROR, e.getClass().getSimpleName());
      child.recordException(e);
      throw e;
    } finally {
      child.end();
    }
  }

  @FunctionalInterface
  private interface InterruptibleRunnable {
    void run() throws IOException, InterruptedException, StatusException;
  }

  private static void inSpan(String name, InterruptibleRunnable runnable)
      throws IOException, InterruptedException, StatusException {
    inSpan(
        name,
        () -> {
          runnable.run();
          return null;
        });
  }

  private static long elapsedMicros(long startedAtNanos) {
    return (System.nanoTime() - startedAtNanos) / 1_000;
  }
}
