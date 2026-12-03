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

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;

/** Creates stage spans with an explicitly propagated parent across worker executor threads. */
final class PipelineSpan {
  private static final String INSTRUMENTATION_SCOPE = "build.buildfarm.worker";

  private PipelineSpan() {}

  static Span start(String name, ExecutionContext executionContext) {
    Context parent = Context.root().with(Span.wrap(executionContext.pipelineSpanContext));
    String operationName =
        executionContext.operation != null
            ? executionContext.operation.getName()
            : executionContext.queueEntry.getExecuteEntry().getOperationName();
    return GlobalOpenTelemetry.getTracer(INSTRUMENTATION_SCOPE)
        .spanBuilder(name)
        .setParent(parent)
        .setAttribute("buildfarm.operation.name", operationName)
        .setAttribute(
            "buildfarm.operation.requeue_attempts",
            (long) executionContext.queueEntry.getRequeueAttempts())
        .startSpan();
  }
}
