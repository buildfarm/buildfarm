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

package build.buildfarm.tools;

import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;

import build.bazel.remote.execution.v2.ExecuteOperationMetadata;
import build.bazel.remote.execution.v2.ExecutedActionMetadata;
import build.bazel.remote.execution.v2.ExecutionStage;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import com.google.rpc.Status;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import org.junit.Test;

public class CatTest {
  private static final String NAME = "shard/executions/test";

  private static String render(Operation operation) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    Cat.printOperation(operation, new Cat.IndentStream(0, new PrintStream(bytes, false, UTF_8)));
    return bytes.toString(UTF_8);
  }

  @Test
  public void printsNameOnlyUpdatesAsKeepalives() {
    Operation.Builder update = Operation.newBuilder().setName(NAME);
    assertThat(render(update.build())).contains("Keepalive");
    assertThat(render(update.build())).doesNotContain("UNKNOWN");
    assertThat(
            render(
                update
                    .setMetadata(
                        Any.pack(
                            ExecuteOperationMetadata.newBuilder()
                                .setStage(ExecutionStage.Value.EXECUTING)
                                .build()))
                    .build()))
        .contains("Stage: EXECUTING");
  }

  @Test
  public void printsTerminalErrorWithoutMetadata() {
    String output =
        render(
            Operation.newBuilder()
                .setName(NAME)
                .setDone(true)
                .setError(Status.newBuilder().setCode(1))
                .build());
    assertThat(output).contains("Error: CANCELLED");
    assertThat(output).doesNotContain("Keepalive");
    assertThat(output).doesNotContain("UNKNOWN");
  }

  @Test
  public void printsTypeUrlForUnknownMetadata() {
    String typeUrl = "type.googleapis.com/example.OtherMetadata";
    assertThat(
            render(
                Operation.newBuilder()
                    .setName(NAME)
                    .setMetadata(Any.newBuilder().setTypeUrl(typeUrl))
                    .build()))
        .contains("UNKNOWN METADATA TYPE: " + typeUrl);
  }

  @Test
  public void printsStageDurationsAndTotalAlongsideTimestamps() {
    String output =
        renderTimes(
            ExecutedActionMetadata.newBuilder()
                .setQueuedTimestamp(timestamp(0, 0))
                .setWorkerStartTimestamp(timestamp(1, 0))
                .setInputFetchStartTimestamp(timestamp(2, 0))
                .setInputFetchCompletedTimestamp(timestamp(2, 250_000_000))
                .setExecutionStartTimestamp(timestamp(3, 0))
                .setExecutionCompletedTimestamp(timestamp(65, 0))
                .setOutputUploadStartTimestamp(timestamp(66, 0))
                .setOutputUploadCompletedTimestamp(timestamp(66, 500_000_000))
                .build());
    assertThat(output).contains("Input Fetch Start: 1970-01-01T00:00:02Z | total: 2s");
    assertThat(output)
        .contains("Input Fetch Completed: 1970-01-01T00:00:02.250Z | stage: 250ms | total: 2.250s");
    assertThat(output).contains("Execution Start: 1970-01-01T00:00:03Z | total: 3s");
    assertThat(output)
        .contains("Execution Completed: 1970-01-01T00:01:05Z | stage: 1m 2s | total: 1m 5s");
    assertThat(output).contains("Output Upload Start: 1970-01-01T00:01:06Z | total: 1m 6s");
    assertThat(output)
        .contains(
            "Output Upload Completed: 1970-01-01T00:01:06.500Z | stage: 500ms | total: 1m 6.500s");
  }

  @Test
  public void printsPartialTimingsWithoutInventingMissingStarts() {
    String output =
        renderTimes(
            ExecutedActionMetadata.newBuilder()
                .setWorkerStartTimestamp(timestamp(2, 0))
                .setInputFetchCompletedTimestamp(timestamp(2, 500))
                .setOutputUploadStartTimestamp(timestamp(1, 0))
                .build());
    assertThat(output).contains("total since worker start: 500ns");
    assertThat(output).doesNotContain("stage:");
    assertThat(output).doesNotContain("Output Upload Start: 1970-01-01T00:00:01Z |");
  }

  private static Timestamp timestamp(long seconds, int nanos) {
    return Timestamp.newBuilder().setSeconds(seconds).setNanos(nanos).build();
  }

  private static String renderTimes(ExecutedActionMetadata timings) {
    return render(
        Operation.newBuilder()
            .setName(NAME)
            .setMetadata(
                Any.pack(
                    ExecuteOperationMetadata.newBuilder()
                        .setPartialExecutionMetadata(timings)
                        .build()))
            .build());
  }
}
