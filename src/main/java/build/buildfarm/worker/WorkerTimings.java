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

import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;

import build.buildfarm.v1test.WorkerExecutedMetadata;
import build.buildfarm.v1test.WorkerExecutedMetadata.Timing;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import java.util.function.Supplier;

/** Records input-fetch timing on the metadata shared by the fetch and execution stages. */
public final class WorkerTimings {
  private WorkerTimings() {}

  static <T> ListenableFuture<T> timeCasRead(
      WorkerExecutedMetadata.Builder metadata, Supplier<ListenableFuture<T>> read) {
    Timestamp start = Timestamps.now();
    return transform(
        read.get(),
        value -> {
          synchronized (metadata) {
            recordInterval(metadata.getInputCasReadsBuilder(), start);
          }
          return value;
        },
        directExecutor());
  }

  public static void recordFilesystemSetup(
      WorkerExecutedMetadata.Builder metadata, Timestamp start) {
    synchronized (metadata) {
      recordInterval(metadata.getInputFilesystemSetupBuilder(), start);
    }
  }

  private static void recordInterval(Timing.Builder timing, Timestamp start) {
    Timestamp end = Timestamps.now();
    if (!timing.hasStart() || Timestamps.compare(start, timing.getStart()) < 0) {
      timing.setStart(start);
    }
    if (!timing.hasEnd() || Timestamps.compare(end, timing.getEnd()) > 0) {
      timing.setEnd(end);
    }
  }
}
