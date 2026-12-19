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

package build.buildfarm.worker.shard;

import static com.google.common.util.concurrent.Futures.immediateFuture;

import build.bazel.remote.execution.v2.Command;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.Directory;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.WorkerExecutedMetadata;
import build.buildfarm.worker.ExecFileSystem;
import build.buildfarm.worker.FuseCAS;
import build.buildfarm.worker.WorkerTimings;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.attribute.UserPrincipal;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Predicate;

class FuseExecFileSystem implements ExecFileSystem {
  private final Path root;
  private final FuseCAS fuseCAS;
  private final ContentAddressableStorage storage;

  FuseExecFileSystem(Path root, FuseCAS fuseCAS, ContentAddressableStorage storage) {
    this.root = root;
    this.fuseCAS = fuseCAS;
    this.storage = storage;
  }

  @Override
  public UserPrincipal getOwner(String name) {
    return null;
  }

  @Override
  public ListenableFuture<Void> start(
      Consumer<List<Digest>> onDigests,
      Predicate<String> isValidRootEntry,
      boolean skipLoad,
      boolean writable) {
    // onDigests.accept(storage.getAllDigests());
    return immediateFuture(null);
  }

  @Override
  public void stop() {
    fuseCAS.stop();
  }

  @Override
  public Path root() {
    return root;
  }

  @Override
  public ContentAddressableStorage getStorage() {
    return storage;
  }

  @Override
  public InputStream newInput(Compressor.Value compressor, Digest digest, long offset)
      throws IOException {
    return storage.newInput(compressor, digest, offset);
  }

  @Override
  public Path createExecDir(
      String operationName,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      Digest inputRootDigest,
      Command command,
      UserPrincipal owner,
      WorkerExecutedMetadata.Builder workerExecutedMetadata)
      throws IOException, InterruptedException {
    // FIXME insist that the FUSE perform permission checks against the owner
    Timestamp start = Timestamps.now();
    fuseCAS.createInputRoot(operationName, inputRootDigest);
    WorkerTimings.recordFilesystemSetup(workerExecutedMetadata, start);
    return root.resolve(operationName);
  }

  @Override
  public void destroyExecDir(Path actionRoot) throws IOException, InterruptedException {
    String topdir = root.relativize(actionRoot).toString();
    fuseCAS.destroyInputRoot(topdir);
  }
}
