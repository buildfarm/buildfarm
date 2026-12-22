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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Command;
import build.buildfarm.cas.cfc.CASFileCache;
import com.google.common.collect.ImmutableMap;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CFCExecFileSystemTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void startupKeepsCasAndPermittedEntriesAndRemovesStaleExecutionDirectory()
      throws Exception {
    Path root = temp.getRoot().toPath();
    Path cas = Files.createDirectory(root.resolve("cas"));
    Path permitted = Files.createDirectory(root.resolve("action-cache"));
    Path stale = Files.createDirectories(root.resolve("shard/executions"));
    CASFileCache cache = mock(CASFileCache.class);
    when(cache.getRoot()).thenReturn(cas);
    try (ExecutorService service = newDirectExecutorService()) {
      when(cache.start(any(), eq(service), eq(false), eq(true))).thenReturn(immediateVoidFuture());
      ExecFileSystem fileSystem =
          new CFCExecFileSystem(
              root, cache, ImmutableMap.of(), false, service, service, service, null);
      fileSystem.start(ignored -> {}, "action-cache"::equals, false, true).get(5, TimeUnit.SECONDS);

      assertThat(Files.isDirectory(cas)).isTrue();
      assertThat(Files.isDirectory(permitted)).isTrue();
      assertThat(Files.exists(stale.getParent())).isFalse();
    }
  }

  @Test
  public void outputDirectoryWorkingDirectoryRelative() {
    Command command =
        Command.newBuilder()
            .setWorkingDirectory("foo/bar")
            .addOutputFiles("baz/quux")
            .addOutputDirectories("nope")
            .build();

    // verification is actually here with checked contents below
    // throws unless the directory is relative to the WorkingDirectory
    OutputDirectory workingOutputDirectory =
        CFCExecFileSystem.createOutputDirectory(command).getChild("foo").getChild("bar");
    assertThat(workingOutputDirectory.getChild("baz").isLeaf()).isTrue();
    assertThat(workingOutputDirectory.getChild("nope").isLeaf()).isFalse();
  }
}
