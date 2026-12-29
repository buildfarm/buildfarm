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

package build.buildfarm.instance.server;

import static build.buildfarm.common.Actions.checkPreconditionFailure;
import static build.buildfarm.common.Errors.VIOLATION_TYPE_INVALID;
import static build.buildfarm.common.Errors.VIOLATION_TYPE_MISSING;
import static build.buildfarm.instance.server.NodeInstance.ACTION_INPUT_ROOT_DIRECTORY_PATH;
import static build.buildfarm.instance.server.NodeInstance.DIRECTORY_NOT_SORTED;
import static build.buildfarm.instance.server.NodeInstance.DUPLICATE_DIRENT;
import static build.buildfarm.instance.server.NodeInstance.INVALID_COMMAND;
import static build.buildfarm.instance.server.NodeInstance.OUTPUT_DIRECTORY_IS_OUTPUT_ANCESTOR;
import static build.buildfarm.instance.server.NodeInstance.OUTPUT_FILE_IS_OUTPUT_ANCESTOR;
import static build.buildfarm.instance.server.NodeInstance.SYMLINK_TARGET_ABSOLUTE;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.ActionResult;
import build.bazel.remote.execution.v2.Command;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.DirectoryNode;
import build.bazel.remote.execution.v2.ExecutionPolicy;
import build.bazel.remote.execution.v2.FileNode;
import build.bazel.remote.execution.v2.GetTreeResponse;
import build.bazel.remote.execution.v2.OutputDirectory;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.bazel.remote.execution.v2.ResultsCachePolicy;
import build.bazel.remote.execution.v2.SymlinkNode;
import build.bazel.remote.execution.v2.Tree;
import build.buildfarm.ac.ActionCache;
import build.buildfarm.cas.BlobSplitter;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.cas.FastCDCChunker;
import build.buildfarm.cas.RepMaxCDCChunker;
import build.buildfarm.common.CasIndexResults;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.ActionKey;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.TokenizableIterator;
import build.buildfarm.common.TreeIterator;
import build.buildfarm.common.TreeIterator.DirectoryEntry;
import build.buildfarm.common.Watcher;
import build.buildfarm.common.Write;
import build.buildfarm.common.Write.WriteCompleteException;
import build.buildfarm.common.io.FeedbackOutputStream;
import build.buildfarm.common.net.URL;
import build.buildfarm.v1test.BackplaneStatus;
import build.buildfarm.v1test.BatchWorkerProfilesResponse;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.GetClientStartTimeRequest;
import build.buildfarm.v1test.GetClientStartTimeResult;
import build.buildfarm.v1test.PrepareWorkerForGracefulShutDownRequestResults;
import build.buildfarm.v1test.WorkerProfileMessage;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.longrunning.Operation;
import com.google.protobuf.ByteString;
import com.google.rpc.PreconditionFailure;
import com.google.rpc.PreconditionFailure.Violation;
import io.grpc.StatusException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Stack;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.logging.Logger;
import javax.net.ssl.SSLException;
import lombok.extern.java.Log;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;

@RunWith(JUnit4.class)
@Log
public class NodeInstanceTest {
  private static final DigestUtil DIGEST_UTIL = new DigestUtil(HashFunction.SHA256);

  static class DummyServerInstance extends NodeInstance {
    DummyServerInstance(
        ContentAddressableStorage contentAddressableStorage, ActionCache actionCache) {
      super(
          /* name= */ null,
          contentAddressableStorage,
          actionCache,
          /* outstandingOperations= */ null,
          /* completedOperations= */ null,
          /* activeBlobWrites= */ null,
          false);
    }

    DummyServerInstance() {
      this(/* contentAddressableStorage= */ null, /* actionCache= */ null);
    }

    @Override
    protected Logger getLogger() {
      return log;
    }

    @Override
    protected int getTreeDefaultPageSize() {
      throw new UnsupportedOperationException();
    }

    @Override
    protected int getTreeMaxPageSize() {
      throw new UnsupportedOperationException();
    }

    @Override
    protected TokenizableIterator<DirectoryEntry> createTreeIterator(
        String reason, Digest rootDigest, String pageToken) {
      throw new UnsupportedOperationException();
    }

    @Override
    public GetClientStartTimeResult getClientStartTime(GetClientStartTimeRequest request) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<Void> watchExecution(UUID executionId, Watcher watcher) {
      throw new UnsupportedOperationException();
    }

    @Override
    public BackplaneStatus backplaneStatus() {
      throw new UnsupportedOperationException();
    }

    @Override
    public InputStream newOperationStreamInput(
        String name, long offset, RequestMetadata requestMetadata) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Write getOperationStreamWrite(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CasIndexResults reindexCas() {
      throw new UnsupportedOperationException();
    }

    @Override
    public String listOperations(
        String name,
        int pageSize,
        String pageToken,
        String filter,
        Consumer<Operation> operations) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void cancelOperation(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void deleteOperation(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Operation getOperation(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean putOperation(Operation operation) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void deregisterWorker(String workerName) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<WorkerProfileMessage> getWorkerProfile(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<BatchWorkerProfilesResponse> batchWorkerProfiles(
        Iterable<String> names) {
      throw new UnsupportedOperationException();
    }

    @Override
    public PrepareWorkerForGracefulShutDownRequestResults shutDownWorkerGracefully() {
      throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<Void> execute(
        Digest actionDigest,
        boolean skipCacheLookup,
        ExecutionPolicy executionPolicy,
        ResultsCachePolicy resultsCachePolicy,
        RequestMetadata requestMetadata,
        Watcher watcher) {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * A NodeInstance backed by an in-memory directory map, exposing getTree over a real TreeIterator.
   * Used to exercise page-size and message-size limiting of getTree.
   */
  static class TreeServerInstance extends DummyServerInstance {
    private final Map<Digest, Directory> directoriesIndex;
    private final int maxPageSize;

    TreeServerInstance(Map<Digest, Directory> directoriesIndex, int maxPageSize) {
      this.directoriesIndex = directoriesIndex;
      this.maxPageSize = maxPageSize;
    }

    @Override
    protected int getTreeDefaultPageSize() {
      return maxPageSize;
    }

    @Override
    protected int getTreeMaxPageSize() {
      return maxPageSize;
    }

    @Override
    protected TokenizableIterator<DirectoryEntry> createTreeIterator(
        String reason, Digest rootDigest, String pageToken) {
      return new TreeIterator(directoriesIndex::get, rootDigest, pageToken);
    }
  }

  private static Directory directoryWithFiles(int fileCount, int nameSize) {
    Directory.Builder builder = Directory.newBuilder();
    for (int i = 0; i < fileCount; i++) {
      builder.addFiles(
          FileNode.newBuilder().setName(String.format("%0" + nameSize + "d", i)).build());
    }
    return builder.build();
  }

  /**
   * Walks the entire tree via getTree, collecting every directory page. Returns the concatenation
   * of all pages' directory hashes in encounter order so callers can assert no loss/duplication.
   */
  private static List<String> walkTree(NodeInstance instance, Digest rootDigest, int pageSize) {
    List<String> hashes = new ArrayList<>();
    String pageToken = "";
    int pages = 0;
    do {
      build.buildfarm.v1test.Tree.Builder tree = build.buildfarm.v1test.Tree.newBuilder();
      pageToken = instance.getTree(rootDigest, pageSize, pageToken, tree);
      hashes.addAll(tree.getDirectoriesMap().keySet());
      if (++pages > 1000) {
        throw new IllegalStateException("walkTree did not terminate after 1000 pages");
      }
    } while (!pageToken.isEmpty());
    return hashes;
  }

  /*-
   * A root directory referencing many sibling child directories, each large enough that
   * the requested pageSize worth of them exceeds the grpc message limit. getTree must
   * return a truncated page that fits under the limit, with a continuation token, and
   * lose no directories across the full walk.
   */
  @Test
  public void getTreeTruncatesPageToMessageSizeLimit() {
    Map<Digest, Directory> directoriesIndex = new HashMap<>();

    // each child directory is ~1KiB serialized; vary content so digests are distinct (the
    // TreeIterator page token resumes by digest, so identical siblings cannot be distinguished)
    List<DirectoryNode> children = new ArrayList<>();
    int childCount = 32;
    for (int i = 0; i < childCount; i++) {
      Directory child =
          directoryWithFiles(/* fileCount= */ 16, /* nameSize= */ 60).toBuilder()
              .addFiles(FileNode.newBuilder().setName(String.format("unique-%05d", i)).build())
              .build();
      Digest childDigest = DIGEST_UTIL.compute(child);
      directoriesIndex.put(childDigest, child);
      children.add(
          DirectoryNode.newBuilder()
              .setName(String.format("child-%05d", i))
              .setDigest(DigestUtil.toDigest(childDigest))
              .build());
    }
    // DirectoryNodes must be sorted by name for a valid Directory
    children.sort((a, b) -> a.getName().compareTo(b.getName()));
    Directory root = Directory.newBuilder().addAllDirectories(children).build();
    Digest rootDigest = DIGEST_UTIL.compute(root);
    directoriesIndex.put(rootDigest, root);

    // limit chosen so several, but not all, children fit in a single page
    int maxPageSizeBytes = 8 * 1024;
    TreeServerInstance instance =
        new TreeServerInstance(directoriesIndex, /* maxPageSize= */ childCount + 1);
    instance.setGetTreeMaxMessageSizeBytes(maxPageSizeBytes);

    // request the whole tree in a single page
    int pageSize = childCount + 1;
    build.buildfarm.v1test.Tree.Builder firstPage = build.buildfarm.v1test.Tree.newBuilder();
    String nextPageToken = instance.getTree(rootDigest, pageSize, "", firstPage);

    // the response must not have swallowed the whole tree into one oversized message;
    // measure the actual GetTreeResponse wire message the service would send for this page
    int firstPageBytes =
        GetTreeResponse.newBuilder()
            .addAllDirectories(firstPage.build().getDirectoriesMap().values())
            .build()
            .getSerializedSize();
    assertThat(firstPageBytes).isAtMost(maxPageSizeBytes);
    assertThat(nextPageToken).isNotEmpty();

    // walking the whole tree must yield root + every child exactly once
    List<String> allHashes = walkTree(instance, rootDigest, pageSize);
    assertThat(allHashes).hasSize(childCount + 1);
    assertThat(allHashes).containsNoDuplicates();
    assertThat(allHashes).contains(rootDigest.getHash());
    for (DirectoryNode child : children) {
      assertThat(allHashes).contains(child.getDigest().getHash());
    }
  }

  /*-
   * The first directory of a page is always emitted, even when it alone exceeds the message
   * size limit - otherwise getTree would make no progress and loop forever.
   */
  @Test
  public void getTreeEmitsFirstDirectoryEvenWhenOversized() {
    Map<Digest, Directory> directoriesIndex = new HashMap<>();
    Directory root = directoryWithFiles(/* fileCount= */ 256, /* nameSize= */ 60);
    Digest rootDigest = DIGEST_UTIL.compute(root);
    directoriesIndex.put(rootDigest, root);

    int maxPageSizeBytes = 1024; // smaller than root itself
    assertThat(root.getSerializedSize()).isGreaterThan(maxPageSizeBytes);

    TreeServerInstance instance = new TreeServerInstance(directoriesIndex, /* maxPageSize= */ 16);
    instance.setGetTreeMaxMessageSizeBytes(maxPageSizeBytes);

    build.buildfarm.v1test.Tree.Builder tree = build.buildfarm.v1test.Tree.newBuilder();
    String nextPageToken = instance.getTree(rootDigest, /* pageSize= */ 16, "", tree);

    assertThat(tree.getDirectoriesMap()).containsKey(rootDigest.getHash());
    assertThat(nextPageToken).isEmpty();
  }

  @Test
  public void duplicateFileInputIsInvalid() {
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        Directory.newBuilder()
            .addAllFiles(
                ImmutableList.of(
                    FileNode.newBuilder().setName("foo").build(),
                    FileNode.newBuilder().setName("foo").build()))
            .build(),
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ Maps.newHashMap(),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFile= */ file -> {},
        /* onInputDirectorie= */ directory -> {},
        /* onInputDigest= */ digest -> {},
        preconditionFailure);

    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("/: foo");
    assertThat(violation.getDescription()).isEqualTo(DUPLICATE_DIRENT);
  }

  @Test
  public void duplicateEmptyDirectoryCheckPasses() throws StatusException {
    Directory emptyDirectory = Directory.getDefaultInstance();
    Digest emptyDirectoryDigest = DIGEST_UTIL.compute(emptyDirectory);
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("bar")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build()))
            .build(),
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ ImmutableMap.of(
            build.bazel.remote.execution.v2.Digest.getDefaultInstance(), emptyDirectory),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    checkPreconditionFailure(
        Digest.newBuilder().setHash("should not fail").build(), preconditionFailure.build());
  }

  @Test
  public void unsortedFileInputIsInvalid() {
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        Directory.newBuilder()
            .addAllFiles(
                ImmutableList.of(
                    FileNode.newBuilder().setName("foo").build(),
                    FileNode.newBuilder().setName("bar").build()))
            .build(),
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ Maps.newHashMap(),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("/: foo > bar");
    assertThat(violation.getDescription()).isEqualTo(DIRECTORY_NOT_SORTED);
  }

  @Test
  public void duplicateDirectoryInputIsInvalid() {
    Directory emptyDirectory = Directory.getDefaultInstance();
    Digest emptyDirectoryDigest = DIGEST_UTIL.compute(emptyDirectory);
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build()))
            .build(),
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ ImmutableMap.of(
            DigestUtil.toDigest(emptyDirectoryDigest), emptyDirectory),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("/: foo");
    assertThat(violation.getDescription()).isEqualTo(DUPLICATE_DIRENT);
  }

  @Test
  public void unsortedDirectoryInputIsInvalid() {
    Directory emptyDirectory = Directory.getDefaultInstance();
    Digest emptyDirectoryDigest = DIGEST_UTIL.compute(emptyDirectory);
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("bar")
                        .setDigest(DigestUtil.toDigest(emptyDirectoryDigest))
                        .build()))
            .build(),
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ ImmutableMap.of(
            DigestUtil.toDigest(emptyDirectoryDigest), emptyDirectory),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("/: foo > bar");
    assertThat(violation.getDescription()).isEqualTo(DIRECTORY_NOT_SORTED);
  }

  @Test
  public void shouldValidateIfSymlinkTargetAbsolute() {
    // invalid for disallowed
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    Directory absoluteSymlinkDirectory =
        Directory.newBuilder()
            .addSymlinks(SymlinkNode.newBuilder().setName("foo").setTarget("/root/secret").build())
            .build();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        absoluteSymlinkDirectory,
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ Maps.newHashMap(),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFile= */ file -> {},
        /* onInputDirectorie= */ directory -> {},
        /* onInputDigest= */ digest -> {},
        preconditionFailure);

    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("/: foo -> /root/secret");
    assertThat(violation.getDescription()).isEqualTo(SYMLINK_TARGET_ABSOLUTE);

    // valid for allowed
    preconditionFailure = PreconditionFailure.newBuilder();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        absoluteSymlinkDirectory,
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ Maps.newHashMap(),
        /* allowSymlinkTargetAbsolute= */ true,
        /* onInputFile= */ file -> {},
        /* onInputDirectorie= */ directory -> {},
        /* onInputDigest= */ digest -> {},
        preconditionFailure);
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(0);
  }

  @Test
  public void nestedOutputDirectoriesAreInvalid() {
    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    NodeInstance.validateOutputs(
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableSet.of("foo", "foo/bar"),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("foo");
    assertThat(violation.getDescription()).isEqualTo(OUTPUT_DIRECTORY_IS_OUTPUT_ANCESTOR);
  }

  @Test
  public void outputDirectoriesContainingOutputFilesAreInvalid() {
    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    NodeInstance.validateOutputs(
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableSet.of("foo/bar"),
        ImmutableSet.of("foo"),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("foo");
    assertThat(violation.getDescription()).isEqualTo(OUTPUT_DIRECTORY_IS_OUTPUT_ANCESTOR);
  }

  @Test
  public void outputFilesAsOutputDirectoryAncestorsAreInvalid() {
    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    NodeInstance.validateOutputs(
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableSet.of("foo"),
        ImmutableSet.of("foo/bar"),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo("foo");
    assertThat(violation.getDescription()).isEqualTo(OUTPUT_FILE_IS_OUTPUT_ANCESTOR);
  }

  @Test
  public void emptyArgumentListIsInvalid() {
    NodeInstance instance = new DummyServerInstance();

    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    instance.validateCommand(
        Command.getDefaultInstance(),
        DigestUtil.toDigest(DIGEST_UTIL.empty()),
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableMap.of(),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo(INVALID_COMMAND);
    assertThat(violation.getDescription()).isEqualTo("argument list is empty");
  }

  @Test
  public void absoluteWorkingDirectoryIsInvalid() {
    NodeInstance instance = new DummyServerInstance();

    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    instance.validateCommand(
        Command.newBuilder().addArguments("foo").setWorkingDirectory("/var/lib/db").build(),
        DigestUtil.toDigest(DIGEST_UTIL.empty()),
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableMap.of(),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo(INVALID_COMMAND);
    assertThat(violation.getDescription()).isEqualTo("working directory is absolute");
  }

  @Test
  public void undeclaredWorkingDirectoryIsInvalid() {
    NodeInstance instance = new DummyServerInstance();

    Digest inputRootDigest = DIGEST_UTIL.compute(Directory.getDefaultInstance());
    PreconditionFailure.Builder preconditionFailureBuilder = PreconditionFailure.newBuilder();
    instance.validateCommand(
        Command.newBuilder().addArguments("foo").setWorkingDirectory("not/an/input").build(),
        DigestUtil.toDigest(inputRootDigest),
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableMap.of(DigestUtil.toDigest(inputRootDigest), Directory.getDefaultInstance()),
        preconditionFailureBuilder);
    PreconditionFailure preconditionFailure = preconditionFailureBuilder.build();
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(1);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_INVALID);
    assertThat(violation.getSubject()).isEqualTo(INVALID_COMMAND);
    assertThat(violation.getDescription()).isEqualTo("working directory is not an input directory");
  }

  /*-
   * / -> valid dir
   *   bar/ -> missing dir with digest 'missing' and non-zero size
   *   foo/ -> missing dir with digest 'missing' and non-zero size
   */
  @Test
  public void multipleIdenticalDirectoryMissingAreAllPreconditionFailures() {
    Digest missingDirectoryDigest = Digest.newBuilder().setHash("missing").setSize(1).build();
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    Directory root =
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("bar")
                        .setDigest(DigestUtil.toDigest(missingDirectoryDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(missingDirectoryDigest))
                        .build()))
            .build();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        root,
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ ImmutableMap.of(),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    String missingSubject = "blobs/" + DigestUtil.toString(missingDirectoryDigest);
    String missingFmt = "The directory `/%s` was not found in the CAS.";
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(2);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getSubject()).isEqualTo(missingSubject);
    assertThat(violation.getDescription()).isEqualTo(String.format(missingFmt, "bar"));
    violation = preconditionFailure.getViolationsList().get(1);
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getSubject()).isEqualTo(missingSubject);
    assertThat(violation.getDescription()).isEqualTo(String.format(missingFmt, "foo"));
  }

  /*-
   * / -> valid dir
   *   bar/ -> valid dir
   *     baz/ -> missing dir with digest 'missing-empty' and zero size
   *     quux/ -> missing dir with digest 'missing' and non-zero size
   *   foo/ -> valid dir with digest from /bar/, making it a copy of above
   *
   * Only duplicated-bar appears in the index
   * Empty directory needs short circuit in all cases
   * Result should be 2 missing directory paths, no errors
   */
  @Test
  public void validationRevisitReplicatesPreconditionFailures() {
    Digest missingEmptyDirectoryDigest = Digest.newBuilder().setHash("missing-empty").build();
    Digest missingDirectoryDigest = Digest.newBuilder().setHash("missing").setSize(1).build();
    Directory foo =
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("baz")
                        .setDigest(DigestUtil.toDigest(missingEmptyDirectoryDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("quux")
                        .setDigest(DigestUtil.toDigest(missingDirectoryDigest))
                        .build()))
            .build();
    Digest fooDigest = DIGEST_UTIL.compute(foo);
    PreconditionFailure.Builder preconditionFailure = PreconditionFailure.newBuilder();
    Directory root =
        Directory.newBuilder()
            .addAllDirectories(
                ImmutableList.of(
                    DirectoryNode.newBuilder()
                        .setName("bar")
                        .setDigest(DigestUtil.toDigest(fooDigest))
                        .build(),
                    DirectoryNode.newBuilder()
                        .setName("foo")
                        .setDigest(DigestUtil.toDigest(fooDigest))
                        .build()))
            .build();
    NodeInstance.validateActionInputDirectory(
        DIGEST_UTIL.getDigestFunction(),
        ACTION_INPUT_ROOT_DIRECTORY_PATH,
        root,
        /* pathDigests= */ new Stack<>(),
        /* visited= */ Sets.newHashSet(),
        /* directoriesIndex= */ ImmutableMap.of(DigestUtil.toDigest(fooDigest), foo),
        /* allowSymlinkTargetAbsolute= */ false,
        /* onInputFiles= */ file -> {},
        /* onInputDirectories= */ directory -> {},
        /* onInputDigests= */ digest -> {},
        preconditionFailure);

    String missingSubject = "blobs/" + DigestUtil.toString(missingDirectoryDigest);
    String missingFmt = "The directory `/%s` was not found in the CAS.";
    assertThat(preconditionFailure.getViolationsCount()).isEqualTo(2);
    Violation violation = preconditionFailure.getViolationsList().getFirst();
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getSubject()).isEqualTo(missingSubject);
    assertThat(violation.getDescription()).isEqualTo(String.format(missingFmt, "bar/quux"));
    violation = preconditionFailure.getViolationsList().get(1);
    assertThat(violation.getType()).isEqualTo(VIOLATION_TYPE_MISSING);
    assertThat(violation.getSubject()).isEqualTo(missingSubject);
    assertThat(violation.getDescription()).isEqualTo(String.format(missingFmt, "foo/quux"));
  }

  @SuppressWarnings("unchecked")
  private static void doBlob(
      ContentAddressableStorage contentAddressableStorage,
      Digest digest,
      ByteString content,
      RequestMetadata requestMetadata) {
    doAnswer(
            (Answer<Void>)
                invocation -> {
                  StreamObserver<ByteString> blobObserver =
                      (StreamObserver) invocation.getArguments()[4];
                  blobObserver.onNext(content);
                  blobObserver.onCompleted();
                  return null;
                })
        .when(contentAddressableStorage)
        .get(
            eq(Compressor.Value.IDENTITY),
            eq(digest),
            /* offset= */ eq(0L),
            eq(digest.getSize()),
            any(ServerCallStreamObserver.class),
            eq(requestMetadata));
  }

  @Test
  public void createHeadersMapView_returnsEmptyMapForEmptyInput() {
    // Arrange
    Map<String, String> headers = new HashMap<>();
    // Act
    Map<String, String> globalHeaders = NodeInstance.calculateGlobalHeaders(headers);
    Map<Integer, Map<String, String>> result =
        NodeInstance.createHeadersMapView(headers, globalHeaders);
    // Assert
    assertThat(result).isEmpty();
  }

  @Test
  public void createHeadersMapView_returnsGlobalHeadersForAllIndices() {
    // Arrange
    Map<String, String> headers =
        Map.of(
            "Authorization", "Bearer token",
            "X-Custom-Header", "value");

    // Act
    Map<String, String> globalHeaders = NodeInstance.calculateGlobalHeaders(headers);
    Map<Integer, Map<String, String>> result =
        NodeInstance.createHeadersMapView(headers, globalHeaders);

    // Assert
    // Should contain an entry for any index with global headers
    Map<String, String> anyIndexHeaders = result.getOrDefault(0, globalHeaders);
    assertThat(anyIndexHeaders).isNotNull();
    assertThat(anyIndexHeaders).containsEntry("Authorization", "Bearer token");
    assertThat(anyIndexHeaders).containsEntry("X-Custom-Header", "value");
    assertThat(anyIndexHeaders).hasSize(2);
  }

  @Test
  public void createHeadersMapView_handlesIndexedHeaders() {
    // Arrange
    Map<String, String> headers =
        Map.of(
            "0:Authorization", "Bearer token0",
            "1:Authorization", "Bearer token1",
            "X-Global-Header", "global");

    // Act
    Map<String, String> globalHeaders = NodeInstance.calculateGlobalHeaders(headers);
    Map<Integer, Map<String, String>> result =
        NodeInstance.createHeadersMapView(headers, globalHeaders);

    // Assert
    // Check index 0 headers
    Map<String, String> index0Headers = result.getOrDefault(0, globalHeaders);
    assertThat(index0Headers).isNotNull();
    assertThat(index0Headers).containsEntry("Authorization", "Bearer token0");
    assertThat(index0Headers).containsEntry("X-Global-Header", "global");

    // Check index 1 headers
    Map<String, String> index1Headers = result.getOrDefault(1, globalHeaders);
    assertThat(index1Headers).isNotNull();
    assertThat(index1Headers).containsEntry("Authorization", "Bearer token1");
    assertThat(index1Headers).containsEntry("X-Global-Header", "global");

    // Verify no other indices were created
    assertThat(result).hasSize(2);
  }

  @Test
  public void createHeadersMapView_mergesGlobalAndIndexedHeaders() {
    // Arrange
    Map<String, String> headers =
        Map.of(
            "Authorization", "GlobalToken",
            "0:Authorization", "Index0Token",
            "X-Common-Header", "CommonValue");

    // Act
    Map<String, String> globalHeaders = NodeInstance.calculateGlobalHeaders(headers);
    Map<Integer, Map<String, String>> result =
        NodeInstance.createHeadersMapView(headers, globalHeaders);

    // Assert
    Map<String, String> index0Headers = result.getOrDefault(0, globalHeaders);
    assertThat(index0Headers).isNotNull();
    assertThat(index0Headers).containsEntry("Authorization", "Index0Token");
    assertThat(index0Headers).containsEntry("X-Common-Header", "CommonValue");

    // Check that another index would get the global Authorization
    Map<String, String> index1Headers = result.getOrDefault(1, globalHeaders);
    assertThat(index1Headers).isNotNull();
    assertThat(index1Headers).containsEntry("Authorization", "GlobalToken");
    assertThat(index1Headers).containsEntry("X-Common-Header", "CommonValue");
  }

  @Test
  public void outputDirectoriesFilesAreEnsuredPresent() throws Exception {
    // our test subjects - these should appear in the findMissingBlobs request
    build.bazel.remote.execution.v2.Digest fileDigest =
        DigestUtil.toDigest(
            DIGEST_UTIL.compute(ByteString.copyFromUtf8("Output Directory Root File Content")));
    build.bazel.remote.execution.v2.Digest childFileDigest =
        DigestUtil.toDigest(
            DIGEST_UTIL.compute(ByteString.copyFromUtf8("Output Directory Child File Content")));
    build.bazel.remote.execution.v2.Digest otherFileDigest =
        DigestUtil.toDigest(
            DIGEST_UTIL.compute(ByteString.copyFromUtf8("Another Output Directory File Content")));

    // setup block and ensureOutputsPresent trigger
    RequestMetadata requestMetadata =
        RequestMetadata.newBuilder()
            .setCorrelatedInvocationsId(
                "https://localhost:12345/test/build?ENSURE_OUTPUTS_PRESENT=true#92af266a-c5bf-48ca-a723-344ae516a786")
            .build();
    ContentAddressableStorage contentAddressableStorage = mock(ContentAddressableStorage.class);
    ActionCache actionCache = mock(ActionCache.class);
    NodeInstance instance = new DummyServerInstance(contentAddressableStorage, actionCache);

    Tree tree =
        Tree.newBuilder()
            .setRoot(
                Directory.newBuilder()
                    .addFiles(FileNode.newBuilder().setDigest(fileDigest))
                    .build())
            .addChildren(
                Directory.newBuilder()
                    .addFiles(FileNode.newBuilder().setDigest(childFileDigest))
                    .build())
            .build();
    Tree otherTree =
        Tree.newBuilder()
            .setRoot(
                Directory.newBuilder()
                    .addFiles(FileNode.newBuilder().setDigest(otherFileDigest))
                    .build())
            .build();
    Digest treeDigest = DIGEST_UTIL.compute(tree);
    doBlob(contentAddressableStorage, treeDigest, tree.toByteString(), requestMetadata);
    Digest otherTreeDigest = DIGEST_UTIL.compute(otherTree);
    doBlob(contentAddressableStorage, otherTreeDigest, otherTree.toByteString(), requestMetadata);
    ActionKey actionKey =
        DigestUtil.asActionKey(DIGEST_UTIL.compute(ByteString.copyFromUtf8("action")));
    ActionResult actionResult =
        ActionResult.newBuilder()
            .addOutputDirectories(
                OutputDirectory.newBuilder().setTreeDigest(DigestUtil.toDigest(treeDigest)).build())
            .addOutputDirectories(
                OutputDirectory.newBuilder()
                    .setTreeDigest(DigestUtil.toDigest(otherTreeDigest))
                    .build())
            .build();
    when(actionCache.get(actionKey)).thenReturn(immediateFuture(actionResult));

    when(contentAddressableStorage.findMissingBlobs(
            any(Iterable.class), eq(treeDigest.getDigestFunction()), eq(requestMetadata)))
        .thenReturn(immediateFuture(ImmutableList.of()));

    // invocation
    assertThat(instance.getActionResult(actionKey, requestMetadata).get()).isEqualTo(actionResult);

    // validation
    ArgumentCaptor<Iterable<build.bazel.remote.execution.v2.Digest>> findMissingBlobsCaptor =
        ArgumentCaptor.forClass(Iterable.class);
    verify(contentAddressableStorage, times(1))
        .get(
            eq(Compressor.Value.IDENTITY),
            eq(treeDigest),
            /* offset= */ eq(0L),
            eq(treeDigest.getSize()),
            any(ServerCallStreamObserver.class),
            eq(requestMetadata));
    verify(contentAddressableStorage, times(1))
        .findMissingBlobs(
            findMissingBlobsCaptor.capture(),
            eq(treeDigest.getDigestFunction()),
            eq(requestMetadata));
    assertThat(findMissingBlobsCaptor.getValue())
        .containsAtLeast(fileDigest, childFileDigest, otherFileDigest);
  }

  @Test
  public void fetchBlobWriteCompleteIsSuccess() throws Exception {
    ByteString content = ByteString.copyFromUtf8("Fetch Blob Content");
    Digest contentDigest = DIGEST_UTIL.compute(content);
    Digest expectedDigest = contentDigest.toBuilder().setSize(-1).build();

    ContentAddressableStorage contentAddressableStorage = mock(ContentAddressableStorage.class);
    NodeInstance instance = new DummyServerInstance(contentAddressableStorage, null);
    RequestMetadata requestMetadata = RequestMetadata.getDefaultInstance();
    Write write = mock(Write.class);
    SettableFuture<Long> future = SettableFuture.create();

    FeedbackOutputStream writeCompleteOutputStream =
        new FeedbackOutputStream() {
          @Override
          public void write(int n) throws WriteCompleteException {
            future.set((long) content.size());
            throw new WriteCompleteException();
          }

          @Override
          public boolean isReady() {
            return true;
          }
        };
    when(write.getOutput(any(Long.class), any(TimeUnit.class), any(Runnable.class)))
        .thenReturn(writeCompleteOutputStream);
    when(write.getFuture()).thenReturn(future);
    when(contentAddressableStorage.getWrite(
            eq(Compressor.Value.IDENTITY), eq(contentDigest), any(UUID.class), eq(requestMetadata)))
        .thenReturn(write);

    HttpURLConnection httpURLConnection = mock(HttpURLConnection.class);
    when(httpURLConnection.getResponseCode()).thenReturn(HttpURLConnection.HTTP_OK);
    when(httpURLConnection.getInputStream()).thenReturn(content.newInput());
    URL url = mock(URL.class);
    when(url.openConnection()).thenReturn(httpURLConnection);

    String authorizationHeader = "Authorization";
    String authorization = "Basic Zm9vOmJhcg==";
    String customTokenHeader = "X-Custom-Token";
    String customToken = "foo,bar";
    assertThat(
            instance
                .fetchBlobUrls(
                    ImmutableList.of(url),
                    ImmutableMap.of(
                        authorizationHeader, authorization, customTokenHeader, customToken),
                    expectedDigest,
                    Digest.newBuilder().setDigestFunction(DigestFunction.Value.SHA256).build(),
                    requestMetadata)
                .get())
        .isEqualTo(contentDigest);
    verify(contentAddressableStorage, times(1))
        .getWrite(
            eq(Compressor.Value.IDENTITY), eq(contentDigest), any(UUID.class), eq(requestMetadata));
    verify(write, times(1)).getOutput(any(Long.class), any(TimeUnit.class), any(Runnable.class));
    verify(httpURLConnection, times(1)).getResponseCode();
    verify(httpURLConnection, times(1)).setInstanceFollowRedirects(true);
    verify(httpURLConnection, times(1)).getInputStream();
    verify(httpURLConnection, times(1)).setRequestProperty(authorizationHeader, authorization);
    verify(httpURLConnection, times(1)).setRequestProperty(customTokenHeader, customToken);
    verifyNoMoreInteractions(httpURLConnection);
    verify(url, times(1)).openConnection();
  }

  @Test
  public void fetchBlobUsesCasDigestFunctionAndVerifiesOriginDigest() throws Exception {
    ByteString content = ByteString.copyFromUtf8("Fetch Blob Content");
    Digest originDigest = DIGEST_UTIL.compute(content);
    Digest casDigest = new DigestUtil(HashFunction.BLAKE3).compute(content);
    ContentAddressableStorage contentAddressableStorage = mock(ContentAddressableStorage.class);
    NodeInstance instance = new DummyServerInstance(contentAddressableStorage, null);
    Write write = mock(Write.class);
    when(write.getOutput(any(Long.class), any(TimeUnit.class), any(Runnable.class)))
        .thenReturn(
            new FeedbackOutputStream() {
              @Override
              public void write(int b) {}

              @Override
              public boolean isReady() {
                return true;
              }
            });
    when(write.getFuture()).thenReturn(immediateFuture((long) content.size()));
    when(contentAddressableStorage.getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(casDigest),
            any(UUID.class),
            any(RequestMetadata.class)))
        .thenReturn(write);
    HttpURLConnection connection = mock(HttpURLConnection.class);
    when(connection.getResponseCode()).thenReturn(HttpURLConnection.HTTP_OK);
    when(connection.getInputStream()).thenReturn(content.newInput());
    URL url = mock(URL.class);
    when(url.openConnection()).thenReturn(connection);

    assertThat(
            instance
                .fetchBlobUrls(
                    ImmutableList.of(url),
                    ImmutableMap.of(),
                    originDigest,
                    Digest.newBuilder().setDigestFunction(DigestFunction.Value.BLAKE3).build(),
                    RequestMetadata.getDefaultInstance())
                .get())
        .isEqualTo(casDigest);
    verify(contentAddressableStorage)
        .getWrite(
            eq(Compressor.Value.IDENTITY),
            eq(casDigest),
            any(UUID.class),
            any(RequestMetadata.class));
  }

  @Test
  public void fetchBlobRejectsMismatchedOriginDigest() throws Exception {
    ByteString content = ByteString.copyFromUtf8("Fetch Blob Content");
    Digest wrongOriginDigest =
        DIGEST_UTIL.compute(ByteString.copyFromUtf8("Different Fetch Blob Content"));
    ContentAddressableStorage contentAddressableStorage = mock(ContentAddressableStorage.class);
    NodeInstance instance = new DummyServerInstance(contentAddressableStorage, null);
    HttpURLConnection connection = mock(HttpURLConnection.class);
    when(connection.getResponseCode()).thenReturn(HttpURLConnection.HTTP_OK);
    when(connection.getInputStream()).thenReturn(content.newInput());
    URL url = mock(URL.class);
    when(url.openConnection()).thenReturn(connection);

    assertThrows(
        ExecutionException.class,
        () ->
            instance
                .fetchBlobUrls(
                    ImmutableList.of(url),
                    ImmutableMap.of(),
                    wrongOriginDigest,
                    Digest.newBuilder().setDigestFunction(DigestFunction.Value.BLAKE3).build(),
                    RequestMetadata.getDefaultInstance())
                .get());
    verify(contentAddressableStorage, never())
        .getWrite(any(Compressor.Value.class), any(Digest.class), any(UUID.class), any());
  }

  @Test
  public void fetchBlobSslFailureNamesSchemeHostAndPort() throws Exception {
    NodeInstance instance = new DummyServerInstance(mock(ContentAddressableStorage.class), null);
    HttpURLConnection connection = mock(HttpURLConnection.class);
    when(connection.getResponseCode())
        .thenThrow(new SSLException("Unsupported or unrecognized SSL message"));
    URL url = mock(URL.class);
    when(url.getProtocol()).thenReturn("https");
    when(url.getHost()).thenReturn("mirror.example.com");
    when(url.getPort()).thenReturn(8443);
    when(url.openConnection()).thenReturn(connection);

    Exception e =
        assertThrows(
            ExecutionException.class,
            () ->
                instance
                    .fetchBlobUrls(
                        ImmutableList.of(url),
                        ImmutableMap.of(),
                        Digest.getDefaultInstance(),
                        Digest.newBuilder().setDigestFunction(DigestFunction.Value.SHA256).build(),
                        RequestMetadata.getDefaultInstance())
                    .get());
    assertThat(e).hasCauseThat().isInstanceOf(SSLException.class);
    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .isEqualTo("Unsupported or unrecognized SSL message (https://mirror.example.com:8443)");
  }

  @Test
  public void repMaxCdcUsesRepMaxCDCChunkerAndMinimumBlobSize() {
    NodeInstance instance = new DummyServerInstance();

    assertThat(
            BlobSplitter.createChunker(
                build.bazel.remote.execution.v2.ChunkingFunction.Value.REP_MAX_CDC,
                DIGEST_UTIL,
                ByteString.EMPTY.newInput()))
        .isInstanceOf(RepMaxCDCChunker.class);
    assertThat(
            BlobSplitter.createChunker(
                build.bazel.remote.execution.v2.ChunkingFunction.Value.FAST_CDC_2020,
                DIGEST_UTIL,
                ByteString.EMPTY.newInput()))
        .isInstanceOf(FastCDCChunker.class);
    assertThat(
            instance.getMinimumBlobSize(
                build.bazel.remote.execution.v2.ChunkingFunction.Value.REP_MAX_CDC))
        .isEqualTo(512 * 1024L);
    assertThat(
            instance.getMinimumBlobSize(
                build.bazel.remote.execution.v2.ChunkingFunction.Value.FAST_CDC_2020))
        .isEqualTo(2 * 1024 * 1024L);
  }
}
