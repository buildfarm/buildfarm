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

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.Futures.transformAsync;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static java.util.Collections.synchronizedList;

import build.bazel.remote.execution.v2.Command;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.DirectoryNode;
import build.bazel.remote.execution.v2.FileNode;
import build.buildfarm.cas.cfc.CASFileCache;
import build.buildfarm.cas.cfc.CASFileCache.PathResult;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.io.Directories;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.WorkerExecutedMetadata;
import build.buildfarm.worker.ExecDirException.ViolationException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.grpc.Context;
import io.grpc.Context.CancellableContext;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.UserPrincipal;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Stack;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.regex.Pattern;
import lombok.extern.java.Log;
import org.jspecify.annotations.Nullable;

@Log
public class CFCLinkExecFileSystem extends CFCExecFileSystem {
  // perform first-available non-output symlinking and retain directories in cache
  private final boolean linkInputDirectories;

  // indicate symlinking above for a set of matching paths
  private final Iterable<Pattern> linkedInputDirectories;

  private final Map<Path, DigestFunction.Value> rootInputDigestFunction = new ConcurrentHashMap<>();
  private final Map<Path, Iterable<String>> rootInputFiles = new ConcurrentHashMap<>();
  private final Map<Path, Iterable<build.bazel.remote.execution.v2.Digest>> rootInputDirectories =
      new ConcurrentHashMap<>();

  public CFCLinkExecFileSystem(
      Path root,
      CASFileCache fileCache,
      ImmutableMap<String, UserPrincipal> owners,
      boolean linkInputDirectories,
      Iterable<String> linkedInputDirectories,
      boolean allowSymlinkTargetAbsolute,
      ExecutorService removeDirectoryService,
      ExecutorService accessRecorder,
      ExecutorService fetchService,
      WorkerEventObserver workerEventObserver) {
    super(
        root,
        fileCache,
        owners,
        allowSymlinkTargetAbsolute,
        removeDirectoryService,
        accessRecorder,
        fetchService,
        workerEventObserver);
    this.linkInputDirectories = linkInputDirectories;
    this.linkedInputDirectories = Iterables.transform(linkedInputDirectories, Pattern::compile);
  }

  @SuppressWarnings("ConstantConditions")
  private ListenableFuture<Void> put(
      Digest digest,
      Path path,
      boolean isExecutable,
      Consumer<String> onKey,
      WorkerExecutedMetadata.Builder metadata) {
    if (digest.getSize() == 0) {
      return listeningDecorator(fetchService)
          .submit(
              () -> {
                Timestamp start = Timestamps.now();
                Files.createFile(path);
                WorkerTimings.recordFilesystemSetup(metadata, start);
                // ignore executable
                return null;
              });
    }
    String key = fileCache.getKey(digest, isExecutable);
    return transformAsync(
        WorkerTimings.timeCasRead(
            metadata, () -> fileCache.put(digest, isExecutable, fetchService)),
        pathResult -> {
          checkNotNull(key);
          // we saw null entries in the built immutable list without synchronization
          onKey.accept(key);
          if (digest.getSize() != 0) {
            try {
              Timestamp start = Timestamps.now();
              Files.createLink(path, pathResult.path());
              WorkerTimings.recordFilesystemSetup(metadata, start);
            } catch (IOException e) {
              return immediateFailedFuture(e);
            }
          }
          return immediateFuture(null);
        },
        fetchService);
  }

  private ListenableFuture<Void> catchingPut(
      Digest digest,
      Path root,
      Path path,
      boolean isExecutable,
      Consumer<String> onKey,
      WorkerExecutedMetadata.Builder metadata) {
    return catching(
        put(digest, path, isExecutable, onKey, metadata),
        e -> new ViolationException(digest, root.relativize(path), isExecutable, e));
  }

  @SuppressWarnings("ConstantConditions")
  private ListenableFuture<PathResult> linkDirectory(
      Path execPath,
      Digest digest,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      WorkerExecutedMetadata.Builder metadata) {
    return transformAsync(
        WorkerTimings.timeCasRead(
            metadata, () -> fileCache.putDirectory(digest, directoriesIndex, fetchService)),
        pathResult -> {
          Path path = pathResult.path();
          if (pathResult.isMissed()) {
            log.finer(
                String.format(
                    "putDirectory(%s, %s) created", execPath, DigestUtil.toString(digest)));
          }
          Timestamp start = Timestamps.now();
          Files.createSymbolicLink(execPath, path);
          WorkerTimings.recordFilesystemSetup(metadata, start);
          return immediateFuture(pathResult);
        },
        fetchService);
  }

  private static void checkExecErrors(Path path, List<Throwable> errors) throws ExecDirException {
    if (!errors.isEmpty()) {
      throw new ExecDirException(path, errors);
    }
  }

  private static final class DirectoryIterator implements Iterator<String> {
    private static final class Frame {
      private final String prefix;
      private final Iterator<DirectoryNode> directories;

      private Frame(String prefix, Iterator<DirectoryNode> directories) {
        this.prefix = prefix;
        this.directories = directories;
      }
    }

    private final Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex;
    private final Set<String> ignorePaths;
    private final Stack<Frame> route = new Stack<>();
    private String next;

    DirectoryIterator(
        Directory root,
        Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
        Set<String> ignorePaths) {
      this.directoriesIndex = directoriesIndex;
      this.ignorePaths = ignorePaths;
      route.push(new Frame("", root.getDirectoriesList().iterator()));
      advance();
    }

    @Override
    public boolean hasNext() {
      return next != null;
    }

    private void advance() {
      next = null;
      while (!route.isEmpty()) {
        Frame frame = route.peek();
        if (!frame.directories.hasNext()) {
          route.pop();
          continue;
        }

        DirectoryNode nextNode = frame.directories.next();
        String nextPath =
            frame.prefix.isEmpty() ? nextNode.getName() : frame.prefix + "/" + nextNode.getName();
        if (ignorePaths.contains(nextPath)) {
          continue;
        }

        build.bazel.remote.execution.v2.Digest digest = nextNode.getDigest();
        if (digest.getSizeBytes() != 0) {
          Directory directory = checkNotNull(directoriesIndex.get(digest));
          route.push(new Frame(nextPath, directory.getDirectoriesList().iterator()));
        }
        next = nextPath;
        return;
      }
    }

    @Override
    public String next() {
      if (next == null) {
        throw new NoSuchElementException();
      }
      String nextPath = next;
      advance();
      return nextPath;
    }
  }

  @VisibleForTesting
  static Iterator<String> directoriesIterator(
      Directory root,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      Set<String> ignorePaths) {
    return new DirectoryIterator(root, directoriesIndex, ignorePaths);
  }

  private Set<String> linkedDirectories(
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      build.bazel.remote.execution.v2.Digest rootDigest,
      Set<String> ignorePaths) {
    if (rootDigest.getSizeBytes() != 0) {
      ImmutableSet.Builder<String> builder = ImmutableSet.builder();

      Directory root = checkNotNull(directoriesIndex.get(rootDigest));
      Iterator<String> dirs = directoriesIterator(root, directoriesIndex, ignorePaths);
      while (dirs.hasNext()) {
        String dir = dirs.next();
        for (Pattern pattern : linkedInputDirectories) {
          if (pattern.matcher(dir).matches()) {
            builder.add(dir);
            break; // avoid adding the same directory twice
          }
        }
      }
      return builder.build();
    }
    return ImmutableSet.of();
  }

  @VisibleForTesting
  static OutputDirectory createOutputDirectory(Command command) {
    Iterable<String> files;
    Iterable<String> dirs;
    if (command.getOutputPathsCount() != 0) {
      files = command.getOutputPathsList();
      dirs = ImmutableList.of(); // output paths require the action to create their own directory
    } else {
      files = command.getOutputFilesList();
      dirs = command.getOutputDirectoriesList();
    }
    if (!command.getWorkingDirectory().isEmpty()) {
      files = Iterables.transform(files, file -> command.getWorkingDirectory() + "/" + file);
      dirs = Iterables.transform(dirs, dir -> command.getWorkingDirectory() + "/" + dir);
    }
    return OutputDirectory.parse(files, dirs, command.getEnvironmentVariablesList());
  }

  class LinkExecFileVisitor extends ExecFileVisitor {
    private final Path root;
    private final Set<Path> linkedDirectories; // only need contains
    private final Map<build.bazel.remote.execution.v2.Digest, Directory>
        index; // only need retrieve
    private final OutputDirectory outputDirectoryRoot;
    private final Stack<OutputDirectory> outputDirectories = new Stack<>();
    private final List<String> inputFiles = synchronizedList(new ArrayList<>());
    private final List<build.bazel.remote.execution.v2.Digest> inputDirectories =
        synchronizedList(new ArrayList<>());

    LinkExecFileVisitor(
        WorkerExecutedMetadata.Builder workerExecutedMetadata,
        Path root,
        Set<Path> linkedDirectories,
        Map<build.bazel.remote.execution.v2.Digest, Directory> index,
        OutputDirectory outputDirectoryRoot) {
      super(workerExecutedMetadata);
      this.root = root;
      this.linkedDirectories = linkedDirectories;
      this.index = index;
      this.outputDirectoryRoot = outputDirectoryRoot;
    }

    List<String> inputFiles() {
      return inputFiles;
    }

    List<build.bazel.remote.execution.v2.Digest> inputDirectories() {
      return inputDirectories;
    }

    private long sumDirectorySize(build.bazel.remote.execution.v2.Digest root) {
      long size = 0;
      List<build.bazel.remote.execution.v2.Digest> digests = new ArrayList<>();
      digests.add(root);
      while (!digests.isEmpty()) {
        Directory directory = index.get(digests.removeFirst());
        for (FileNode fileNode : directory.getFilesList()) {
          size += fileNode.getDigest().getSizeBytes();
        }
        Iterables.addAll(
            digests,
            Iterables.transform(directory.getDirectoriesList(), dirNode -> dirNode.getDigest()));
      }
      return size;
    }

    @Override
    public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
        throws IOException {
      OutputDirectory outputDirectory;
      if (outputDirectories.isEmpty()) {
        outputDirectory = outputDirectoryRoot;
      } else {
        String name = dir.getFileName().toString();
        OutputDirectory parentOutputDirectory = outputDirectories.peek();
        outputDirectory =
            parentOutputDirectory != null ? parentOutputDirectory.getChild(name) : null;
      }
      if (outputDirectory == null && linkedDirectories.contains(dir)) {
        Digest digest = (Digest) attrs.fileKey();
        build.bazel.remote.execution.v2.Digest reapiDigest = DigestUtil.toDigest(digest);
        synchronized (workerExecutedMetadata) {
          workerExecutedMetadata.addLinkedInputDirectories(root.relativize(dir).toString());
        }
        futures.add(
            transform(
                linkDirectory(dir, digest, index, workerExecutedMetadata),
                pathResult -> {
                  inputDirectories.add(reapiDigest);
                  if (pathResult.isMissed()) {
                    workerEventObserver.onCreatedLinkedDirectory();
                    fetchedBytes(sumDirectorySize(reapiDigest));
                  }
                  return null;
                },
                fetchService));
        return FileVisitResult.SKIP_SUBTREE;
      }

      FileVisitResult result = super.preVisitDirectory(dir, attrs);
      if (result == FileVisitResult.CONTINUE) {
        outputDirectories.push(outputDirectory);
      }
      return result;
    }

    @Override
    public FileVisitResult postVisitDirectory(Path dir, IOException exc) {
      // this is only called when we've continued and placed onto stack
      outputDirectories.pop();
      return super.postVisitDirectory(dir, exc);
    }

    @Override
    public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
      ListenableFuture<Void> populate;
      boolean terminate = false;
      if (attrs.isSymbolicLink()) {
        ExecSymlinkAttributes symlinkAttrs = (ExecSymlinkAttributes) attrs;
        populate = putSymlink(file, symlinkAttrs.target(), workerExecutedMetadata);
      } else if (attrs.isRegularFile()) {
        Digest digest = (Digest) attrs.fileKey();
        ExecFileAttributes fileAttrs = (ExecFileAttributes) attrs;
        // mild risk here with inputFiles missing a key that was referenced...
        populate =
            catchingPut(
                digest,
                root,
                file,
                fileAttrs.isExecutable(),
                inputFiles::add,
                workerExecutedMetadata);
      } else {
        populate = immediateFailedFuture(new IOException("unknown file type for " + file));
        terminate = true;
      }
      futures.add(populate);
      return terminate ? FileVisitResult.TERMINATE : FileVisitResult.CONTINUE;
    }
  }

  private void createInputRoot(
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      Digest inputRootDigest,
      Path execDir,
      LinkExecFileVisitor visitor,
      Consumer<Throwable> onCancelled)
      throws IOException, InterruptedException {
    Timestamp setupStart = Timestamps.now();
    if (Files.exists(execDir)) {
      Directories.remove(execDir, fileStore);
    }
    Files.createDirectories(execDir);

    ExecTree execTree = new ExecTree(directoriesIndex);
    execTree.walk(execDir, inputRootDigest, visitor);
    WorkerTimings.recordFilesystemSetup(visitor.workerExecutedMetadata, setupStart);
    Iterable<ListenableFuture<Void>> fetchedFutures = visitor.futures();
    boolean success = false;
    try {
      // REFACTOR THIS INTO A SEPARATE METHOD
      InterruptedException exception = null;
      boolean wasInterrupted = false;
      ImmutableList.Builder<Throwable> exceptions = ImmutableList.builder();
      for (ListenableFuture<Void> fetchedFuture : fetchedFutures) {
        if (exception == null) {
          try {
            fetchedFuture.get();
          } catch (CancellationException e) {
            exceptions.add(e);
          } catch (ExecutionException e) {
            // just to ensure that no other code can react to interrupt status
            exceptions.add(e.getCause());
          } catch (InterruptedException e) {
            onCancelled.accept(e);
            exception = e;
          }
        }
        wasInterrupted = Thread.interrupted() || wasInterrupted;
        if (wasInterrupted && exception == null) {
          exception = new InterruptedException();
          onCancelled.accept(exception);
        }
      }
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
        // unlikely, but worth guarding
        if (exception == null) {
          exception = new InterruptedException();
        }
      }
      if (exception != null) {
        throw exception;
      }
      checkExecErrors(execDir, exceptions.build());
      success = true;
    } finally {
      if (!success) {
        fileCache.decrementReferences(
            visitor.inputFiles(), visitor.inputDirectories(), inputRootDigest.getDigestFunction());
        Directories.remove(execDir, fileStore);
      }
    }
  }

  @Override
  public Path createExecDir(
      String operationName,
      Map<build.bazel.remote.execution.v2.Digest, Directory> directoriesIndex,
      Digest inputRootDigest,
      Command command,
      @Nullable UserPrincipal owner,
      WorkerExecutedMetadata.Builder workerExecutedMetadata)
      throws IOException, InterruptedException {
    Timestamp setupStart = Timestamps.now();
    OutputDirectory outputDirectory = createOutputDirectory(command);
    Path execDir = root().resolve(operationName);

    // output_paths should never be linked themselves, and their output path chain
    // will terminate at their parent, making them appear valid for some selections
    Set<String> ignorePaths = ImmutableSet.copyOf(command.getOutputPathsList());

    Set<Path> linkedInputDirectories =
        linkInputDirectories
            ? ImmutableSet.copyOf(
                Iterables.transform(
                    linkedDirectories(
                        directoriesIndex, DigestUtil.toDigest(inputRootDigest), ignorePaths),
                    execDir::resolve))
            : ImmutableSet.of(); // does this work on windows with / separators?
    WorkerTimings.recordFilesystemSetup(workerExecutedMetadata, setupStart);
    LinkExecFileVisitor visitor =
        new LinkExecFileVisitor(
            workerExecutedMetadata,
            execDir,
            linkedInputDirectories,
            directoriesIndex,
            outputDirectory);
    // to avoid leaking memory, every CancellableContext must have a defined lifetime, after which
    // is is guaranteed to be cancelled.
    try (CancellableContext withCancellation = Context.current().withCancellation()) {
      Context toRestore = withCancellation.attach();
      try {
        createInputRoot(
            directoriesIndex, inputRootDigest, execDir, visitor, withCancellation::cancel);
      } finally {
        withCancellation.detach(toRestore);
      }
    }

    rootInputDigestFunction.put(execDir, inputRootDigest.getDigestFunction());
    rootInputFiles.put(execDir, visitor.inputFiles());
    rootInputDirectories.put(execDir, visitor.inputDirectories());

    setupStart = Timestamps.now();
    log.log(Level.FINER, operationName + " stamping output directories");
    boolean stamped = false;
    try {
      outputDirectory.stamp(execDir);
      stamped = true;
    } finally {
      if (!stamped) {
        destroyExecDir(execDir);
      }
    }
    if (owner != null) {
      Directories.setAllOwner(execDir, owner);
    }
    WorkerTimings.recordFilesystemSetup(workerExecutedMetadata, setupStart);
    return execDir;
  }

  @Override
  public void destroyExecDir(Path execDir) throws IOException, InterruptedException {
    DigestFunction.Value digestFunction = rootInputDigestFunction.remove(execDir);
    Iterable<String> inputFiles = rootInputFiles.remove(execDir);
    Iterable<build.bazel.remote.execution.v2.Digest> inputDirectories =
        rootInputDirectories.remove(execDir);
    if (inputFiles != null || inputDirectories != null) {
      fileCache.decrementReferences(
          inputFiles == null ? ImmutableList.of() : inputFiles,
          inputDirectories == null ? ImmutableList.of() : inputDirectories,
          digestFunction);
    }
    super.destroyExecDir(execDir);
  }
}
