// Copyright 2025-2026 The Buildfarm Authors. All rights reserved.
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

import static build.buildfarm.common.grpc.Channels.createChannel;
import static build.buildfarm.server.services.OperationsService.LIST_OPERATIONS_MAXIMUM_PAGE_SIZE;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Iterables.filter;
import static com.google.common.collect.Iterables.transform;
import static com.google.common.collect.Maps.filterEntries;
import static com.google.common.collect.Sets.difference;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.SECONDS;

import build.bazel.remote.execution.v2.Action;
import build.bazel.remote.execution.v2.BatchReadBlobsResponse.Response;
import build.bazel.remote.execution.v2.Command;
import build.bazel.remote.execution.v2.DigestFunction;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.DirectoryNode;
import build.bazel.remote.execution.v2.ExecuteOperationMetadata;
import build.bazel.remote.execution.v2.ExecuteResponse;
import build.bazel.remote.execution.v2.ExecutionStage;
import build.bazel.remote.execution.v2.FileNode;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.instance.Instance;
import build.buildfarm.instance.stub.StubInstance;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.DispatchedOperation;
import build.buildfarm.v1test.ExecuteEntry;
import build.buildfarm.v1test.QueueEntry;
import build.buildfarm.v1test.QueuedOperationMetadata;
import build.buildfarm.v1test.Tree;
import com.google.common.collect.ImmutableList;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import com.google.protobuf.util.Durations;
import com.google.rpc.Code;
import io.grpc.ManagedChannel;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

class Diff {
  // got some FAILED_PRECONDITIONs on the first try
  private static boolean isSuccess(Operation operation) {
    try {
      ExecuteOperationMetadata metadata = executeOperationMetadata(operation.getMetadata());
      if (metadata.getStage() != ExecutionStage.Value.COMPLETED) {
        // we have found EXECUTING a day later???
        return false;
      }
      ExecuteResponse executeResponse = operation.getResponse().unpack(ExecuteResponse.class);
      return executeResponse.getStatus().getCode() == Code.OK.getNumber();
    } catch (IOException e) {
      throw new RuntimeException(
          "String of "
              + operation.getName()
              + " is ... "
              + operation.getResponse().toString()
              + " ...",
          e);
    }
  }

  private static List<Operation> getOps(Instance instance, String invocationId) throws IOException {
    String pageToken = Instance.SENTINEL_PAGE_TOKEN;
    ArrayList<Operation> operations = new ArrayList<>();
    do {
      pageToken =
          instance.listOperations(
              "executions",
              LIST_OPERATIONS_MAXIMUM_PAGE_SIZE,
              pageToken,
              "toolInvocationId=" + invocationId,
              operation -> {
                if (isSuccess(operation)) {
                  operations.add(operation);
                }
              });
      System.out.println("pageToken: " + pageToken);
    } while (!pageToken.equals(Instance.SENTINEL_PAGE_TOKEN));
    return operations;
  }

  private static Iterable<Action> getActions(
      Instance instance,
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestFunction.Value digestFunction)
      throws Exception {
    return transform(
        allBlobs(instance, digests, digestFunction),
        response -> {
          try {
            return Action.parseFrom(response.getData());
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  private static Iterable<Command> getCommands(
      Instance instance,
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestFunction.Value digestFunction)
      throws Exception {
    return transform(
        allBlobs(instance, digests, digestFunction),
        response -> {
          try {
            return Command.parseFrom(response.getData());
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  private static ExecuteOperationMetadata executeEntryMetadata(
      ExecuteEntry executeEntry, ExecutionStage.Value stage) {
    return ExecuteOperationMetadata.newBuilder()
        .setStage(stage)
        .setActionDigest(DigestUtil.toDigest(executeEntry.getActionDigest()))
        .setDigestFunction(executeEntry.getActionDigest().getDigestFunction())
        .build();
  }

  private static RequestMetadata requestMetadata(Any metadata) throws IOException {
    if (metadata.is(QueuedOperationMetadata.class)) {
      QueuedOperationMetadata queuedOperationMetadata =
          metadata.unpack(QueuedOperationMetadata.class);
      return queuedOperationMetadata.getRequestMetadata();
    }
    if (metadata.is(ExecuteEntry.class)) {
      ExecuteEntry executeEntry = metadata.unpack(ExecuteEntry.class);
      return executeEntry.getRequestMetadata();
    }
    if (metadata.is(QueueEntry.class)) {
      QueueEntry queueEntry = metadata.unpack(QueueEntry.class);
      ExecuteEntry executeEntry = queueEntry.getExecuteEntry();
      return executeEntry.getRequestMetadata();
    }
    if (metadata.is(DispatchedOperation.class)) {
      DispatchedOperation dispatchedOperation = metadata.unpack(DispatchedOperation.class);
      ExecuteEntry executeEntry = dispatchedOperation.getQueueEntry().getExecuteEntry();
      return executeEntry.getRequestMetadata();
    }
    return null;
  }

  private static ExecuteOperationMetadata executeOperationMetadata(Any metadata)
      throws IOException {
    if (metadata.is(QueuedOperationMetadata.class)) {
      QueuedOperationMetadata queuedOperationMetadata =
          metadata.unpack(QueuedOperationMetadata.class);
      return queuedOperationMetadata.getExecuteOperationMetadata();
    }
    if (metadata.is(ExecuteEntry.class)) {
      ExecuteEntry executeEntry = metadata.unpack(ExecuteEntry.class);
      return executeEntryMetadata(executeEntry, ExecutionStage.Value.UNKNOWN);
    }
    if (metadata.is(QueueEntry.class)) {
      QueueEntry queueEntry = metadata.unpack(QueueEntry.class);
      ExecuteEntry executeEntry = queueEntry.getExecuteEntry();
      return executeEntryMetadata(executeEntry, ExecutionStage.Value.QUEUED);
    }
    if (metadata.is(DispatchedOperation.class)) {
      DispatchedOperation dispatchedOperation = metadata.unpack(DispatchedOperation.class);
      ExecuteEntry executeEntry = dispatchedOperation.getQueueEntry().getExecuteEntry();
      return executeEntryMetadata(
          executeEntry, ExecutionStage.Value.QUEUED); // latest we can know about here
    }
    return metadata.unpack(ExecuteOperationMetadata.class);
  }

  private static String operationName(Operation operation) throws IOException {
    RequestMetadata metadata = requestMetadata(operation.getMetadata());
    if (metadata != null) {
      return format("%s %s", metadata.getActionMnemonic(), metadata.getTargetId());
    }
    return operation.getName();
  }

  private static Digest getActionDigest(Operation operation) throws IOException {
    ExecuteOperationMetadata metadata = executeOperationMetadata(operation.getMetadata());
    return DigestUtil.fromDigest(metadata.getActionDigest(), metadata.getDigestFunction());
  }

  private static Map<Digest, List<String>> getActionDigests(Iterable<Operation> operations)
      throws IOException {
    Map<Digest, List<String>> actionNames = new HashMap<>();
    for (Operation operation : operations) {
      Digest digest = getActionDigest(operation);
      List<String> ops = actionNames.get(digest);
      if (ops == null) {
        ops = new ArrayList<>();
        actionNames.put(digest, ops);
      }
      ops.add(operation.getName());
    }
    return actionNames;
  }

  // this goddamned function can't return an iterable of ByteStrings because concat finds
  // incompatible bounds... bullshit
  private static Iterable<Response> allBlobs(
      Instance instance,
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestFunction.Value digestFunction)
      throws Exception {
    Iterable<Response> blobs = ImmutableList.of();
    Iterator<build.bazel.remote.execution.v2.Digest> iterator = digests.iterator();
    ImmutableList.Builder<build.bazel.remote.execution.v2.Digest> builder = ImmutableList.builder();
    long size = 0;
    long count = 0;
    while (iterator.hasNext()) {
      build.bazel.remote.execution.v2.Digest digest = iterator.next();
      builder.add(digest);
      size += digest.getSizeBytes();
      count++;
      if (size > 2 * 1024 * 1024) {
        System.out.println(format("Fetching %d bytes worth of blobs in %d requests", size, count));
        // as futures with a transform later?
        blobs = concat(blobs, instance.getAllBlobsFuture(builder.build(), digestFunction).get());
        builder = ImmutableList.builder();
        count = 0;
        size = 0;
      }
    }
    if (count > 0) {
      System.out.println(
          format("Fetching %d bytes worth of blobs in %d requests, last one", size, count));
      blobs = concat(blobs, instance.getAllBlobsFuture(builder.build(), digestFunction).get());
    }
    return blobs;
  }

  private static Map<String, Action> actionIndex(
      String name,
      Instance instance,
      DigestUtil digestUtil,
      Map<Digest, String> actionDigestsNames,
      Map<String, String> names)
      throws Exception {
    /*
    ImmutableMap.Builder<String, Action> index = ImmutableMap.builder();
    if (!actionDigestsNames.isEmpty()) {
      System.out.println(format("Fetching actions: %d", actionDigestsNames.size()));
      Iterable<Action> actions = loadOrListActions(name, instance, transform(actionDigestsNames.entrySet(), entry -> DigestUtil.toDigest(entry.getKey())), digestUtil.getDigestFunction());
      System.out.println(format("Fetching commands: %d", Iterables.size(actions)));
      Iterable<Command> commands = loadOrListCommands(name, instance, transform(actions, Action::getCommandDigest), digestUtil.getDigestFunction());
      // need a zip here
      Iterator<Action> actionIter = actions.iterator();
      Iterator<Command> commandIter = commands.iterator();
      while (actionIter.hasNext() && commandIter.hasNext()) {
        Action action = actionIter.next();
        Command command = commandIter.next();

        // TODO prefer output_paths
        String output;
        if (command.getOutputFilesCount() > 0) {
          output = command.getOutputFilesList().get(0);
        } else if (command.getOutputDirectoriesCount() > 0) {
          output = command.getOutputDirectoriesList().get(0);
        } else {
          output = command.getOutputPathsList().get(0);
        }
        index.put(output, action);
        Digest digest = digestUtil.compute(action);
        if (!names.containsKey(output)) {
          names.put(output, actionDigestsNames.get(digest));
        }
      }
    }
    */
    return null; // index.build();
  }

  private static String ds(Digest digest) {
    return DigestUtil.toString(digest);
  }

  private static void diffDir(
      DigestUtil digestUtil,
      String route,
      Directory dirA,
      Directory dirB,
      Map<String, Directory> indexA,
      Map<String, Directory> indexB,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> producersA,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> producersB) {
    Iterator<FileNode> filesA = dirA.getFilesList().iterator();
    Iterator<FileNode> filesB = dirB.getFilesList().iterator();
    FileNode curFileA = null;
    FileNode curFileB = null;
    String routeA = route + "/<nonsense>";
    String routeB = route + "/<nonsense>";
    Digest digestA = null;
    Digest digestB = null;
    while (curFileA != null || curFileB != null || filesA.hasNext() || filesB.hasNext()) {
      if (curFileA == null && filesA.hasNext()) {
        curFileA = filesA.next();
        routeA = route + curFileA.getName();
        digestA = digestUtil.toDigest(curFileA.getDigest());
      }
      if (curFileB == null && filesB.hasNext()) {
        curFileB = filesB.next();
        routeB = route + curFileB.getName();
        digestB = digestUtil.toDigest(curFileB.getDigest());
      }
      int diff;
      if (curFileA != null && curFileB != null) {
        diff = curFileA.getName().compareTo(curFileB.getName());
      } else if (curFileB == null) {
        diff = -1;
      } else {
        diff = 1;
      }
      if (diff < 0) {
        // a < b
        System.out.println(format("%s (%s) Missing in B", routeA, DigestUtil.toString(digestA)));
        curFileA = null;
      } else if (diff == 0) {
        // other fields too...
        if (!digestA.equals(digestB)) {
          System.out.println(
              format(
                  "%s (%s != %s)",
                  routeA, DigestUtil.toString(digestA), DigestUtil.toString(digestB)));
          List<Operation> a = producersA.get(DigestUtil.toDigest(digestA));
          List<Operation> b = producersB.get(DigestUtil.toDigest(digestB));
          if (a != null && b != null) {
            System.out.println(
                format(
                    "  Produced by %s and %s",
                    transform(a, op -> op.getName()), transform(b, op -> op.getName())));
          }
        }
        curFileA = null;
        curFileB = null;
      } else {
        // a > b
        System.out.println(format("%s (%s) Missing in A", routeB, DigestUtil.toString(digestB)));
        curFileB = null;
      }
    }

    Iterator<DirectoryNode> dirsA = dirA.getDirectoriesList().iterator();
    Iterator<DirectoryNode> dirsB = dirB.getDirectoriesList().iterator();
    DirectoryNode curDirA = null;
    DirectoryNode curDirB = null;
    while (curDirA != null || curDirB != null || dirsA.hasNext() || dirsB.hasNext()) {
      if (curDirA == null && dirsA.hasNext()) {
        curDirA = dirsA.next();
        routeA = route + curDirA.getName() + "/";
        digestA = digestUtil.toDigest(curDirA.getDigest());
      }
      if (curDirB == null && dirsB.hasNext()) {
        curDirB = dirsB.next();
        routeB = route + curDirB.getName() + "/";
        digestB = digestUtil.toDigest(curDirB.getDigest());
      }
      int diff;
      if (curDirA != null && curDirB != null) {
        diff = curDirA.getName().compareTo(curDirB.getName());
      } else if (curDirB == null) {
        diff = -1;
      } else {
        diff = 1;
      }
      if (diff < 0) {
        // a < b
        System.out.println(format("%s (%s) Missing in B", routeA, DigestUtil.toString(digestA)));
        curDirA = null;
      } else if (diff == 0) {
        // other fields too...
        if (!digestA.equals(digestB)) {
          diffDir(
              digestUtil,
              routeA,
              indexA.get(curDirA.getDigest().getHash()),
              indexB.get(curDirB.getDigest().getHash()),
              indexA,
              indexB,
              producersA,
              producersB);
        }
        curDirA = null;
        curDirB = null;
      } else {
        // a > b
        System.out.println(format("%s (%s) Missing in A", routeB, DigestUtil.toString(digestB)));
        curDirB = null;
      }
    }
  }

  private static Tree tree(Instance instance, Digest digest) {
    Tree.Builder tree = Tree.newBuilder();
    if (!instance.getTree(digest, 1024, "", tree).isEmpty()) {
      throw new RuntimeException("tree did not complete");
    }
    return tree.build();
  }

  private static void diffInputs(
      Instance instance,
      DigestUtil digestUtil,
      Digest inA,
      Digest inB,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> producersA,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> producersB) {
    Tree treeA = tree(instance, inA);
    Tree treeB = tree(instance, inB);
    Map<String, Directory> indexA = treeA.getDirectories();
    Map<String, Directory> indexB = treeB.getDirectories();

    diffDir(
        digestUtil,
        "",
        indexA.get(inA.getHash()),
        indexB.get(inB.getHash()),
        indexA,
        indexB,
        producersA,
        producersB);
  }

  private static void diffAction(
      Instance instance,
      DigestUtil digestUtil,
      String name,
      Action a,
      Action b,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> productsA,
      Map<build.bazel.remote.execution.v2.Digest, List<Operation>> productsB) {
    Digest digestA = digestUtil.compute(a);
    Digest digestB = digestUtil.compute(b);

    Digest cmdDigestA = digestUtil.toDigest(a.getCommandDigest());
    Digest cmdDigestB = digestUtil.toDigest(b.getCommandDigest());
    if (!cmdDigestA.equals(cmdDigestB)) {
      System.out.println(
          format(
              "%s %s:Command %s != %s:Command %s",
              name, ds(digestA), ds(cmdDigestA), ds(digestB), ds(cmdDigestB)));
    }
    Digest inDigestA = digestUtil.toDigest(a.getInputRootDigest());
    Digest inDigestB = digestUtil.toDigest(b.getInputRootDigest());
    if (!inDigestA.equals(inDigestB)) {
      System.out.println(
          format(
              "%s %s:Input %s != %s:Input %s",
              name, ds(digestA), ds(inDigestA), ds(digestB), ds(inDigestB)));
      diffInputs(instance, digestUtil, inDigestA, inDigestB, productsA, productsB);
    }
  }

  private static Map<Digest, Action> loadOrListActions(
      String name,
      Instance instance,
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestUtil digestUtil)
      throws Exception {
    Map<Digest, Action> digestActions = new HashMap<>();
    Path path = Paths.get(name + ".actions");
    if (Files.exists(path)) {
      try (InputStream in = Files.newInputStream(path)) {
        Action action;
        while ((action = Action.parseDelimitedFrom(in)) != null) {
          digestActions.put(digestUtil.compute(action), action);
        }
      }
      return digestActions;
    }
    Iterable<Action> actions = getActions(instance, digests, digestUtil.getDigestFunction());
    try (OutputStream out = Files.newOutputStream(path)) {
      for (Action action : actions) {
        action.writeDelimitedTo(out);
        digestActions.put(digestUtil.compute(action), action);
      }
    }
    return digestActions;
  }

  private static Map<Digest, Command> loadOrListCommands(
      String name,
      Instance instance,
      Iterable<build.bazel.remote.execution.v2.Digest> digests,
      DigestUtil digestUtil)
      throws Exception {
    Map<Digest, Command> digestCommands = new HashMap<>();
    Path path = Paths.get(name + ".commands");
    if (Files.exists(path)) {
      try (InputStream in = Files.newInputStream(path)) {
        Command command;
        while ((command = Command.parseDelimitedFrom(in)) != null) {
          digestCommands.put(digestUtil.compute(command), command);
        }
      }
      return digestCommands;
    }
    Iterable<Command> commands = getCommands(instance, digests, digestUtil.getDigestFunction());
    try (OutputStream out = Files.newOutputStream(path)) {
      for (Command command : commands) {
        if (digestCommands.put(digestUtil.compute(command), command) == null) {
          command.writeDelimitedTo(out);
        }
      }
    }
    return digestCommands;
  }

  private static List<Operation> loadOrListOps(Instance instance, String invocationId)
      throws IOException {
    Path path = Paths.get(invocationId + ".operations");
    if (Files.exists(path)) {
      ImmutableList.Builder<Operation> ops = ImmutableList.builder();
      try (InputStream in = Files.newInputStream(path)) {
        Operation operation;
        while ((operation = Operation.parseDelimitedFrom(in)) != null) {
          ops.add(operation);
        }
      }
      return ops.build();
    }
    List<Operation> ops = getOps(instance, invocationId);
    try (OutputStream out = Files.newOutputStream(path)) {
      for (Operation operation : ops) {
        operation.writeDelimitedTo(out);
      }
    }
    return ops;
  }

  private static Iterable<String> getProducts(Operation operation) throws IOException {
    ExecuteResponse executeResponse = operation.getResponse().unpack(ExecuteResponse.class);
    return transform(
        executeResponse.getResult().getOutputFilesList(), outputFile -> outputFile.getPath());
  }

  private static Iterable<build.bazel.remote.execution.v2.Digest> getDigestProducts(
      Operation operation) throws IOException {
    ExecuteResponse executeResponse = operation.getResponse().unpack(ExecuteResponse.class);
    return transform(
        executeResponse.getResult().getOutputFilesList(), outputFile -> outputFile.getDigest());
  }

  private static Map<String, Operation> getProducers(Iterable<Operation> operations)
      throws IOException {
    Map<String, Operation> producers = new HashMap<>();
    for (Operation operation : operations) {
      for (String product : getProducts(operation)) {
        // ignore duplicates
        producers.put(product, operation);
      }
    }
    return producers;
  }

  private static boolean treeContains(
      Instance instance, Digest inputRootDigest, build.bazel.remote.execution.v2.Digest needle) {
    Tree haystack = tree(instance, inputRootDigest);
    Map<String, Directory> index = haystack.getDirectoriesMap();

    // sucks that we can't use ExecTree for this - matching the digest into the dir membership will
    // be a pain
    Queue<Directory> directories = new LinkedList<>();
    directories.add(index.get(inputRootDigest.getHash()));
    while (!directories.isEmpty()) {
      Directory directory = directories.remove();
      for (FileNode fileNode : directory.getFilesList()) {
        if (fileNode.getDigest().equals(needle)) {
          return true;
        }
      }
      // add all directory children to directories
      for (DirectoryNode dirNode : directory.getDirectoriesList()) {
        directories.add(index.get(dirNode.getDigest().getHash()));
      }
    }
    return false;
  }

  private static Map<build.bazel.remote.execution.v2.Digest, List<Operation>> getDigestProducers(
      Instance instance, Iterable<Operation> operations, DigestFunction.Value digestFunction)
      throws Exception {
    Map<build.bazel.remote.execution.v2.Digest, List<Operation>> producers = new HashMap<>();
    for (Operation operation : operations) {
      for (build.bazel.remote.execution.v2.Digest digest : getDigestProducts(operation)) {
        // duplicates are more possible here
        // this is crap, since we could have _lots_ of operations doing things together. Reduce
        // these later when we actually have collisions
        List<Operation> matches = producers.get(digest);
        if (matches == null) {
          matches = new ArrayList<>();
          producers.put(digest, matches);
        }
        matches.add(operation);
        /*
        if (producers.containsKey(digest)) {
          System.out.println(format("Duplicate output %s, looking to find %s in inputs", operation.getName(), producers.get(digest).getName()));
          if (operation != null) {
            throw new RuntimeException("resistance");
          }
          // this is gross, but we can avoid digests where the digest appears in the input tree
          // wont cover something that is output -> archive -> input -> output
          // avoid overwriting if _we_ have this digest as our input
          ExecuteOperationMetadata metadata = executeOperationMetadata(operation.getMetadata());
          build.bazel.remote.execution.v2.Digest actionDigest = metadata.getActionDigest();
          Action action = getOnlyElement(getActions(instance, ImmutableList.of(actionDigest), digestFunction));
          if (treeContains(instance, DigestUtil.fromDigest(action.getInputRootDigest(), digestFunction), digest)) {
            operation = producers.get(digest);
          }
        }
        producers.put(digest, operation);
        */
      }
    }
    return producers;
  }

  private record ConfigurationDigest(String configurationId, Digest digest) {}

  private static void diff(Instance instance, String invocationIdA, String invocationIdB)
      throws Exception {
    List<Operation> opsA = loadOrListOps(instance, invocationIdA);
    if (opsA.isEmpty()) {
      return;
    }

    DigestFunction.Value digestFunction =
        executeOperationMetadata(opsA.get(0).getMetadata()).getDigestFunction();
    DigestUtil digestUtil = new DigestUtil(HashFunction.get(digestFunction));

    Map<String, Operation> nameOpsA = new HashMap<>();
    for (Operation op : opsA) {
      nameOpsA.put(op.getName(), op);
    }

    List<Operation> opsB = loadOrListOps(instance, invocationIdB);
    Map<String, Operation> nameOpsB = new HashMap<>();
    for (Operation op : opsB) {
      nameOpsB.put(op.getName(), op);
    }

    if (opsA.size() != opsB.size()) {
      System.out.println(format("Operation Count %d != %d", opsA.size(), opsB.size()));
    } else {
      System.out.println(format("Operations: %d", opsA.size()));
    }

    if (!opsB.isEmpty()) {
      DigestFunction.Value digestFunctionB =
          executeOperationMetadata(opsB.get(0).getMetadata()).getDigestFunction();
      if (!digestFunction.equals(digestFunctionB)) {
        System.err.println(
            format(
                "DigestFunction does not match between invocations: %s != %s",
                digestFunction.name(), digestFunctionB.name()));
        return;
      }
    }

    // we need to also find actions with the same alignment that have different digest outputs
    // these could be indexed by digest, or filename, or something

    // this is the set of actions for a and the set of actions for b, regardless of appearances
    Map<Digest, List<String>> actionsA = getActionDigests(opsA);
    Map<Digest, List<String>> actionsB = getActionDigests(opsB);

    // that will produce N operations a >= len(actionsA)

    Set<Digest> filteredA = difference(actionsA.keySet(), actionsB.keySet());
    Map<Digest, List<String>> differencesAB =
        filterEntries(actionsA, entry -> filteredA.contains(entry.getKey()));
    Set<Digest> filteredB = difference(actionsB.keySet(), actionsA.keySet());
    Map<Digest, List<String>> differencesBA =
        filterEntries(actionsB, entry -> filteredB.contains(entry.getKey()));

    boolean symmetric = false;
    if (differencesAB.size() != differencesBA.size()) {
      System.out.println(
          format(
              "Asymmetric action differences A -> B: %d != B -> A: %d",
              differencesAB.size(), differencesBA.size()));
    } else {
      System.out.println(
          format(
              "Symmetric action differences A -> B: %d == B -> A: %d",
              differencesAB.size(), differencesBA.size()));
      symmetric = true;
    }

    // Asymmetric action differences A -> B: 17738 != B -> A: 17772

    /*
    boolean singular = false;
    if (symmetric) {
      singular = !any(differencesAB.values(), ops -> { return ops.size() > 1; });
      if (!singular) {
        System.out.println("Some symmetric action differences are plural");
        for (List<String> ops : differencesAB.values()) {
          if (ops.size() > 1) {
            System.out.println(format("Example: %s", ops.get(0)));
          }
        }
      }
    }
    */

    String abName = format("%s-%s", invocationIdA, invocationIdB);
    Map<Digest, Action> actionsAB =
        loadOrListActions(
            abName,
            instance,
            transform(differencesAB.entrySet(), entry -> DigestUtil.toDigest(entry.getKey())),
            digestUtil);
    Map<Digest, Command> commandsAB =
        loadOrListCommands(
            abName, instance, transform(actionsAB.values(), Action::getCommandDigest), digestUtil);

    String baName = format("%s-%s", invocationIdB, invocationIdA);
    Map<Digest, Action> actionsBA =
        loadOrListActions(
            baName,
            instance,
            transform(differencesBA.entrySet(), entry -> DigestUtil.toDigest(entry.getKey())),
            digestUtil);
    Map<Digest, Command> commandsBA =
        loadOrListCommands(
            baName, instance, transform(actionsBA.values(), Action::getCommandDigest), digestUtil);

    // want to reduce this by all of the operations that we can successfully associate between a/b
    Map<ConfigurationDigest, Operation> commandFilteredOpsA = new HashMap<>();
    for (Operation op :
        filter(
            opsA,
            op -> {
              try {
                return filteredA.contains(getActionDigest(op));
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            })) {
      Digest commandDigest =
          digestUtil.toDigest(actionsAB.get(getActionDigest(op)).getCommandDigest());
      ConfigurationDigest confDigest =
          new ConfigurationDigest(
              requestMetadata(op.getMetadata()).getConfigurationId(), commandDigest);
      if (commandFilteredOpsA.containsKey(confDigest)) {
        throw new RuntimeException(
            format(
                "Collision command digest A: %s, %s, %s",
                DigestUtil.toString(commandDigest),
                op.getName(),
                commandFilteredOpsA.get(confDigest).getName()));
      }
      commandFilteredOpsA.put(confDigest, op);
    }
    Map<ConfigurationDigest, Operation> commandFilteredOpsB = new HashMap<>();
    for (Operation op :
        filter(
            opsB,
            op -> {
              try {
                return filteredB.contains(getActionDigest(op));
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            })) {
      Digest commandDigest =
          digestUtil.toDigest(actionsBA.get(getActionDigest(op)).getCommandDigest());
      ConfigurationDigest confDigest =
          new ConfigurationDigest(
              requestMetadata(op.getMetadata()).getConfigurationId(), commandDigest);
      if (commandFilteredOpsB.containsKey(confDigest)) {
        throw new RuntimeException(
            format(
                "Collision command digest B: %s, %s, %s",
                DigestUtil.toString(commandDigest),
                op.getName(),
                commandFilteredOpsB.get(confDigest).getName()));
      }
      commandFilteredOpsB.put(confDigest, op);
    }

    // find things in commandFilteredOpsA not in B
    int alignedA = 0;
    for (Map.Entry<ConfigurationDigest, Operation> entry : commandFilteredOpsA.entrySet()) {
      if (commandFilteredOpsB.containsKey(entry.getKey())) {
        alignedA++;
      } else {
        differencesAB.remove(getActionDigest(entry.getValue()));
        System.out.println(
            format(
                "NO ALIGNMENT A -> B FOR %s (%s)",
                operationName(entry.getValue()), entry.getValue().getName()));
      }
    }
    int alignedB = 0;
    for (Map.Entry<ConfigurationDigest, Operation> entry : commandFilteredOpsB.entrySet()) {
      if (commandFilteredOpsA.containsKey(entry.getKey())) {
        alignedB++;
      } else {
        differencesBA.remove(getActionDigest(entry.getValue()));
        System.out.println("NO ALIGNMENT B -> A FOR " + operationName(entry.getValue()));
      }
    }

    System.out.println(format("Alignment: A -> B %d/%d", alignedA, commandFilteredOpsA.size()));
    System.out.println(format("Alignment: B -> A %d/%d", alignedB, commandFilteredOpsB.size()));

    /*
    // symmetric and singluar - we can use only one side and produce a perfect map of inputs -> outputs
    if (!singular) {
      System.out.println("Unsupported comparison mode - !symmetric or !singular");
      return;
    }

    if (singular) {
      return;
    }
    */

    Map<build.bazel.remote.execution.v2.Digest, List<Operation>> productsA =
        getDigestProducers(instance, opsA, digestFunction);
    Map<build.bazel.remote.execution.v2.Digest, List<Operation>> productsB =
        getDigestProducers(instance, opsB, digestFunction);
    Map<String, Operation> producersB = getProducers(opsB);

    // align the N operations, now symmetric, and singular, by their outputs
    for (Map.Entry<Digest, List<String>> entry : differencesAB.entrySet()) {
      String name = entry.getValue().get(0);
      Digest actionDigestA = entry.getKey();

      Operation a = nameOpsA.get(name);
      Operation b = null;
      for (String product : getProducts(a)) {
        b = producersB.get(product);
        if (b != null) {
          break;
        }
      }
      if (b == null) {
        System.out.println(format("No match for products in A: %s to B", name));
        continue;
      }
      Digest actionDigestB = getActionDigest(b);
      if (actionDigestB == null) {
        System.out.println(format("Could not get actionDigest for %s", b.getName()));
        continue;
      }

      System.out.println(format("Comparing %s to %s", name, b.getName()));
      // actions are already a given difference, commands are presumed to be the same, verify the
      // input difference
      // highlight the input difference
      Action actionB = actionsBA.get(actionDigestB);
      if (actionB == null) {
        System.out.println(
            format("Could not get action from B for %s", DigestUtil.toString(actionDigestB)));
        continue;
      }
      diffAction(
          instance,
          digestUtil,
          operationName(a),
          actionsAB.get(actionDigestA),
          actionB,
          productsA,
          productsB);
      /*
      producersA,
      producersB);
      */
    }

    /*
    Map<String, String> names = new HashMap<>();
    Map<String, Action> outputToActionAB = actionIndex(format("%s-%s", invocationIdA, invocationIdB), instance, digestUtil, differencesAB, names);
    Map<String, Action> outputToActionBA = actionIndex(format("%s-%s", invocationIdB, invocationIdB), instance, digestUtil, differencesBA, names);
    Set<String> remainingBAOutputs = new HashSet<>(outputToActionBA.keySet());

    System.out.println("Locating differences");
    // align the AB/BA differences with actions on either side
    for (Map.Entry<String, Action> entry : outputToActionAB.entrySet()) {
      String output = entry.getKey();
      if (outputToActionBA.containsKey(output)) {
        // might be redundant to point to the map and fetch out of it
        diffAction(
            instance,
            digestUtil,
            names.get(output),
            entry.getValue(),
            outputToActionBA.get(output),
            producersA,
            producersB);
        remainingBAOutputs.remove(output);
      } else {
        System.out.println(
            format("No alignment for action A -> B: %s with %s", names.get(output), output));
      }
    }

    for (String output : remainingBAOutputs) {
      System.out.println(
          format("No alignment for action B -> A: %s with %s", names.get(output), output));
    }
    */
  }

  private static void usage() {
    System.err.println("Usage: bf-diff <host> <instance> <invocation-A> <invocation-B>");
    System.err.println("Compute difference between collected action executions");
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 4) {
      usage();
      System.exit(1);
    }

    String host = args[0];
    String instanceName = args[1];
    String invocationIdA = args[2];
    String invocationIdB = args[3];

    ManagedChannel channel = createChannel(host);
    Instance instance = new StubInstance(instanceName, "bf-diff", channel, Durations.fromHours(10));
    try {
      diff(instance, invocationIdA, invocationIdB);
    } finally {
      instance.stop();
      channel.shutdown();
      channel.awaitTermination(1, SECONDS);
    }
  }
}
