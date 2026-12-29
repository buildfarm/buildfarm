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

package build.buildfarm.fs.backplane;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.concurrent.TimeUnit.SECONDS;

import build.bazel.remote.execution.v2.ActionResult;
import build.bazel.remote.execution.v2.ExecuteResponse;
import build.bazel.remote.execution.v2.ExecutionStage;
import build.bazel.remote.execution.v2.Platform;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.bazel.remote.execution.v2.ToolDetails;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.common.CasIndexResults;
import build.buildfarm.common.DigestUtil.ActionKey;
import build.buildfarm.common.Watcher;
import build.buildfarm.common.function.InterruptingRunnable;
import build.buildfarm.common.io.FileStoreMover;
import build.buildfarm.v1test.BackplaneStatus;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.DispatchedOperation;
import build.buildfarm.v1test.ExecuteEntry;
import build.buildfarm.v1test.GetClientStartTimeRequest;
import build.buildfarm.v1test.GetClientStartTimeResult;
import build.buildfarm.v1test.OperationQueueStatus;
import build.buildfarm.v1test.QueueEntry;
import build.buildfarm.v1test.QueueStatus;
import build.buildfarm.v1test.ShardWorker;
import build.buildfarm.worker.resources.LocalResourceSet;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** A single worker's filesystem action cache and in-process execution queues. */
public final class FileSystemBackplane implements Backplane {
  private static final Logger log = Logger.getLogger(FileSystemBackplane.class.getName());
  private static final Pattern DIGEST_HASH = Pattern.compile("[0-9a-f]{1,128}");
  private final Path root;
  private final Path actionCache;
  private final int actionCacheExpire;
  private final int maxQueueDepth;
  private final int maxPreQueueDepth;
  private final int maxRequeueAttempts;
  private final ExecutorService notifications = Executors.newVirtualThreadPerTaskExecutor();
  private final Deque<ExecuteEntry> arrival = new ArrayDeque<>();
  private final Deque<QueueEntry> ready = new ArrayDeque<>();
  private final Map<String, QueueEntry> dispatched = new HashMap<>();
  private final Map<String, Operation> executions = new HashMap<>();
  private final Cache<String, Operation> completed;
  private final Map<String, Set<ExecutionWatch>> watches = new HashMap<>();
  private final Cache<String, Boolean> blockedActions;
  private FileChannel lockChannel;
  private FileStoreMover actionCacheMover;
  private boolean stopped = true;
  private ShardWorker worker;

  public FileSystemBackplane(
      Path root, build.buildfarm.common.config.Backplane config, int maxRequeueAttempts) {
    this.root = root;
    this.maxRequeueAttempts = maxRequeueAttempts;
    actionCache = root.resolve("action-cache");
    actionCacheExpire = config.getActionCacheExpire();
    maxQueueDepth = config.getMaxQueueDepth();
    maxPreQueueDepth = config.getMaxPreQueueDepth();
    completed =
        Caffeine.newBuilder().expireAfterWrite(config.getOperationExpire(), SECONDS).build();
    blockedActions =
        Caffeine.newBuilder().expireAfterWrite(config.getActionBlocklistExpire(), SECONDS).build();
  }

  private final class ExecutionWatch {
    private final Watcher watcher;
    private final SettableFuture<Void> result = SettableFuture.create();
    private final Executor delivery = newSequentialExecutor(notifications);

    ExecutionWatch(Watcher watcher) {
      this.watcher = watcher;
    }

    void deliver(Operation operation) {
      delivery.execute(
          () -> {
            if (result.isDone()) {
              return;
            }
            try {
              watcher.observe(operation);
              if (operation.getDone()) {
                result.set(null);
              }
            } catch (RuntimeException e) {
              result.setException(e);
            }
          });
    }
  }

  /**
   * Register a runnable for when the backplane cannot guarantee watch deliveries. This runnable may
   * throw InterruptedException
   *
   * <p>onSubscribe is called via the subscription thread, and is not called when operations are not
   * listened to
   */
  @Override
  public void setOnUnsubscribe(InterruptingRunnable onUnsubscribe) {
    // Notifications do not require a subscription outside the process.
  }

  /** Start the backplane's operation */
  @Override
  public synchronized void start(String publicClientName, Consumer<String> onWorkerRemoved)
      throws IOException {
    if (!stopped) {
      return;
    }
    Files.createDirectories(actionCache);
    FileChannel channel = FileChannel.open(root.resolve("lock"), CREATE, WRITE);
    try {
      FileLock lock = channel.tryLock();
      if (lock == null) {
        throw new IOException("Backplane is already in use: " + root);
      }
      cleanActionCache();
      actionCacheMover = FileStoreMover.probe(actionCache);
      lockChannel = channel;
      stopped = false;
    } catch (OverlappingFileLockException e) {
      channel.close();
      throw new IOException("Backplane is already in use: " + root, e);
    } catch (IOException | RuntimeException e) {
      channel.close();
      throw e;
    }
  }

  /** Stop the backplane's operation */
  @Override
  public void stop() {
    List<ExecutionWatch> pending;
    synchronized (this) {
      stopped = true;
      notifyAll();
      pending = watches.values().stream().flatMap(Set::stream).toList();
      watches.clear();
      notifications.shutdown();
      if (lockChannel != null) {
        try {
          lockChannel.close();
        } catch (IOException e) {
          log.log(Level.WARNING, "Could not close backplane lock", e);
        } finally {
          lockChannel = null;
        }
      }
    }
    for (ExecutionWatch watch : pending) {
      watch.result.setException(Status.UNAVAILABLE.withDescription("Worker stopped").asException());
    }
  }

  /** Indicates whether the backplane has been stopped */
  @Override
  public synchronized boolean isStopped() {
    return stopped;
  }

  /** Adds a worker to the set of active workers. */
  @Override
  public synchronized void addWorker(ShardWorker shardWorker) {
    worker = shardWorker;
  }

  /**
   * Removes a worker's name from the set of active workers.
   *
   * <p>Return true if the worker was removed, and false if it was not a member of the set.
   */
  @Override
  public synchronized boolean removeWorker(String workerName, String reason) {
    if (worker == null || !worker.getEndpoint().equals(workerName)) {
      return false;
    }
    worker = null;
    return true;
  }

  @Override
  public CasIndexResults reindexCas() throws IOException {
    return new CasIndexResults();
  }

  @Override
  public void deregisterWorker(String hostName) throws IOException {
    removeWorker(hostName, "deregistered");
  }

  /** Page all operations */
  @Override
  public synchronized ScanResult<Operation> scanExecutions(String cursor, int count) {
    return scan(
        cursor,
        count,
        Stream.concat(executions.values().stream(), completed.asMap().values().stream())
            .sorted(Comparator.comparing(Operation::getName))
            .toList());
  }

  @Override
  public ScanResult<Operation> scanExecutions(String toolInvocationId, String cursor, int count)
      throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  /** Page all toolInvocations */
  @Override
  public ScanResult<String> scanToolInvocations(String cursor, int count) throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  @Override
  public ScanResult<String> scanToolInvocations(
      String correlatedInvocationsId, String cursor, int count) throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  /** Page all correlatedInvocations */
  @Override
  public ScanResult<String> scanCorrelatedInvocations(String cursor, int count) throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  @Override
  public ScanResult<String> scanCorrelatedInvocations(
      String scope, String value, String cursor, int count) throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  @Override
  public ScanResult<String> scanCorrelatedInvocationIndexKeys(String cursor, int count)
      throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  @Override
  public ScanResult<String> scanCorrelatedInvocationIndexEntries(
      String cursor, int count, String keyMatch) throws IOException {
    return new ScanResult<>(SENTINEL_PAGE_TOKEN, List.of());
  }

  @Override
  public synchronized ScanResult<Map.Entry<String, QueueEntry>> scanQueuedOperations(
      String cursor, int count) {
    return scan(
        cursor,
        count,
        ready.stream()
            .map(entry -> Map.entry(entry.getExecuteEntry().getOperationName(), entry))
            .toList());
  }

  @Override
  public synchronized ScanResult<ExecuteEntry> scanPrequeuedOperations(String cursor, int count) {
    return scan(cursor, count, List.copyOf(arrival));
  }

  private static <T> ScanResult<T> scan(String cursor, int count, List<T> entries) {
    int first =
        Math.min(Integer.parseInt(cursor.isEmpty() ? SENTINEL_PAGE_TOKEN : cursor), entries.size());
    int last = first + Math.min(count, entries.size() - first);
    return new ScanResult<>(
        last == entries.size() ? SENTINEL_PAGE_TOKEN : Integer.toString(last),
        entries.subList(first, last));
  }

  /** Returns a map of the worker name and its start time for given workers. */
  @Override
  public Map<String, Long> getWorkersStartTimeInEpochSecs(Set<String> workerNames)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  /** Returns the insert time epoch in seconds for the digest. */
  @Override
  public long getDigestInsertTime(Digest blobDigest) throws IOException {
    throw new UnsupportedOperationException();
  }

  /** Returns the entry iterable of all active storage workers. */
  @Override
  public synchronized Collection<ShardWorker> getStorageWorkers() {
    return worker == null ? List.of() : List.of(worker);
  }

  private Path actionResultPath(ActionKey actionKey) throws IOException {
    Digest digest = actionKey.getDigest();
    if (!DIGEST_HASH.matcher(digest.getHash()).matches() || digest.getSize() < 0) {
      throw new IOException(
          Status.INVALID_ARGUMENT.withDescription("Invalid action digest").asException());
    }
    return actionCache.resolve(
        digest.getDigestFunction().name() + "-" + digest.getHash() + "-" + digest.getSize());
  }

  private void cleanActionCache() throws IOException {
    long oldest = System.currentTimeMillis() - SECONDS.toMillis(actionCacheExpire);
    try (DirectoryStream<Path> entries = Files.newDirectoryStream(actionCache)) {
      for (Path entry : entries) {
        if (entry.getFileName().toString().startsWith(".result-")
            || Files.getLastModifiedTime(entry).toMillis() <= oldest) {
          Files.deleteIfExists(entry);
        }
      }
    }
  }

  // TODO this is just a namespace, but kind of jank for just digest function as a string...
  /**
   * The AC stores full ActionResult objects in a hash map where the key is the digest of the action
   * result and the value is the actual ActionResult object.
   *
   * <p>Retrieves and returns an action result from the hash map.
   */
  @Override
  public synchronized ActionResult getActionResult(ActionKey actionKey) throws IOException {
    Path path = actionResultPath(actionKey);
    try {
      if (System.currentTimeMillis() - Files.getLastModifiedTime(path).toMillis()
          >= SECONDS.toMillis(actionCacheExpire)) {
        Files.deleteIfExists(path);
        return null;
      }
      try (InputStream input = Files.newInputStream(path)) {
        return ActionResult.parseFrom(input);
      }
    } catch (NoSuchFileException e) {
      return null;
    }
  }

  /**
   * The AC stores full ActionResult objects in a hash map where the key is the digest of the action
   * result and the value is the actual ActionResult object.
   *
   * <p>Remove an action result from the hash map.
   */
  @Override
  public synchronized void removeActionResult(ActionKey actionKey) throws IOException {
    Files.deleteIfExists(actionResultPath(actionKey));
  }

  /** Bulk remove action results */
  @Override
  public void removeActionResults(Iterable<ActionKey> actionKeys) throws IOException {
    for (ActionKey actionKey : actionKeys) {
      removeActionResult(actionKey);
    }
  }

  /**
   * Identify an action that should not be executed, and respond to all requests it matches with
   * failover-compatible responses.
   */
  @Override
  public void blocklistAction(String actionId) {
    blockedActions.put(actionId, true);
  }

  /**
   * The AC stores full ActionResult objects in a hash map where the key is the digest of the action
   * result and the value is the actual ActionResult object.
   *
   * <p>Stores an action result in the hash map.
   */
  @Override
  public synchronized void putActionResult(ActionKey actionKey, ActionResult actionResult)
      throws IOException {
    if (stopped) {
      throw new IOException(Status.UNAVAILABLE.withDescription("Worker stopped").asException());
    }
    Path target = actionResultPath(actionKey);
    Path temp = Files.createTempFile(actionCache, ".result-", ".tmp");
    try {
      try (OutputStream output = Files.newOutputStream(temp)) {
        actionResult.writeTo(output);
      }
      actionCacheMover.move(temp, target);
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Adds the name of a worker to the set of workers that store a blob.
   */
  @Override
  public void addBlobLocation(Digest blobDigest, String workerName) throws IOException {
    // The only CAS is local; no location index is needed.
  }

  /** Remove or add workers to a blob's location set as requested */
  @Override
  public void adjustBlobLocations(
      Digest blobDigest, Set<String> addWorkers, Set<String> removeWorkers) throws IOException {}

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Adds the name of a worker to the set of workers that store multiple blobs.
   */
  @Override
  public void addBlobsLocation(Iterable<Digest> blobDigest, String workerName) throws IOException {}

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Removes the name of a worker from the set of workers that store a blob.
   */
  @Override
  public void removeBlobLocation(Digest blobDigest, String workerName) throws IOException {}

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Removes the name of a worker from the set of workers that store multiple blobs.
   */
  @Override
  public void removeBlobsLocation(Iterable<Digest> blobDigests, String workerName)
      throws IOException {}

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Returns a random worker from the set of workers that store a blob.
   */
  @Override
  public String getBlobLocation(Digest blobDigest) throws IOException {
    throw new UnsupportedOperationException("Use the local CAS directly");
  }

  /**
   * The CAS is represented as a map where the key is the digest of the blob that is being stored
   * and the value is a set of the names of the workers where that blob is stored.
   *
   * <p>Returns the set of the names of all workers that store a blob.
   */
  @Override
  public Set<String> getBlobLocationSet(Digest blobDigest) throws IOException {
    throw new UnsupportedOperationException("Use the local CAS directly");
  }

  @Override
  public Map<Digest, Set<String>> getBlobDigestsWorkers(Iterable<Digest> blobDigests)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  /**
   * Executions are stored in a hash map where the key is the name of the execution and the value is
   * a longrunning Operation object.
   *
   * <p>Retrieves and returns an execution from the hash map.
   */
  @Override
  public synchronized Operation getExecution(String executionName) {
    Operation execution = executions.get(executionName);
    return execution != null ? execution : completed.getIfPresent(executionName);
  }

  /**
   * Operations are stored in a hash map where the key is the name of the operation and the value is
   * the actual Operation object.
   *
   * <p>Stores an operation in the hash map.
   */
  @Override
  public synchronized boolean putOperation(Operation operation, ExecutionStage.Value stage) {
    String name = operation.getName();
    if (stopped || !executions.containsKey(name)) {
      return false;
    }
    if (operation.getDone()) {
      executions.remove(name);
      completeOperation(name);
      completed.put(name, operation);
    } else {
      executions.put(name, operation);
    }
    publish(name, operation);
    return true;
  }

  @Override
  public synchronized ExecuteEntry deprequeueOperation() throws IOException, InterruptedException {
    while (!stopped && arrival.isEmpty()) {
      wait();
    }
    if (stopped) {
      throw new InterruptedException("Backplane stopped");
    }
    return arrival.removeFirst();
  }

  /**
   * The state of operations is tracked in a series of lists representing the order in which the
   * work is to be processed (queued, dispatched, and completed).
   *
   * <p>Moves an operation from the list of queued operations to the list of dispatched operations.
   */
  @Override
  public synchronized QueueEntry dispatchOperation(
      List<Platform.Property> provisions, LocalResourceSet resourceSet)
      throws IOException, InterruptedException {
    while (!stopped && ready.isEmpty()) {
      wait();
    }
    if (stopped) {
      throw new InterruptedException("Backplane stopped");
    }
    QueueEntry entry = ready.removeFirst();
    dispatched.put(entry.getExecuteEntry().getOperationName(), entry);
    return entry;
  }

  /**
   * Pushes an operation onto the head of the list of queued operations after a rejection which does
   * not require revalidation
   */
  @Override
  public synchronized void rejectOperation(QueueEntry queueEntry) {
    String name = queueEntry.getExecuteEntry().getOperationName();
    if (dispatched.remove(name, queueEntry)) {
      if (queueEntry.getRequeueAttempts() >= maxRequeueAttempts) {
        putOperation(
            failedOperation(
                executions.get(name),
                Status.UNAVAILABLE.withDescription("Local worker could not run the action")),
            ExecutionStage.Value.COMPLETED);
      } else {
        ready.addLast(
            queueEntry.toBuilder().setRequeueAttempts(queueEntry.getRequeueAttempts() + 1).build());
        notifyAll();
      }
    }
  }

  /**
   * Updates the backplane to indicate that the operation is being queued and should not be
   * considered immediately lost
   */
  @Override
  public void queueing(String operationName) throws IOException {
    // The queuer and dispatcher have the same lifetime as the backplane.
  }

  /**
   * The state of executions is tracked in a series of lists representing the order in which the
   * work is to be processed (queued, dispatched, and completed).
   *
   * <p>Updates a dispatchedExecution requeue_at and returns whether the execution is still valid.
   */
  @Override
  public synchronized boolean pollExecution(
      QueueEntry queueEntry, ExecutionStage.Value stage, long requeueAt) throws IOException {
    if (stopped || queueEntry == null) {
      return false;
    }
    if (stage == ExecutionStage.Value.QUEUED && requeueAt == 0) {
      rejectOperation(queueEntry);
    }
    return queueEntry.equals(dispatched.get(queueEntry.getExecuteEntry().getOperationName()));
  }

  /** Complete an operation */
  @Override
  public synchronized void completeOperation(String operationName) {
    dispatched.remove(operationName);
    arrival.removeIf(entry -> entry.getOperationName().equals(operationName));
    ready.removeIf(entry -> entry.getExecuteEntry().getOperationName().equals(operationName));
  }

  /** Delete an operation */
  @Override
  public synchronized void deleteOperation(String operationName) {
    Operation operation = executions.get(operationName);
    if (operation != null) {
      putOperation(failedOperation(operation, Status.CANCELLED), ExecutionStage.Value.COMPLETED);
    }
    completed.invalidate(operationName);
  }

  private static Operation failedOperation(Operation operation, Status status) {
    return operation.toBuilder()
        .setDone(true)
        .setResponse(
            Any.pack(
                ExecuteResponse.newBuilder()
                    .setStatus(
                        com.google.rpc.Status.newBuilder()
                            .setCode(status.getCode().value())
                            .setMessage(
                                status.getDescription() == null ? "" : status.getDescription()))
                    .build()))
        .build();
  }

  @Override
  public ListenableFuture<Void> watchExecution(Operation execution, Watcher watcher) {
    // Register the watcher and read the current snapshot together so updates cannot be missed.
    return execution.getDone()
        ? Backplane.super.watchExecution(execution, watcher)
        : watchExecution(execution.getName(), watcher);
  }

  @Override
  public boolean supportsExecutionPriority() {
    return false;
  }

  /** Register a watcher for an operation */
  @Override
  public synchronized ListenableFuture<Void> watchExecution(String executionName, Watcher watcher) {
    if (stopped) {
      return immediateFailedFuture(Status.UNAVAILABLE.asException());
    }
    Operation operation = getExecution(executionName);
    if (operation == null) {
      return immediateFailedFuture(Status.NOT_FOUND.asException());
    }
    ExecutionWatch watch = new ExecutionWatch(watcher);
    if (!operation.getDone()) {
      watches.computeIfAbsent(executionName, name -> new HashSet<>()).add(watch);
      watch.result.addListener(() -> removeWatch(executionName, watch), directExecutor());
    }
    watch.deliver(operation);
    return watch.result;
  }

  private synchronized void removeWatch(String name, ExecutionWatch watch) {
    Set<ExecutionWatch> observers = watches.get(name);
    if (observers != null) {
      observers.remove(watch);
      if (observers.isEmpty()) {
        watches.remove(name);
      }
    }
  }

  private void publish(String name, Operation operation) {
    Set<ExecutionWatch> observers = operation.getDone() ? watches.remove(name) : watches.get(name);
    if (observers != null) {
      observers.forEach(watch -> watch.deliver(operation));
    }
  }

  /** Page all dispatched operations */
  @Override
  public synchronized ScanResult<DispatchedOperation> scanDispatchedOperations(
      String cursor, int count) {
    return scan(
        cursor,
        count,
        dispatched.values().stream()
            .map(entry -> DispatchedOperation.newBuilder().setQueueEntry(entry).build())
            .toList());
  }

  /** Requeue a dispatched execution */
  @Override
  public void requeueDispatchedExecution(QueueEntry queueEntry) throws IOException {
    rejectOperation(queueEntry);
  }

  /**
   * @brief Acquire an execution to merge for an action
   * @details Prevent any further merges of the actionKey with executions.
   * @param actionKey The source action identifier.
   * @return An execution if the actionKey has an association, null otherwise.
   * @note Suggested return identifier: execution.
   */
  @Override
  public @Nullable Operation mergeExecution(ActionKey actionKey) throws IOException {
    return null;
  }

  /**
   * @brief Remove actionKey execution merge association.
   * @details Prevent any further merges of the actionKey with executions.
   * @param actionKey The source action identifier.
   */
  @Override
  public void unmergeExecution(ActionKey actionKey) throws IOException {
    // Execution merging is disabled for the local scheduler.
  }

  /**
   * @brief Submit an execution into the arrival queue
   * @details Interacts with executions and actions map to present an execution for processing or
   *     signal mergability.
   * @param executeEntry The submission into the arrival queue.
   * @param execution The execution object created with name key if not mergable.
   * @param ignoreMerge Whether to consider mergability.
   * @return false if ignoreMerge is false and the execution could be merged, true otherwise.
   * @note Suggested return identifier: prequeued.
   */
  @Override
  public synchronized boolean prequeue(
      ExecuteEntry executeEntry, Operation execution, boolean ignoreMerge) throws IOException {
    if (!canPrequeue()) {
      return false;
    }
    executions.put(execution.getName(), execution);
    arrival.addLast(executeEntry);
    notifyAll();
    return true;
  }

  @Override
  public synchronized void queue(QueueEntry queueEntry, Operation operation) throws IOException {
    if (putOperation(operation, ExecutionStage.Value.QUEUED)) {
      ready.addLast(queueEntry);
      notifyAll();
    }
  }

  /** Test for whether a request is blocklisted */
  @Override
  public boolean isBlocklisted(RequestMetadata requestMetadata) throws IOException {
    return blockedActions.getIfPresent(requestMetadata.getActionId()) != null;
  }

  /** Test for whether an operation may be queued */
  @Override
  public synchronized boolean canQueue() {
    return !stopped && (maxQueueDepth <= 0 || ready.size() < maxQueueDepth);
  }

  /** Test for whether an operation may be prequeued */
  @Override
  public synchronized boolean canPrequeue() {
    return !stopped && (maxPreQueueDepth <= 0 || arrival.size() < maxPreQueueDepth);
  }

  @Override
  public synchronized BackplaneStatus backplaneStatus() {
    BackplaneStatus.Builder status =
        BackplaneStatus.newBuilder()
            .setPrequeue(QueueStatus.newBuilder().setSize(arrival.size()))
            .setOperationQueue(OperationQueueStatus.newBuilder().setSize(ready.size()))
            .setDispatchedSize(dispatched.size());
    if (worker != null) {
      status
          .addWorkers(worker)
          .addActiveStorageWorkers(worker.getEndpoint())
          .addActiveExecuteWorkers(worker.getEndpoint());
    }
    return status.build();
  }

  @Override
  public Boolean propertiesEligibleForQueue(List<Platform.Property> provisions) {
    return true; // The worker checks its local provisions when acquiring a claim.
  }

  @Override
  public GetClientStartTimeResult getClientStartTime(GetClientStartTimeRequest request)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  /** Set expiry time for digests */
  @Override
  public void updateDigestsExpiry(Iterable<Digest> digests) throws IOException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void indexCorrelatedInvocationsId(
      String correlatedInvocationsId, Map<String, List<String>> indexScopeValues)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void addToolInvocationId(
      String toolInvocationId, String correlatedInvocationsId, ToolDetails toolDetails)
      throws IOException {}

  @Override
  public void incrementRequestCounters(
      String actionId, String toolInvocationId, String actionMnemonic, String targetId)
      throws IOException {}
}
