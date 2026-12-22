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

package build.buildfarm.shard.backplane;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import build.bazel.remote.execution.v2.ExecutionStage;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.config.BuildfarmConfigs;
import build.buildfarm.common.config.Queue;
import build.buildfarm.common.redis.BalancedRedisQueue;
import build.buildfarm.common.redis.BalancedRedisQueue.BalancedQueueEntry;
import build.buildfarm.common.redis.Cluster;
import build.buildfarm.common.redis.ClusterPipeline;
import build.buildfarm.common.redis.RedisClient;
import build.buildfarm.common.redis.RedisHashMap;
import build.buildfarm.common.redis.RedisMap;
import build.buildfarm.common.redis.Unified;
import build.buildfarm.shard.backplane.ExecutionQueue.ExecutionQueueEntry;
import build.buildfarm.shard.codec.ShardCodec;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.DispatchedOperation;
import build.buildfarm.v1test.DispatchedOperationsStatus;
import build.buildfarm.v1test.ExecuteEntry;
import build.buildfarm.v1test.LabeledCount;
import build.buildfarm.v1test.OperationChange;
import build.buildfarm.v1test.OperationQueueStatus;
import build.buildfarm.v1test.QueueEntry;
import build.buildfarm.v1test.QueueStatus;
import build.buildfarm.v1test.ShardWorker;
import build.buildfarm.v1test.WorkerChange;
import build.buildfarm.worker.resources.LocalResourceSet;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.longrunning.Operation;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.time.Instant;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import redis.clients.jedis.AbstractPipeline;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisConnectionException;

@RunWith(JUnit4.class)
public class RedisShardBackplaneTest {
  private BuildfarmConfigs configs = BuildfarmConfigs.getInstance();

  @Mock Supplier<UnifiedJedis> mockJedisClusterFactory;

  @Before
  public void setUp() throws IOException {
    configs.getBackplane().setOperationExpire(10);
    configs.getBackplane().setQueues(new Queue[] {});
    MockitoAnnotations.initMocks(this);
  }

  public RedisShardBackplane createBackplane(String name) {
    return new RedisShardBackplane(
        name,
        /* subscribeToBackplane= */ false,
        /* runFailsafeOperation= */ false,
        o -> o,
        ShardCodec.DEFAULT_CODEC,
        mockJedisClusterFactory);
  }

  @Test
  public void workersWithInvalidProtobufAreRemoved() throws IOException {
    ShardWorker worker = ShardWorker.newBuilder().setEndpoint("foo").build();
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hgetAll(configs.getBackplane().getWorkersHashName() + "_storage"))
        .thenReturn(
            ImmutableMap.of(worker.getEndpoint(), ShardCodec.DEFAULT_CODEC.worker().print(worker)));
    when(jedis.hdel(configs.getBackplane().getWorkersHashName() + "_storage", worker.getEndpoint()))
        .thenReturn(1L);
    RedisShardBackplane backplane = createBackplane("invalid-protobuf-worker-removed-test");
    backplane.start("startTime/test:0000", name -> {});
    assertThat(backplane.getStorageWorkers()).isEmpty();
    verify(jedis, times(1))
        .hdel(configs.getBackplane().getWorkersHashName() + "_storage", worker.getEndpoint());
    ArgumentCaptor<String> changeCaptor = ArgumentCaptor.forClass(String.class);
    verify(jedis, times(1))
        .publish(eq(configs.getBackplane().getWorkerChannel()), changeCaptor.capture());
    String json = changeCaptor.getValue();
    WorkerChange workerChange = ShardCodec.DEFAULT_CODEC.workerChange().parse(json).value();
    assertThat(workerChange.getName()).isEqualTo(worker.getEndpoint());
    assertThat(workerChange.getTypeCase()).isEqualTo(WorkerChange.TypeCase.REMOVE);
  }

  OperationChange verifyChangePublished(String channel, UnifiedJedis jedis) throws IOException {
    ArgumentCaptor<String> changeCaptor = ArgumentCaptor.forClass(String.class);
    verify(jedis, times(1)).publish(eq(channel), changeCaptor.capture());
    return ShardCodec.DEFAULT_CODEC.operationChange().parse(changeCaptor.getValue()).value();
  }

  OperationChange verifyChangePublished(String channel, AbstractPipeline pipeline)
      throws IOException {
    ArgumentCaptor<String> changeCaptor = ArgumentCaptor.forClass(String.class);
    verify(pipeline, times(1)).publish(eq(channel), changeCaptor.capture());
    return ShardCodec.DEFAULT_CODEC.operationChange().parse(changeCaptor.getValue()).value();
  }

  String operationName(String name) {
    return "Operation:" + name;
  }

  private static DispatchedOperation dispatchedOperation(
      String operationName, String provisionQueueName, long requeueAt) {
    return DispatchedOperation.newBuilder()
        .setQueueEntry(
            QueueEntry.newBuilder()
                .setExecuteEntry(ExecuteEntry.newBuilder().setOperationName(operationName).build())
                .build())
        .setRequeueAt(requeueAt)
        .setProvisionQueueName(provisionQueueName)
        .build();
  }

  private static Map<String, Long> dispatchedQueueCounts(DispatchedOperationsStatus status) {
    return status.getFromQueuesList().stream()
        .collect(Collectors.toMap(LabeledCount::getName, LabeledCount::getSize));
  }

  @Test
  public void dispatchedOperationsStatusAttributesArmAndX86WithoutCrossAttribution() {
    DispatchedOperation arm = dispatchedOperation("arm", "{}arm_priority", 100);
    DispatchedOperation x86 = dispatchedOperation("x86", "{}x86_priority", 100);

    DispatchedOperationsStatus status =
        RedisShardBackplane.dispatchedOperationsStatus(ImmutableMap.of("arm", arm, "x86", x86));

    assertThat(status.getSize()).isEqualTo(2);
    assertThat(dispatchedQueueCounts(status))
        .containsExactly("{}arm_priority", 1L, "{}x86_priority", 1L);
  }

  @Test
  public void dispatchedOperationsStatusCountsMultipleSimultaneousOperations() {
    DispatchedOperation armOne = dispatchedOperation("arm-one", "{}arm_priority", 100);
    DispatchedOperation armTwo = dispatchedOperation("arm-two", "{}arm_priority", 100);

    DispatchedOperationsStatus status =
        RedisShardBackplane.dispatchedOperationsStatus(
            ImmutableMap.of("arm-one", armOne, "arm-two", armTwo));

    assertThat(status.getSize()).isEqualTo(2);
    assertThat(dispatchedQueueCounts(status)).containsExactly("{}arm_priority", 2L);
  }

  @Test
  public void pollExecutionRefreshesDispatchedRecordWithoutRemovingIt() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    RedisShardBackplane backplane = createBackplane("poll-execution-refresh-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    DispatchedOperation existing = dispatchedOperation("arm", "{}arm_priority", 100);
    QueueEntry queueEntry = existing.getQueueEntry();
    DispatchedOperation refreshed =
        existing.toBuilder().setQueueEntry(queueEntry).setRequeueAt(200).build();
    when(state.dispatchedExecutions.get(jedis, "arm")).thenReturn(existing);
    when(state.dispatchedExecutions.insert(jedis, "arm", refreshed)).thenReturn(false);

    assertThat(backplane.pollExecution(queueEntry, ExecutionStage.Value.EXECUTING, 200)).isTrue();

    verify(state.dispatchedExecutions).get(jedis, "arm");
    verify(state.dispatchedExecutions).insert(jedis, "arm", refreshed);
    verifyNoMoreInteractions(state.dispatchedExecutions);
  }

  @Test
  public void pollExecutionDoesNotRecreateCompletedOperation() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    RedisShardBackplane backplane = createBackplane("poll-completed-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});

    assertThat(
            backplane.pollExecution(
                dispatchedOperation("completed", "", 0).getQueueEntry(),
                ExecutionStage.Value.EXECUTING,
                200))
        .isFalse();

    verify(state.dispatchedExecutions).get(jedis, "completed");
    verifyNoMoreInteractions(state.dispatchedExecutions);
  }

  @Test
  public void pollExecutionRemovesRecordRecreatedAfterConcurrentCompletion() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    RedisShardBackplane backplane = createBackplane("poll-completion-race-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    DispatchedOperation existing = dispatchedOperation("op", "{}queue", 100);
    DispatchedOperation refreshed = existing.toBuilder().setRequeueAt(200).build();
    when(state.dispatchedExecutions.get(jedis, "op")).thenReturn(existing);
    when(state.dispatchedExecutions.insert(jedis, "op", refreshed)).thenReturn(true);

    assertThat(
            backplane.pollExecution(existing.getQueueEntry(), ExecutionStage.Value.EXECUTING, 200))
        .isFalse();

    verify(state.dispatchedExecutions).get(jedis, "op");
    verify(state.dispatchedExecutions).insert(jedis, "op", refreshed);
    verify(state.dispatchedExecutions).remove(jedis, "op");
    verifyNoMoreInteractions(state.dispatchedExecutions);
  }

  @Test
  public void pollExecutionPreservesQueueThroughRedisSerialization() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions =
        new RedisHashMap<>("dispatched", ShardCodec.DEFAULT_CODEC.dispatchedExecution());
    RedisShardBackplane backplane = createBackplane("poll-serialized-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    DispatchedOperation existing = dispatchedOperation("op", "{}queue", 100);
    when(jedis.hget("dispatched", "op"))
        .thenReturn(ShardCodec.DEFAULT_CODEC.dispatchedExecution().print(existing));
    when(jedis.hset(eq("dispatched"), eq("op"), anyString())).thenReturn(0L);

    assertThat(
            backplane.pollExecution(existing.getQueueEntry(), ExecutionStage.Value.EXECUTING, 200))
        .isTrue();

    ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
    verify(jedis).hset(eq("dispatched"), eq("op"), value.capture());
    DispatchedOperation refreshed =
        ShardCodec.DEFAULT_CODEC.dispatchedExecution().parse(value.getValue()).value();
    assertThat(refreshed.getProvisionQueueName()).isEqualTo("{}queue");
    assertThat(refreshed.getRequeueAt()).isEqualTo(200);
  }

  @Test
  public void pollExecutionCanRefreshLegacyRecordWithoutQueueName() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions =
        new RedisHashMap<>("dispatched", ShardCodec.DEFAULT_CODEC.dispatchedExecution());
    RedisShardBackplane backplane = createBackplane("poll-legacy-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    DispatchedOperation existing = dispatchedOperation("op", "", 100);
    when(jedis.hget("dispatched", "op"))
        .thenReturn(ShardCodec.DEFAULT_CODEC.dispatchedExecution().print(existing));
    when(jedis.hset(eq("dispatched"), eq("op"), anyString())).thenReturn(0L);

    assertThat(
            backplane.pollExecution(existing.getQueueEntry(), ExecutionStage.Value.EXECUTING, 200))
        .isTrue();

    ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
    verify(jedis).hset(eq("dispatched"), eq("op"), value.capture());
    DispatchedOperation refreshed =
        ShardCodec.DEFAULT_CODEC.dispatchedExecution().parse(value.getValue()).value();
    assertThat(refreshed.getProvisionQueueName()).isEmpty();
    assertThat(refreshed.getRequeueAt()).isEqualTo(200);
  }

  @Test
  public void dispatchedOperationsStatusRetainsUnmatchedOperationOnlyInTotal() {
    DispatchedOperation arm = dispatchedOperation("arm", "{}arm_priority", 100);
    DispatchedOperation unmatched = dispatchedOperation("unmatched", "", 100);

    DispatchedOperationsStatus status =
        RedisShardBackplane.dispatchedOperationsStatus(
            ImmutableMap.of("arm", arm, "unmatched", unmatched));

    assertThat(status.getSize()).isEqualTo(2);
    assertThat(dispatchedQueueCounts(status)).containsExactly("{}arm_priority", 1L);
  }

  @Test
  public void backplaneStatusReportsCanonicalDispatchedQueuesAndLegacyTotal() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class, withSettings().extraInterfaces(Unified.class));
    AbstractPipeline pipeline = mock(AbstractPipeline.class);
    when(((Unified) jedis).pipelined(any(Executor.class))).thenReturn(pipeline);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.executeWorkers = mock(RedisHashMap.class);
    state.storageWorkers = mock(RedisHashMap.class);
    state.dispatchedExecutions = mock(RedisHashMap.class);
    state.prequeue = mock(BalancedRedisQueue.class);
    state.executionQueue = spy(new ExecutionQueue(ImmutableList.of()));
    when(state.executeWorkers.asMap(jedis)).thenReturn(ImmutableMap.of());
    when(state.storageWorkers.asMap(jedis)).thenReturn(ImmutableMap.of());
    DispatchedOperation arm = dispatchedOperation("arm", "{}arm_priority", 100);
    DispatchedOperation x86 = dispatchedOperation("x86", "{}x86_priority", 100);
    DispatchedOperation unmatched = dispatchedOperation("unmatched", "", 100);
    when(state.dispatchedExecutions.asMap(jedis))
        .thenReturn(ImmutableMap.of("arm", arm, "x86", x86, "unmatched", unmatched));
    when(state.prequeue.status(pipeline))
        .thenReturn(() -> QueueStatus.newBuilder().setSize(0).build());
    doReturn(
            (Supplier<OperationQueueStatus>)
                () ->
                    OperationQueueStatus.newBuilder()
                        .addProvisions(QueueStatus.newBuilder().setName("{}arm_priority").build())
                        .addProvisions(QueueStatus.newBuilder().setName("{}x86_priority").build())
                        .build())
        .when(state.executionQueue)
        .status(pipeline);
    RedisShardBackplane backplane = createBackplane("dispatched-status-contract-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});

    build.buildfarm.v1test.BackplaneStatus status = backplane.backplaneStatus();

    assertThat(status.getDispatchedSize()).isEqualTo(3);
    assertThat(status.getDispatchedOperations().getSize()).isEqualTo(3);
    assertThat(dispatchedQueueCounts(status.getDispatchedOperations()))
        .containsExactly("{}arm_priority", 1L, "{}x86_priority", 1L);
  }

  @Test
  public void prequeueUpdatesOperationPrequeuesAndPublishes() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.executions = mock(Executions.class);
    state.prequeue = mock(BalancedRedisQueue.class);
    RedisShardBackplane backplane = createBackplane("prequeue-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    DigestUtil digestUtil = new DigestUtil(HashFunction.SHA256);
    ByteString content = ByteString.copyFromUtf8("Action");
    Digest actionDigest = digestUtil.compute(content);

    final String opName = "op";
    ExecuteEntry executeEntry =
        ExecuteEntry.newBuilder().setActionDigest(actionDigest).setOperationName(opName).build();
    Operation op = Operation.newBuilder().setName(opName).build();
    when(state.executions.create(
            eq(jedis), eq(DigestUtil.asActionKey(actionDigest).toString()), eq(opName), eq(op)))
        .thenReturn(true);

    assertThat(backplane.prequeue(executeEntry, op, /* ignoreMerge= */ false)).isTrue();

    verify(state.executions, times(1))
        .create(eq(jedis), eq(DigestUtil.asActionKey(actionDigest).toString()), eq(opName), eq(op));
    verifyNoMoreInteractions(state.executions);
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), jedis);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
  }

  @Test
  public void queuingPublishes() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("requeue-operation-test");
    backplane.start("startTime/test:0000", name -> {});
    final String opName = "op";
    backplane.queueing(opName);

    verify(mockJedisClusterFactory, times(1)).get();
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), jedis);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
  }

  @Test
  public void requeueDispatchedExecutionQueuesAndPublishes() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    state.executionQueue = mock(ExecutionQueue.class);
    RedisShardBackplane backplane = createBackplane("requeue-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    final String opName = "op";
    QueueEntry queueEntry =
        QueueEntry.newBuilder()
            .setExecuteEntry(ExecuteEntry.newBuilder().setOperationName(opName).build())
            .build();
    backplane.requeueDispatchedExecution(queueEntry);

    verify(state.dispatchedExecutions, times(1)).remove(jedis, opName);
    verifyNoMoreInteractions(state.dispatchedExecutions);
    verify(state.executionQueue, times(1))
        .push(
            jedis,
            queueEntry.getPlatform().getPropertiesList(),
            queueEntry,
            queueEntry.getExecuteEntry().getExecutionPolicy().getPriority());
    verifyNoMoreInteractions(state.executionQueue);
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), jedis);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
  }

  @Test
  public void dispatchedOperationsShowProperRequeueAmount0to1()
      throws IOException, InterruptedException {
    // ARRANGE
    int STARTING_REQUEUE_AMOUNT = 0;
    int REQUEUE_AMOUNT_WHEN_DISPATCHED = 0;
    int REQUEUE_AMOUNT_WHEN_READY_TO_REQUEUE = 1;

    // create a backplane
    ClusterPipeline pipeline = mock(ClusterPipeline.class);
    Cluster jedis = mock(Cluster.class);
    when(jedis.pipelined(any(Executor.class))).thenReturn(pipeline);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    state.dispatchingExecutions = mock(RedisMap.class);
    state.executionQueue = mock(ExecutionQueue.class);
    RedisShardBackplane backplane = createBackplane("requeue-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    // ARRANGE
    // Assume the operation queue is already populated with a first-time operation.
    // this means the operation's requeue amount will be 0.
    // The jedis cluser is also mocked to assume success on other operations.
    final String opName = "op";
    QueueEntry queueEntry =
        QueueEntry.newBuilder()
            .setExecuteEntry(ExecuteEntry.newBuilder().setOperationName(opName).build())
            .setRequeueAttempts(STARTING_REQUEUE_AMOUNT)
            .build();
    BalancedRedisQueue subQueue = mock(BalancedRedisQueue.class);
    when(subQueue.getStatusName()).thenReturn("{}selected_queue");
    BalancedQueueEntry<QueueEntry> balancedQueueEntry = new BalancedQueueEntry<>(null, queueEntry);
    ExecutionQueueEntry executionQueueEntry = new ExecutionQueueEntry(subQueue, balancedQueueEntry);
    when(state.executionQueue.dequeue(
            eq(jedis), any(List.class), any(LocalResourceSet.class), any(ExecutorService.class)))
        .thenReturn(executionQueueEntry);
    when(subQueue.removeFromDequeue(jedis, balancedQueueEntry)).thenReturn(true);
    // ACT
    // dispatch the operation and test properties of the QueueEntry and internal jedis calls.
    QueueEntry readyForRequeue =
        backplane.dispatchOperation(ImmutableList.of(), new LocalResourceSet());

    // ASSERT
    verify(jedis, times(1)).pipelined(any(Executor.class));
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), pipeline);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
    verify(pipeline, times(1)).close(); // should happen *after* the change published...
    verifyNoMoreInteractions(pipeline);
    assertThat(readyForRequeue.getRequeueAttempts())
        .isEqualTo(REQUEUE_AMOUNT_WHEN_READY_TO_REQUEUE);
    verify(state.executionQueue, times(1))
        .dequeue(
            eq(jedis), any(List.class), any(LocalResourceSet.class), any(ExecutorService.class));
    verifyNoMoreInteractions(state.executionQueue);
    verify(subQueue).getStatusName();
    verify(subQueue, times(1)).removeFromDequeue(pipeline, balancedQueueEntry);
    verifyNoMoreInteractions(subQueue);
    ArgumentCaptor<DispatchedOperation> dispatched =
        ArgumentCaptor.forClass(DispatchedOperation.class);
    verify(state.dispatchedExecutions, times(1))
        .insertIfMissing(
            eq(pipeline),
            eq(queueEntry.getExecuteEntry().getOperationName()),
            dispatched.capture());
    assertThat(dispatched.getValue().getProvisionQueueName()).isEqualTo("{}selected_queue");
    assertThat(dispatched.getValue().getQueueEntry().getRequeueAttempts())
        .isEqualTo(REQUEUE_AMOUNT_WHEN_DISPATCHED);
    verifyNoMoreInteractions(state.dispatchedExecutions);
    verify(state.dispatchingExecutions, times(1))
        .remove(pipeline, queueEntry.getExecuteEntry().getOperationName());
    verifyNoMoreInteractions(state.dispatchingExecutions);
  }

  @Test
  public void dispatchedOperationsShowProperRequeueAmount1to2()
      throws IOException, InterruptedException {
    // ARRANGE
    int STARTING_REQUEUE_AMOUNT = 1;
    int REQUEUE_AMOUNT_WHEN_DISPATCHED = 1;
    int REQUEUE_AMOUNT_WHEN_READY_TO_REQUEUE = 2;

    // create a backplane
    ClusterPipeline pipeline = mock(ClusterPipeline.class);
    Cluster jedis = mock(Cluster.class);
    when(jedis.pipelined(any(Executor.class))).thenReturn(pipeline);
    RedisClient client = new RedisClient(jedis);
    DistributedState state = new DistributedState();
    state.dispatchedExecutions = mock(RedisHashMap.class);
    state.dispatchingExecutions = mock(RedisMap.class);
    state.executionQueue = mock(ExecutionQueue.class);
    RedisShardBackplane backplane = createBackplane("requeue-operation-test");
    backplane.start(client, state, "startTime/test:0000", name -> {});
    // ARRANGE
    // Assume the operation queue is already populated from a first re-queue.
    // this means the operation's requeue amount will be 1.
    // The jedis cluser is also mocked to assume success on other operations.
    final String opName = "op";
    QueueEntry queueEntry =
        QueueEntry.newBuilder()
            .setExecuteEntry(ExecuteEntry.newBuilder().setOperationName(opName).build())
            .setRequeueAttempts(STARTING_REQUEUE_AMOUNT)
            .build();
    BalancedRedisQueue subQueue = mock(BalancedRedisQueue.class);
    when(subQueue.getStatusName()).thenReturn("{}selected_queue");
    BalancedQueueEntry<QueueEntry> balancedQueueEntry = new BalancedQueueEntry<>(null, queueEntry);
    ExecutionQueueEntry executionQueueEntry = new ExecutionQueueEntry(subQueue, balancedQueueEntry);
    when(state.executionQueue.dequeue(
            eq(jedis), any(List.class), any(LocalResourceSet.class), any(ExecutorService.class)))
        .thenReturn(executionQueueEntry);
    when(state.executionQueue.removeFromDequeue(jedis, executionQueueEntry)).thenReturn(true);
    // ACT
    // dispatch the operation and test properties of the QueueEntry and internal jedis calls.
    QueueEntry readyForRequeue =
        backplane.dispatchOperation(ImmutableList.of(), new LocalResourceSet());

    // ASSERT
    verify(jedis, times(1)).pipelined(any(Executor.class));
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), pipeline);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
    verify(pipeline, times(1)).close(); // should happen *after* the change published...
    verifyNoMoreInteractions(pipeline);
    assertThat(readyForRequeue.getRequeueAttempts())
        .isEqualTo(REQUEUE_AMOUNT_WHEN_READY_TO_REQUEUE);
    verify(state.executionQueue, times(1))
        .dequeue(
            eq(jedis), any(List.class), any(LocalResourceSet.class), any(ExecutorService.class));
    verifyNoMoreInteractions(state.executionQueue);
    verify(subQueue).getStatusName();
    verify(subQueue, times(1)).removeFromDequeue(pipeline, balancedQueueEntry);
    verifyNoMoreInteractions(subQueue);
    ArgumentCaptor<DispatchedOperation> dispatched =
        ArgumentCaptor.forClass(DispatchedOperation.class);
    verify(state.dispatchedExecutions, times(1))
        .insertIfMissing(
            eq(pipeline),
            eq(queueEntry.getExecuteEntry().getOperationName()),
            dispatched.capture());
    assertThat(dispatched.getValue().getProvisionQueueName()).isEqualTo("{}selected_queue");
    assertThat(dispatched.getValue().getQueueEntry().getRequeueAttempts())
        .isEqualTo(REQUEUE_AMOUNT_WHEN_DISPATCHED);
    verifyNoMoreInteractions(state.dispatchedExecutions);
    verify(state.dispatchingExecutions, times(1))
        .remove(pipeline, queueEntry.getExecuteEntry().getOperationName());
    verifyNoMoreInteractions(state.dispatchingExecutions);
  }

  @Test
  public void completeOperationUndispatches() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("complete-operation-test");
    backplane.start("startTime/test:0000", name -> {});
    final String opName = "op";

    backplane.completeOperation(opName);

    verify(mockJedisClusterFactory, times(1)).get();
    verify(jedis, times(1)).hdel(configs.getBackplane().getDispatchedOperationsHashName(), opName);
  }

  @Test
  @Ignore
  public void deleteOperationDeletesAndPublishes() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("delete-operation-test");
    backplane.start("startTime/test:0000", name -> {});
    final String opName = "op";

    backplane.deleteOperation(opName);

    verify(mockJedisClusterFactory, times(1)).get();
    verify(jedis, times(1)).hdel(configs.getBackplane().getDispatchedOperationsHashName(), opName);
    verify(jedis, times(1)).del(operationName(opName));
    OperationChange opChange = verifyChangePublished(backplane.executionChannel(opName), jedis);
    assertThat(opChange.hasReset()).isTrue();
    assertThat(opChange.getReset().getOperation().getName()).isEqualTo(opName);
  }

  @Test
  public void invocationsCanBeBlocklisted() throws IOException {
    UUID toolInvocationId = UUID.randomUUID();
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    String invocationBlocklistKey =
        configs.getBackplane().getInvocationBlocklistPrefix() + ":" + toolInvocationId;
    when(jedis.exists(invocationBlocklistKey)).thenReturn(true);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("invocation-blocklist-test");
    backplane.start("startTime/test:0000", name -> {});
    assertThat(
            backplane.isBlocklisted(
                RequestMetadata.newBuilder()
                    .setToolInvocationId(toolInvocationId.toString())
                    .build()))
        .isTrue();

    verify(mockJedisClusterFactory, times(1)).get();
    verify(jedis, times(1)).exists(invocationBlocklistKey);
  }

  @Test
  public void testGetWorkersStartTime() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("workers-starttime-test");
    backplane.start("startTime/test:0000", name -> {});
    Set<String> workerNames = ImmutableSet.of("worker1", "worker2", "missing_worker");

    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    ShardWorker worker1 =
        ShardWorker.newBuilder()
            .setEndpoint("worker1")
            .setExpireAt(9999999999999L)
            .setWorkerType(3)
            .setFirstRegisteredAt(1685292624000L)
            .build();
    ShardWorker worker2 =
        worker1.toBuilder().setEndpoint("worker2").setFirstRegisteredAt(1685282624000L).build();
    Map<String, String> workers =
        Map.of(
            "worker1", ShardCodec.DEFAULT_CODEC.worker().print(worker1),
            "worker2", ShardCodec.DEFAULT_CODEC.worker().print(worker2));
    when(jedis.hgetAll(storageWorkerKey)).thenReturn(workers);
    Map<String, Long> workersStartTime = backplane.getWorkersStartTimeInEpochSecs(workerNames);
    assertThat(workersStartTime.size()).isEqualTo(2);
    assertThat(workersStartTime.get("worker1")).isEqualTo(1685292624L);
    assertThat(workersStartTime.get("worker2")).isEqualTo(1685282624L);
    assertThat(workersStartTime.get("missing_worker")).isNull();
  }

  @Test
  public void getDigestInsertTime() throws IOException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    RedisShardBackplane backplane = createBackplane("digest-inserttime-test");
    backplane.start("startTime/test:0000", name -> {});
    long ttl = 3600L;
    long expirationInSecs = configs.getBackplane().getCasExpire();
    when(jedis.ttl("ContentAddressableStorage:abc/0")).thenReturn(ttl);

    Digest digest = Digest.newBuilder().setHash("abc").build();

    Long insertTimeInSecs = backplane.getDigestInsertTime(digest);

    // Assuming there could be at most 2s delay in execution of both
    // `Instant.now().getEpochSecond()` call.
    assertThat(insertTimeInSecs)
        .isGreaterThan(Instant.now().getEpochSecond() - expirationInSecs + ttl - 2);
    assertThat(insertTimeInSecs).isAtMost(Instant.now().getEpochSecond() - expirationInSecs + ttl);
  }

  @Test
  public void testAddWorker() throws IOException {
    ShardWorker shardWorker =
        ShardWorker.newBuilder().setWorkerType(3).setFirstRegisteredAt(1703065913000L).build();
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hset(anyString(), anyString(), anyString())).thenReturn(1L);
    RedisShardBackplane backplane = createBackplane("add-worker-test");
    backplane.start("addWorker/test:0000", name -> {});
    backplane.addWorker(shardWorker);
    verify(jedis, times(1))
        .hset(
            configs.getBackplane().getWorkersHashName() + "_storage",
            "",
            ShardCodec.DEFAULT_CODEC.worker().print(shardWorker));
    verify(jedis, times(1))
        .hset(
            configs.getBackplane().getWorkersHashName() + "_execute",
            "",
            ShardCodec.DEFAULT_CODEC.worker().print(shardWorker));
    verify(jedis, times(1)).publish(anyString(), anyString());
  }

  private static Map<String, String> activeStorageWorkersJson(int count) throws IOException {
    long now = System.currentTimeMillis();
    Map<String, String> workers = new HashMap<>(count);
    for (int i = 0; i < count; i++) {
      String endpoint = "worker-" + i;
      ShardWorker worker =
          ShardWorker.newBuilder()
              .setEndpoint(endpoint)
              .setExpireAt(now + 60_000L)
              .setFirstRegisteredAt(1685292624000L)
              .build();
      workers.put(endpoint, ShardCodec.DEFAULT_CODEC.worker().print(worker));
    }
    return workers;
  }

  @Test
  public void storageWorkersRefreshDoesNotBlockOtherSynchronizedBackplaneMethods()
      throws Exception {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);

    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch releaseFetch = new CountDownLatch(1);
    Map<String, String> workers = activeStorageWorkersJson(2);
    when(jedis.hgetAll(storageWorkerKey))
        .thenAnswer(
            invocation -> {
              fetchStarted.countDown();
              assertThat(releaseFetch.await(5, TimeUnit.SECONDS)).isTrue();
              return workers;
            });

    RedisShardBackplane backplane = createBackplane("refresh-does-not-block-backplane-test");
    backplane.start("refreshLock/test:0000", name -> {});

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Collection<ShardWorker>> refreshFuture = executor.submit(backplane::getStorageWorkers);
      assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();

      CountDownLatch stopCompleted = new CountDownLatch(1);
      Future<?> stopFuture =
          executor.submit(
              () -> {
                try {
                  backplane.stop();
                  stopCompleted.countDown();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
              });

      boolean stoppedDuringFetch = stopCompleted.await(1, TimeUnit.SECONDS);
      releaseFetch.countDown();
      refreshFuture.get(5, TimeUnit.SECONDS);
      stopFuture.get(5, TimeUnit.SECONDS);

      assertThat(stoppedDuringFetch).isTrue();
    } finally {
      releaseFetch.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void getWorkersStartTimeDoesNotObservePartialStateDuringRefresh() throws Exception {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);

    int workerCount = 5000;
    Map<String, String> workers = activeStorageWorkersJson(workerCount);
    List<String> allEndpoints = ImmutableList.copyOf(workers.keySet());
    AtomicInteger fetchCount = new AtomicInteger(0);
    CountDownLatch secondFetchParsed = new CountDownLatch(1);
    Map<String, String> signalingWorkers =
        new AbstractMap<>() {
          @Override
          public Set<Entry<String, String>> entrySet() {
            Set<Entry<String, String>> entries = workers.entrySet();
            return new AbstractSet<>() {
              @Override
              public Iterator<Entry<String, String>> iterator() {
                Iterator<Entry<String, String>> it = entries.iterator();
                return new Iterator<>() {
                  @Override
                  public boolean hasNext() {
                    boolean has = it.hasNext();
                    if (!has) {
                      secondFetchParsed.countDown();
                    }
                    return has;
                  }

                  @Override
                  public Entry<String, String> next() {
                    return it.next();
                  }
                };
              }

              @Override
              public int size() {
                return entries.size();
              }
            };
          }
        };
    when(jedis.hgetAll(storageWorkerKey))
        .thenAnswer(
            invocation -> {
              if (fetchCount.incrementAndGet() >= 2) {
                return signalingWorkers;
              }
              return workers;
            });

    RedisShardBackplane backplane = createBackplane("consistent-storage-workers-read-test");
    backplane.start("consistentRead/test:0000", name -> {});

    assertThat(backplane.getStorageWorkers()).hasSize(workerCount);
    Thread.sleep(2900);

    int readerThreads = 4;
    CountDownLatch readersInsideLoop = new CountDownLatch(readerThreads);
    ExecutorService executor = Executors.newFixedThreadPool(readerThreads + 1);
    try {
      List<Future<Map<String, Long>>> readerFutures = new ArrayList<>();
      for (int i = 0; i < readerThreads; i++) {
        int delayMicros = i * 150;
        Set<String> hookSet =
            new AbstractSet<>() {
              @Override
              public Iterator<String> iterator() {
                return allEndpoints.iterator();
              }

              @Override
              public int size() {
                return allEndpoints.size();
              }

              @Override
              public void forEach(Consumer<? super String> action) {
                readersInsideLoop.countDown();
                try {
                  secondFetchParsed.await(5, TimeUnit.SECONDS);
                  if (delayMicros > 0) {
                    LockSupport.parkNanos(delayMicros * 1000L);
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
                for (String endpoint : allEndpoints) {
                  action.accept(endpoint);
                }
              }
            };
        readerFutures.add(executor.submit(() -> backplane.getWorkersStartTimeInEpochSecs(hookSet)));
      }

      assertThat(readersInsideLoop.await(5, TimeUnit.SECONDS)).isTrue();
      // Wait past the 3s workerSetMaxAge deadline so the refresher executes clear()+putAll().
      Thread.sleep(200);
      Future<Collection<ShardWorker>> refresherFuture =
          executor.submit(backplane::getStorageWorkers);

      Collection<ShardWorker> refreshed = refresherFuture.get(5, TimeUnit.SECONDS);
      assertThat(refreshed).hasSize(workerCount);

      int minSizeSeen = workerCount;
      for (Future<Map<String, Long>> future : readerFutures) {
        minSizeSeen = Math.min(minSizeSeen, future.get(5, TimeUnit.SECONDS).size());
      }
      assertThat(minSizeSeen).isEqualTo(workerCount);
    } finally {
      secondFetchParsed.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void concurrentGetStorageWorkersCoalescesExpiredRefresh() throws Exception {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);

    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch releaseFetch = new CountDownLatch(1);
    Map<String, String> workers = activeStorageWorkersJson(2);
    when(jedis.hgetAll(storageWorkerKey))
        .thenAnswer(
            invocation -> {
              fetchStarted.countDown();
              assertThat(releaseFetch.await(5, TimeUnit.SECONDS)).isTrue();
              return workers;
            });

    RedisShardBackplane backplane = createBackplane("coalesce-expired-refresh-test");
    backplane.start("coalesceExpired/test:0000", name -> {});

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Collection<ShardWorker>> first = executor.submit(backplane::getStorageWorkers);
      assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();
      Future<Collection<ShardWorker>> second = executor.submit(backplane::getStorageWorkers);
      Thread.sleep(50);
      releaseFetch.countDown();

      assertThat(first.get(5, TimeUnit.SECONDS)).hasSize(2);
      assertThat(second.get(5, TimeUnit.SECONDS)).hasSize(2);
      verify(jedis, times(1)).hgetAll(storageWorkerKey);
    } finally {
      releaseFetch.countDown();
      executor.shutdownNow();
    }
  }

  private static Map<String, String> activeStorageWorkersMap(String... endpoints) {
    long expireAt = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(5);
    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
    for (String endpoint : endpoints) {
      ShardWorker worker =
          ShardWorker.newBuilder().setEndpoint(endpoint).setExpireAt(expireAt).build();
      builder.put(endpoint, ShardCodec.DEFAULT_CODEC.worker().print(worker));
    }
    return builder.buildOrThrow();
  }

  private static Set<String> workerEndpoints(Collection<ShardWorker> workers) {
    return workers.stream().map(ShardWorker::getEndpoint).collect(Collectors.toSet());
  }

  @Test
  public void refreshStorageWorkersBypassesFreshCache() throws IOException {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hgetAll(storageWorkerKey))
        .thenReturn(activeStorageWorkersMap("worker-1"))
        .thenReturn(activeStorageWorkersMap("worker-1", "worker-2"));

    RedisShardBackplane backplane = createBackplane("refresh-storage-workers-test");
    backplane.start("refresh/test:0000", name -> {});

    assertThat(workerEndpoints(backplane.getStorageWorkers())).containsExactly("worker-1");
    assertThat(workerEndpoints(backplane.getStorageWorkers())).containsExactly("worker-1");
    verify(jedis, times(1)).hgetAll(storageWorkerKey);

    assertThat(workerEndpoints(backplane.refreshStorageWorkers()))
        .containsExactly("worker-1", "worker-2");
    verify(jedis, times(2)).hgetAll(storageWorkerKey);

    assertThat(workerEndpoints(backplane.getStorageWorkers()))
        .containsExactly("worker-1", "worker-2");
    verify(jedis, times(2)).hgetAll(storageWorkerKey);
  }

  @Test
  public void refreshStorageWorkersCoalescesWaitingCallersAfterInFlightFetch() throws Exception {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);

    CountDownLatch fetch1Started = new CountDownLatch(1);
    CountDownLatch releaseFetch1 = new CountDownLatch(1);
    AtomicInteger fetchCount = new AtomicInteger(0);
    when(jedis.hgetAll(storageWorkerKey))
        .thenAnswer(
            invocation -> {
              int call = fetchCount.incrementAndGet();
              if (call == 1) {
                fetch1Started.countDown();
                assertThat(releaseFetch1.await(5, TimeUnit.SECONDS)).isTrue();
                return activeStorageWorkersMap("worker-1");
              }
              return activeStorageWorkersMap("worker-1", "worker-2");
            });

    RedisShardBackplane backplane = createBackplane("coalesce-refresh-storage-workers-test");
    backplane.start("coalesce/test:0000", name -> {});

    ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      Future<Collection<ShardWorker>> initialFetch = executor.submit(backplane::getStorageWorkers);
      assertThat(fetch1Started.await(5, TimeUnit.SECONDS)).isTrue();

      CountDownLatch waiter1Started = new CountDownLatch(1);
      CountDownLatch waiter2Started = new CountDownLatch(1);
      Thread[] waiterThreads = new Thread[2];
      Future<Collection<ShardWorker>> refresh1 =
          executor.submit(
              () -> {
                waiterThreads[0] = Thread.currentThread();
                waiter1Started.countDown();
                return backplane.refreshStorageWorkers();
              });
      Future<Collection<ShardWorker>> refresh2 =
          executor.submit(
              () -> {
                waiterThreads[1] = Thread.currentThread();
                waiter2Started.countDown();
                return backplane.refreshStorageWorkers();
              });

      assertThat(waiter1Started.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(waiter2Started.await(5, TimeUnit.SECONDS)).isTrue();
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while ((waiterThreads[0].getState() != Thread.State.BLOCKED
              || waiterThreads[1].getState() != Thread.State.BLOCKED)
          && System.nanoTime() < deadlineNanos) {
        Thread.sleep(5);
      }
      assertThat(waiterThreads[0].getState()).isEqualTo(Thread.State.BLOCKED);
      assertThat(waiterThreads[1].getState()).isEqualTo(Thread.State.BLOCKED);

      releaseFetch1.countDown();

      assertThat(workerEndpoints(initialFetch.get(5, TimeUnit.SECONDS)))
          .containsExactly("worker-1");
      assertThat(workerEndpoints(refresh1.get(5, TimeUnit.SECONDS)))
          .containsExactly("worker-1", "worker-2");
      assertThat(workerEndpoints(refresh2.get(5, TimeUnit.SECONDS)))
          .containsExactly("worker-1", "worker-2");
      verify(jedis, times(2)).hgetAll(storageWorkerKey);
    } finally {
      releaseFetch1.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void refreshStorageWorkersRetriesAfterFailedRefresh() throws IOException {
    String storageWorkerKey = configs.getBackplane().getWorkersHashName() + "_storage";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hgetAll(storageWorkerKey))
        .thenReturn(activeStorageWorkersMap("worker-1"))
        .thenThrow(new JedisConnectionException("Unexpected end of stream."))
        .thenReturn(activeStorageWorkersMap("worker-1", "worker-2"));

    RedisShardBackplane backplane = createBackplane("failed-refresh-storage-workers-test");
    backplane.start("failedRefresh/test:0000", name -> {});

    assertThat(workerEndpoints(backplane.getStorageWorkers())).containsExactly("worker-1");
    assertThrows(IOException.class, backplane::refreshStorageWorkers);
    assertThat(workerEndpoints(backplane.refreshStorageWorkers()))
        .containsExactly("worker-1", "worker-2");
    verify(jedis, times(3)).hgetAll(storageWorkerKey);
  }
}
