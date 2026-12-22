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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import build.bazel.remote.execution.v2.ExecutionStage;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.CasIndexResults;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import redis.clients.jedis.AbstractPipeline;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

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

  private UnifiedJedis jedisWithCasKeys(
      Set<String> storageWorkers, Map<String, Set<String>> casKeys) {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(configs.getBackplane().getWorkersHashName() + "_storage"))
        .thenReturn(storageWorkers);
    when(jedis.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.copyOf(casKeys.keySet())));
    casKeys.forEach((key, hosts) -> when(jedis.smembers(key)).thenReturn(hosts));
    return jedis;
  }

  @Test
  public void reindexCasRemovesOnlyWorkersMissingFromStorageWorkers() throws IOException {
    String keptKey = configs.getBackplane().getCasPrefix() + ":kept/1";
    String deletedKey = configs.getBackplane().getCasPrefix() + ":deleted/1";
    UnifiedJedis jedis =
        jedisWithCasKeys(
            ImmutableSet.of("active"),
            ImmutableMap.of(
                keptKey, ImmutableSet.of("active", "departed"),
                deletedKey, ImmutableSet.of("departed")));
    RedisShardBackplane backplane = createBackplane("reindex-cas-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, times(1)).srem(keptKey, "departed");
    verify(jedis, times(1)).srem(deletedKey, "departed");
    verify(jedis, never()).del(anyString());
    assertThat(results.totalKeys).isEqualTo(2);
    assertThat(results.removedKeys).isEqualTo(1);
    assertThat(results.removedHosts).isEqualTo(2);
  }

  @Test
  public void reindexCasLeavesTheCasAloneWithoutStorageWorkers() throws IOException {
    String key = configs.getBackplane().getCasPrefix() + ":hash/1";
    UnifiedJedis jedis =
        jedisWithCasKeys(ImmutableSet.of(), ImmutableMap.of(key, ImmutableSet.of("active")));
    RedisShardBackplane backplane = createBackplane("reindex-cas-no-workers-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, never()).del(anyString());
    verify(jedis, never()).srem(anyString(), any(String[].class));
    assertThat(results.removedKeys).isEqualTo(0);
  }

  @Test
  public void reindexCasKeepsWorkerRegisteredDuringScanAndCachesIt() throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    String firstKey = configs.getBackplane().getCasPrefix() + ":joined-first/1";
    String mixedKey = configs.getBackplane().getCasPrefix() + ":mixed/1";
    String nextPageKey = configs.getBackplane().getCasPrefix() + ":joined-next-page/1";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(workersHash))
        .thenReturn(ImmutableSet.of("active"), ImmutableSet.of("active", "joined"));
    when(jedis.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("1", ImmutableList.of(firstKey, mixedKey)));
    when(jedis.scan(eq("1"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(nextPageKey)));
    when(jedis.smembers(firstKey)).thenReturn(ImmutableSet.of("joined"));
    when(jedis.smembers(mixedKey)).thenReturn(ImmutableSet.of("joined", "departed"));
    when(jedis.smembers(nextPageKey)).thenReturn(ImmutableSet.of("active", "joined"));
    RedisShardBackplane backplane = createBackplane("reindex-cas-mid-scan-register-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    InOrder order = inOrder(jedis);
    order.verify(jedis).hkeys(workersHash);
    order.verify(jedis).smembers(firstKey);
    order.verify(jedis).smembers(mixedKey);
    order.verify(jedis).hkeys(workersHash);
    order.verify(jedis).srem(mixedKey, "departed");
    order.verify(jedis).smembers(nextPageKey);
    verify(jedis, times(2)).hkeys(workersHash);
    verify(jedis, never()).srem(eq(firstKey), any(String[].class));
    verify(jedis, never()).srem(eq(nextPageKey), any(String[].class));
    verify(jedis, never()).del(anyString());
    assertThat(results.totalKeys).isEqualTo(3);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(1);
  }

  @Test
  public void reindexCasUsesSingleRecheckForDirtyBatchInOneScanPage() throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    String key1 = configs.getBackplane().getCasPrefix() + ":dirty-1/1";
    String key2 = configs.getBackplane().getCasPrefix() + ":dirty-2/1";
    String key3 = configs.getBackplane().getCasPrefix() + ":dirty-3/1";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(workersHash)).thenReturn(ImmutableSet.of("active"));
    when(jedis.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(key1, key2, key3)));
    when(jedis.smembers(key1)).thenReturn(ImmutableSet.of("active", "departed"));
    when(jedis.smembers(key2)).thenReturn(ImmutableSet.of("departed"));
    when(jedis.smembers(key3)).thenReturn(ImmutableSet.of("active", "departed"));
    RedisShardBackplane backplane = createBackplane("reindex-cas-batch-single-recheck-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    InOrder order = inOrder(jedis);
    order.verify(jedis).hkeys(workersHash);
    order.verify(jedis).smembers(key1);
    order.verify(jedis).smembers(key2);
    order.verify(jedis).smembers(key3);
    order.verify(jedis).hkeys(workersHash);
    order.verify(jedis).srem(key1, "departed");
    order.verify(jedis).srem(key2, "departed");
    order.verify(jedis).srem(key3, "departed");
    verify(jedis, times(2)).hkeys(workersHash);
    verify(jedis, never()).del(anyString());
    assertThat(results.totalKeys).isEqualTo(3);
    assertThat(results.removedKeys).isEqualTo(1);
    assertThat(results.removedHosts).isEqualTo(3);
  }

  @Test
  public void reindexCasFlushesDirtyBatchAtBoundInsideLargeScanPage() throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    int dirtyCount = 257;
    List<String> scanKeys = new ArrayList<>();
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(workersHash)).thenReturn(ImmutableSet.of("active"));
    String cleanKey = configs.getBackplane().getCasPrefix() + ":clean/1";
    scanKeys.add(cleanKey);
    when(jedis.smembers(cleanKey)).thenReturn(ImmutableSet.of("active"));
    for (int i = 0; i < dirtyCount; i++) {
      String dirtyKey = configs.getBackplane().getCasPrefix() + ":dirty-" + i + "/1";
      scanKeys.add(dirtyKey);
      when(jedis.smembers(dirtyKey)).thenReturn(ImmutableSet.of("active", "departed"));
    }
    when(jedis.scan(eq("0"), any(ScanParams.class))).thenReturn(new ScanResult<>("0", scanKeys));
    RedisShardBackplane backplane = createBackplane("reindex-cas-bounded-batch-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, times(3)).hkeys(workersHash);
    verify(jedis, never()).srem(eq(cleanKey), any(String[].class));
    verify(jedis, times(1)).srem(configs.getBackplane().getCasPrefix() + ":dirty-0/1", "departed");
    verify(jedis, times(1))
        .srem(configs.getBackplane().getCasPrefix() + ":dirty-255/1", "departed");
    verify(jedis, times(1))
        .srem(configs.getBackplane().getCasPrefix() + ":dirty-256/1", "departed");
    assertThat(results.totalKeys).isEqualTo(dirtyCount + 1);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(dirtyCount);
  }

  @Test
  public void reindexCasAbortsWithoutPruningWhenStorageWorkersBecomesEmptyOnRecheck()
      throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    String cleanKey = configs.getBackplane().getCasPrefix() + ":clean/1";
    String firstKey = configs.getBackplane().getCasPrefix() + ":first/1";
    String secondKey = configs.getBackplane().getCasPrefix() + ":second/1";
    String nextPageKey = configs.getBackplane().getCasPrefix() + ":next/1";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(workersHash)).thenReturn(ImmutableSet.of("active"), ImmutableSet.of());
    when(jedis.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("42", ImmutableList.of(cleanKey, firstKey, secondKey)));
    when(jedis.scan(eq("42"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(nextPageKey)));
    when(jedis.smembers(cleanKey)).thenReturn(ImmutableSet.of("active"));
    when(jedis.smembers(firstKey)).thenReturn(ImmutableSet.of("departed"));
    when(jedis.smembers(secondKey)).thenReturn(ImmutableSet.of("departed"));
    RedisShardBackplane backplane = createBackplane("reindex-cas-empty-recheck-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, times(2)).hkeys(workersHash);
    verify(jedis, never()).srem(anyString(), any(String[].class));
    verify(jedis, never()).del(anyString());
    verify(jedis, never()).scan(eq("42"), any(ScanParams.class));
    assertThat(results.totalKeys).isEqualTo(1);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(0);
  }

  @Test
  public void reindexCasSkipsExtraHkeysWhenAllHostsAreAlreadyActive() throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    String key1 = configs.getBackplane().getCasPrefix() + ":active-1/1";
    String key2 = configs.getBackplane().getCasPrefix() + ":active-both/1";
    String key3 = configs.getBackplane().getCasPrefix() + ":active-2/1";
    UnifiedJedis jedis =
        jedisWithCasKeys(
            ImmutableSet.of("active-1", "active-2"),
            ImmutableMap.of(
                key1, ImmutableSet.of("active-1"),
                key2, ImmutableSet.of("active-1", "active-2"),
                key3, ImmutableSet.of("active-2")));
    RedisShardBackplane backplane = createBackplane("reindex-cas-fast-path-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, times(1)).hkeys(workersHash);
    verify(jedis, never()).srem(anyString(), any(String[].class));
    verify(jedis, never()).del(anyString());
    assertThat(results.totalKeys).isEqualTo(3);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(0);
  }

  @Test
  public void reindexCasPrunesWorkerThatDepartedDuringScanOnRecheck() throws IOException {
    String workersHash = configs.getBackplane().getWorkersHashName() + "_storage";
    String key = configs.getBackplane().getCasPrefix() + ":churn/1";
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(mockJedisClusterFactory.get()).thenReturn(jedis);
    when(jedis.hkeys(workersHash))
        .thenReturn(ImmutableSet.of("active", "departing"), ImmutableSet.of("active", "joined"));
    when(jedis.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(key)));
    when(jedis.smembers(key)).thenReturn(ImmutableSet.of("departing", "joined"));
    RedisShardBackplane backplane = createBackplane("reindex-cas-churn-test");
    backplane.start("startTime/test:0000", name -> {});

    CasIndexResults results = backplane.reindexCas();

    verify(jedis, times(2)).hkeys(workersHash);
    verify(jedis, times(1)).srem(key, "departing");
    verify(jedis, never()).del(anyString());
    assertThat(results.totalKeys).isEqualTo(1);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(1);
  }
}
