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

import static build.buildfarm.worker.shard.Worker.zstdDecompressingInputStreamFactory;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Compressor;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.common.config.BuildfarmConfigs;
import build.buildfarm.v1test.Digest;
import build.buildfarm.worker.Pipeline;
import build.buildfarm.worker.PipelineStage;
import io.grpc.Server;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.InOrder;
import redis.clients.jedis.exceptions.JedisClusterException;

@RunWith(JUnit4.class)
public class WorkerTest {
  private String previousPublicName;

  @Before
  public void setUp() {
    previousPublicName = BuildfarmConfigs.getInstance().getWorker().getPublicName();
    BuildfarmConfigs.getInstance().getWorker().setPublicName("worker-test:8981");
  }

  @After
  public void tearDown() {
    BuildfarmConfigs.getInstance().getWorker().setPublicName(previousPublicName);
  }

  /**
   * The decompressor takes its pool buffer in the constructor. When that borrow times out, nothing
   * else holds the remote stream, so the factory has to close it. Nothing downstream can, because
   * the factory never returned it.
   */
  @Test
  public void zstdInputStreamFactoryClosesTheBaseStreamOnAnExhaustedPool() throws Exception {
    try (FixedBufferPool pool = new FixedBufferPool(/* capacity= */ 1, Duration.ZERO)) {
      AtomicBoolean closed = new AtomicBoolean(false);
      InputStream base =
          new ByteArrayInputStream(new byte[0]) {
            @Override
            public void close() {
              closed.set(true);
            }
          };
      InputStreamFactory factory =
          zstdDecompressingInputStreamFactory((compressor, digest, offset) -> base, pool);

      pool.borrowObject(); // the only buffer

      assertThrows(
          IOException.class,
          () ->
              factory.newInput(
                  Compressor.Value.IDENTITY, Digest.getDefaultInstance(), /* offset= */ 0));
      assertThat(closed.get()).isTrue();
    }
  }

  /** A compressed read passes the remote stream through, so no buffer is taken. */
  @Test
  public void zstdInputStreamFactoryPassesCompressedReadsThrough() throws Exception {
    try (FixedBufferPool pool = new FixedBufferPool(/* capacity= */ 1)) {
      InputStream base = new ByteArrayInputStream(new byte[0]);
      InputStreamFactory factory =
          zstdDecompressingInputStreamFactory((compressor, digest, offset) -> base, pool);

      assertThat(
              factory.newInput(Compressor.Value.ZSTD, Digest.getDefaultInstance(), /* offset= */ 0))
          .isSameInstanceAs(base);
      assertThat(pool.getNumActive()).isEqualTo(0);
    }
  }

  @Test
  public void failsafeRegistrationEscalatesIOExceptionToFatalShutdownOnce() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ShardWorkerContext context = mock(ShardWorkerContext.class);
    Server server = mock(Server.class);
    Pipeline pipeline = mock(Pipeline.class);
    PipelineStage matchStage = mock(PipelineStage.class);
    when(backplane.isStopped()).thenReturn(false);
    when(context.inGracefulShutdown()).thenReturn(false);
    when(server.isShutdown()).thenReturn(false);

    IOException registrationFailure =
        new IOException(
            Status.UNAVAILABLE
                .withCause(new JedisClusterException("CLUSTERDOWN The cluster is down"))
                .asException());
    doThrow(registrationFailure).when(backplane).addWorker(any());

    Logger workerLogger = Logger.getLogger(Worker.class.getName());
    List<LogRecord> severeRecords = new ArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLevel().equals(Level.SEVERE)) {
              severeRecords.add(record);
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    workerLogger.addHandler(handler);
    try {
      Worker worker = new Worker(backplane, context, server, pipeline, matchStage);

      worker.createFailsafeRegistrationRunnable(() -> false).run();
      // Subsequent failure recordings must be ignored.
      worker.recordFatalRegistrationFailure(new IOException("secondary failure"));

      verify(backplane, times(1)).addWorker(any());
      assertThat(worker.getFatalRegistrationFailure()).isSameInstanceAs(registrationFailure);
      assertThat(worker.exitStatus()).isEqualTo(1);
      verify(context, times(1)).prepareForGracefulShutdown();
      verify(pipeline, times(1)).interrupt(matchStage);
      verify(server, times(1)).shutdown();
      assertThat(severeRecords).hasSize(1);
      assertThat(severeRecords.getFirst().getThrown()).isSameInstanceAs(registrationFailure);
    } finally {
      workerLogger.removeHandler(handler);
    }
  }

  @Test
  public void failsafeRegistrationEscalatesUncheckedJedisExceptionToFatalShutdown()
      throws Exception {
    Backplane backplane = mock(Backplane.class);
    ShardWorkerContext context = mock(ShardWorkerContext.class);
    Server server = mock(Server.class);
    Pipeline pipeline = mock(Pipeline.class);
    PipelineStage matchStage = mock(PipelineStage.class);
    when(backplane.isStopped()).thenReturn(false);
    when(context.inGracefulShutdown()).thenReturn(false);
    when(server.isShutdown()).thenReturn(false);

    JedisClusterException clusterDown =
        new JedisClusterException("CLUSTERDOWN The cluster is down");
    doThrow(clusterDown).when(backplane).addWorker(any());

    Worker worker = new Worker(backplane, context, server, pipeline, matchStage);
    worker.createFailsafeRegistrationRunnable(() -> false).run();

    verify(backplane, times(1)).addWorker(any());
    assertThat(worker.getFatalRegistrationFailure()).isSameInstanceAs(clusterDown);
    assertThat(worker.exitStatus()).isEqualTo(1);
    verify(context, times(1)).prepareForGracefulShutdown();
    verify(pipeline, times(1)).interrupt(matchStage);
    verify(server, times(1)).shutdown();
  }

  @Test
  public void runExitsNonZeroAfterDrainingAndStoppingOnFatalRegistrationFailure() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ShardWorkerContext context = mock(ShardWorkerContext.class);
    Server server = mock(Server.class);
    Pipeline pipeline = mock(Pipeline.class);
    PipelineStage matchStage = mock(PipelineStage.class);
    when(backplane.isStopped()).thenReturn(false);
    when(context.inGracefulShutdown()).thenReturn(false);
    when(server.isShutdown()).thenReturn(false);
    when(server.isTerminated()).thenReturn(false);
    when(server.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);

    IOException registrationFailure =
        new IOException(
            Status.UNAVAILABLE
                .withCause(new JedisClusterException("CLUSTERDOWN The cluster is down"))
                .asException());
    doThrow(registrationFailure).when(backplane).addWorker(any());

    Worker worker = new Worker(backplane, context, server, pipeline, matchStage);
    List<Integer> exitCodes = new ArrayList<>();
    Worker.run(
        () -> worker.createFailsafeRegistrationRunnable(() -> false).run(),
        worker,
        code -> {
          // Worker cleanup (backplane.stop()) must complete before exit is invoked.
          try {
            verify(backplane).stop();
          } catch (InterruptedException e) {
            throw new AssertionError(e);
          }
          exitCodes.add(code);
        });

    InOrder inOrder = inOrder(backplane, context, pipeline, server);
    inOrder.verify(backplane).addWorker(any());
    inOrder.verify(context).prepareForGracefulShutdown();
    inOrder.verify(pipeline).interrupt(matchStage);
    inOrder.verify(server).shutdown();
    inOrder.verify(pipeline).join();
    inOrder.verify(backplane).stop();
    assertThat(exitCodes).containsExactly(1);
  }

  @Test
  public void runDoesNotExitNonZeroOnNormalShutdown() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ShardWorkerContext context = mock(ShardWorkerContext.class);
    Server server = mock(Server.class);
    Pipeline pipeline = mock(Pipeline.class);
    PipelineStage matchStage = mock(PipelineStage.class);
    when(server.isTerminated()).thenReturn(true);

    Worker worker = new Worker(backplane, context, server, pipeline, matchStage);
    List<Integer> exitCodes = new ArrayList<>();
    Worker.run(() -> {}, worker, exitCodes::add);

    verify(pipeline).join();
    verify(backplane).stop();
    assertThat(worker.getFatalRegistrationFailure()).isNull();
    assertThat(worker.exitStatus()).isEqualTo(0);
    assertThat(exitCodes).isEmpty();
  }

  @Test
  public void registrationFailureAfterShutdownInitiatedIsIgnored() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ShardWorkerContext context = mock(ShardWorkerContext.class);
    Server server = mock(Server.class);
    Pipeline pipeline = mock(Pipeline.class);
    PipelineStage matchStage = mock(PipelineStage.class);
    when(backplane.isStopped()).thenReturn(true);
    when(context.inGracefulShutdown()).thenReturn(false);
    when(server.isShutdown()).thenReturn(false);

    Worker worker = new Worker(backplane, context, server, pipeline, matchStage);
    worker.initiateShutdown();
    worker.recordFatalRegistrationFailure(
        new JedisClusterException("CLUSTERDOWN The cluster is down"));
    worker.createFailsafeRegistrationRunnable(() -> false).run();

    assertThat(worker.getFatalRegistrationFailure()).isNull();
    assertThat(worker.exitStatus()).isEqualTo(0);
  }

  @Test
  public void runWithGracefulShutdownEnabledDoesNotThrowNpeAfterPipelineJoin() throws Exception {
    BuildfarmConfigs configs = BuildfarmConfigs.getInstance();
    int originalGracefulShutdown = configs.getWorker().getGracefulShutdownSeconds();
    configs.getWorker().setGracefulShutdownSeconds(1);
    try {
      Backplane backplane = mock(Backplane.class);
      ShardWorkerContext context = mock(ShardWorkerContext.class);
      Server server = mock(Server.class);
      Pipeline pipeline = mock(Pipeline.class);
      PipelineStage matchStage = mock(PipelineStage.class);
      when(backplane.isStopped()).thenReturn(false);
      when(context.inGracefulShutdown()).thenReturn(false);
      when(server.isShutdown()).thenReturn(false);
      when(server.isTerminated()).thenReturn(false);
      when(server.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
      doThrow(new JedisClusterException("CLUSTERDOWN The cluster is down"))
          .when(backplane)
          .addWorker(any());

      Worker worker = new Worker(backplane, context, server, pipeline, matchStage);
      List<Integer> exitCodes = new ArrayList<>();
      Worker.run(
          () -> worker.createFailsafeRegistrationRunnable(() -> false).run(),
          worker,
          exitCodes::add);

      verify(pipeline).join();
      verify(backplane).stop();
      assertThat(exitCodes).containsExactly(1);
    } finally {
      configs.getWorker().setGracefulShutdownSeconds(originalGracefulShutdown);
    }
  }
}
