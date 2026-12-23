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

import static build.buildfarm.worker.shard.Worker.announceBlobLocation;
import static build.buildfarm.worker.shard.Worker.startFailsafeRegistration;
import static build.buildfarm.worker.shard.Worker.startStorageAndRegistration;
import static build.buildfarm.worker.shard.Worker.zstdDecompressingInputStreamFactory;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Compressor;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.ShardWorker;
import build.buildfarm.v1test.WorkerType;
import build.buildfarm.worker.ExecFileSystem;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class WorkerTest {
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

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationWaitsForInitialWorkerRegistration() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch addWorkerEntered = new CountDownLatch(1);
    CountDownLatch allowRegistration = new CountDownLatch(1);
    CountDownLatch blobsAnnounced = new CountDownLatch(1);
    AtomicReference<ShardWorker> registeredWorker = new AtomicReference<>();
    Digest digest = Digest.newBuilder().setHash("abc").setSize(4).build();

    when(backplane.isStopped()).thenAnswer(inv -> stopped.get());
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    doAnswer(
            inv -> {
              events.add("removeWorker");
              return null;
            })
        .when(backplane)
        .removeWorker(eq("worker-1"), anyString());
    when(server.start())
        .thenAnswer(
            inv -> {
              events.add("server.start");
              return server;
            });
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });
    doAnswer(
            inv -> {
              addWorkerEntered.countDown();
              assertThat(allowRegistration.await(5, SECONDS)).isTrue();
              registeredWorker.set(inv.getArgument(0));
              events.add("addWorker");
              return null;
            })
        .when(backplane)
        .addWorker(any(ShardWorker.class));
    doAnswer(
            inv -> {
              events.add("addBlobsLocation");
              blobsAnnounced.countDown();
              return null;
            })
        .when(backplane)
        .addBlobsLocation(any(), eq("worker-1"));

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-1",
              /* isCas= */ true,
              name -> false,
              /* skipLoad= */ false,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-1")
                              .setWorkerType(
                                  WorkerType.STORAGE.getNumber() | WorkerType.EXECUTE.getNumber()),
                          /* isReadOnly= */ () -> true,
                          /* isPausedOrShuttingDown= */ () -> false,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 10000,
                          /* pollIntervalMillis= */ 10)));

      assertThat(addWorkerEntered.await(5, SECONDS)).isTrue();
      assertThat(blobsAnnounced.await(100, MILLISECONDS)).isFalse();
      assertThat(initialized.isDone()).isFalse();

      allowRegistration.countDown();
      initialized.get(5, SECONDS);

      assertThat(events)
          .containsExactly("removeWorker", "server.start", "addWorker", "addBlobsLocation")
          .inOrder();
      assertThat(registeredWorker.get().getEndpoint()).isEqualTo("worker-1");
      assertThat(registeredWorker.get().getReadOnly()).isTrue();
    } finally {
      stopped.set(true);
      allowRegistration.countDown();
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationWaitsThroughTransientBackplaneFailureOnAddWorker() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    AtomicInteger addWorkerAttempts = new AtomicInteger(0);
    List<ShardWorker> workerAttempts = Collections.synchronizedList(new ArrayList<>());
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    Digest digest = Digest.newBuilder().setHash("def").setSize(8).build();

    when(backplane.isStopped()).thenAnswer(inv -> stopped.get());
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    when(server.start()).thenReturn(server);
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });
    doAnswer(
            inv -> {
              workerAttempts.add(inv.getArgument(0));
              int attempt = addWorkerAttempts.incrementAndGet();
              if (attempt == 1) {
                Thread.sleep(20);
                throw new IOException(Status.UNAVAILABLE.asRuntimeException());
              }
              if (attempt == 2) {
                throw new IOException(Status.DEADLINE_EXCEEDED.asRuntimeException());
              }
              events.add("addWorker-succeeded");
              return null;
            })
        .when(backplane)
        .addWorker(any(ShardWorker.class));
    doAnswer(
            inv -> {
              events.add("addBlobsLocation");
              return null;
            })
        .when(backplane)
        .addBlobsLocation(any(), eq("worker-2"));

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-2",
              /* isCas= */ true,
              name -> false,
              /* skipLoad= */ false,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-2")
                              .setWorkerType(WorkerType.STORAGE.getNumber()),
                          /* isReadOnly= */ () -> false,
                          /* isPausedOrShuttingDown= */ () -> false,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 10000,
                          /* pollIntervalMillis= */ 10)));

      initialized.get(5, SECONDS);

      assertThat(addWorkerAttempts.get()).isEqualTo(3);
      assertThat(workerAttempts.get(2).getExpireAt())
          .isGreaterThan(workerAttempts.get(0).getExpireAt());
      assertThat(events).containsExactly("addWorker-succeeded", "addBlobsLocation").inOrder();
    } finally {
      stopped.set(true);
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationNotCalledWhenShutdownBeforeInitialRegistration() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    CountDownLatch firstAttempt = new CountDownLatch(1);
    Digest digest = Digest.newBuilder().setHash("123").setSize(2).build();

    when(backplane.isStopped()).thenReturn(false);
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    when(server.start()).thenReturn(server);
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });
    doAnswer(
            inv -> {
              firstAttempt.countDown();
              throw new IOException(Status.UNAVAILABLE.asRuntimeException());
            })
        .when(backplane)
        .addWorker(any(ShardWorker.class));

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-3",
              /* isCas= */ true,
              name -> false,
              /* skipLoad= */ false,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-3")
                              .setWorkerType(WorkerType.STORAGE.getNumber()),
                          /* isReadOnly= */ () -> false,
                          /* isPausedOrShuttingDown= */ () -> false,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 10000,
                          /* pollIntervalMillis= */ 10)));

      assertThat(firstAttempt.await(5, SECONDS)).isTrue();
      stopped.set(true);

      assertThrows(ExecutionException.class, () -> initialized.get(5, SECONDS));
      verify(backplane, never()).addBlobsLocation(any(), anyString());
      regThread.get().join(5000);
      assertThat(regThread.get().isAlive()).isFalse();
    } finally {
      stopped.set(true);
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationNotCalledWhenPausedAtStartup() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    Digest digest = Digest.newBuilder().setHash("456").setSize(3).build();

    when(backplane.isStopped()).thenReturn(false);
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    when(server.start()).thenReturn(server);
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-paused",
              /* isCas= */ true,
              name -> false,
              /* skipLoad= */ false,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-paused")
                              .setWorkerType(WorkerType.STORAGE.getNumber()),
                          /* isReadOnly= */ () -> false,
                          /* isPausedOrShuttingDown= */ () -> true,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 10000,
                          /* pollIntervalMillis= */ 10)));

      assertThrows(ExecutionException.class, () -> initialized.get(5, SECONDS));
      verify(backplane, never()).addWorker(any());
      verify(backplane, never()).addBlobsLocation(any(), anyString());
    } finally {
      stopped.set(true);
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @Test
  public void announceBlobLocationWaitsForInitialWorkerRegistration() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Digest digest = Digest.newBuilder().setHash("789").setSize(5).build();
    SettableFuture<Void> initialRegistration = SettableFuture.create();
    CountDownLatch blobAnnounced = new CountDownLatch(1);

    doAnswer(
            inv -> {
              blobAnnounced.countDown();
              return null;
            })
        .when(backplane)
        .addBlobLocation(digest, "worker-put");

    try {
      Future<?> putFuture =
          executor.submit(
              () ->
                  announceBlobLocation(
                      backplane, /* isCas= */ true, "worker-put", initialRegistration, digest));

      assertThat(blobAnnounced.await(100, MILLISECONDS)).isFalse();

      initialRegistration.set(null);
      putFuture.get(5, SECONDS);
      verify(backplane).addBlobLocation(digest, "worker-put");

      SettableFuture<Void> failedRegistration = SettableFuture.create();
      failedRegistration.setException(
          Status.UNAVAILABLE.withDescription("shutdown").asRuntimeException());
      assertThrows(
          StatusRuntimeException.class,
          () ->
              announceBlobLocation(
                  backplane, /* isCas= */ true, "worker-put", failedRegistration, digest));
    } finally {
      initialRegistration.cancel(true);
      executor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationDoesNotBlockFailsafeRegistrationRenewal() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    CountDownLatch secondRegistration = new CountDownLatch(2);
    CountDownLatch addBlobsStarted = new CountDownLatch(1);
    Digest digest = Digest.newBuilder().setHash("renew").setSize(6).build();

    when(backplane.isStopped()).thenAnswer(inv -> stopped.get());
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    when(server.start()).thenReturn(server);
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });
    doAnswer(
            inv -> {
              secondRegistration.countDown();
              return null;
            })
        .when(backplane)
        .addWorker(any(ShardWorker.class));
    doAnswer(
            inv -> {
              addBlobsStarted.countDown();
              assertThat(secondRegistration.await(5, SECONDS)).isTrue();
              return null;
            })
        .when(backplane)
        .addBlobsLocation(any(), eq("worker-renew"));

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-renew",
              /* isCas= */ true,
              name -> false,
              /* skipLoad= */ false,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-renew")
                              .setWorkerType(WorkerType.STORAGE.getNumber()),
                          /* isReadOnly= */ () -> false,
                          /* isPausedOrShuttingDown= */ () -> false,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 50,
                          /* pollIntervalMillis= */ 10)));

      assertThat(addBlobsStarted.await(5, SECONDS)).isTrue();
      initialized.get(5, SECONDS);
    } finally {
      stopped.set(true);
      secondRegistration.countDown();
      secondRegistration.countDown();
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void nonCasWorkerInitializesWithoutAnnouncingBlobs() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean stopped = new AtomicBoolean(false);
    AtomicReference<Thread> regThread = new AtomicReference<>();
    Digest digest = Digest.newBuilder().setHash("exec-only").setSize(7).build();

    when(backplane.isStopped()).thenAnswer(inv -> stopped.get());
    when(server.isShutdown()).thenAnswer(inv -> stopped.get());
    when(server.start()).thenReturn(server);
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      ListenableFuture<Void> initialized =
          startStorageAndRegistration(
              backplane,
              execFileSystem,
              server,
              "worker-exec",
              /* isCas= */ false,
              name -> false,
              /* skipLoad= */ true,
              /* startWritable= */ true,
              stopped::get,
              initialRegistration,
              announceExecutor,
              () ->
                  regThread.set(
                      startFailsafeRegistration(
                          backplane,
                          ShardWorker.newBuilder()
                              .setEndpoint("worker-exec")
                              .setWorkerType(WorkerType.EXECUTE.getNumber()),
                          /* isReadOnly= */ () -> false,
                          /* isPausedOrShuttingDown= */ () -> false,
                          stopped::get,
                          initialRegistration,
                          /* registrationIntervalMillis= */ 10000,
                          /* pollIntervalMillis= */ 10)));

      initialized.get(5, SECONDS);
      verify(backplane, never()).addBlobsLocation(any(), anyString());
    } finally {
      stopped.set(true);
      if (regThread.get() != null) {
        regThread.get().interrupt();
        regThread.get().join(5000);
      }
      announceExecutor.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  public void addBlobsLocationNotCalledWhenServerStartFails() throws Exception {
    Backplane backplane = mock(Backplane.class);
    ExecFileSystem execFileSystem = mock(ExecFileSystem.class);
    Server server = mock(Server.class);
    ExecutorService announceExecutor = Executors.newSingleThreadExecutor();
    AtomicBoolean registrationStarted = new AtomicBoolean(false);
    Digest digest = Digest.newBuilder().setHash("bind-fail").setSize(9).build();

    when(backplane.isStopped()).thenReturn(false);
    when(server.start()).thenThrow(new IOException("address already in use"));
    when(execFileSystem.start(any(), any(), anyBoolean(), anyBoolean()))
        .thenAnswer(
            inv -> {
              Consumer<List<Digest>> onDigests = inv.getArgument(0);
              onDigests.accept(ImmutableList.of(digest));
              return immediateFuture(null);
            });

    SettableFuture<Void> initialRegistration = SettableFuture.create();
    try {
      assertThrows(
          IOException.class,
          () ->
              startStorageAndRegistration(
                  backplane,
                  execFileSystem,
                  server,
                  "worker-bind-fail",
                  /* isCas= */ true,
                  name -> false,
                  /* skipLoad= */ false,
                  /* startWritable= */ true,
                  () -> false,
                  initialRegistration,
                  announceExecutor,
                  () -> registrationStarted.set(true)));

      assertThat(registrationStarted.get()).isFalse();
      verify(backplane, never()).addWorker(any());
      verify(backplane, never()).addBlobsLocation(any(), anyString());
    } finally {
      announceExecutor.shutdownNow();
    }
  }
}
