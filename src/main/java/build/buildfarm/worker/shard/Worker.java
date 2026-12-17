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

import static build.buildfarm.cas.ContentAddressableStorages.createGrpcCAS;
import static build.buildfarm.common.Claim.Stage.REPORT_RESULT_STAGE;
import static build.buildfarm.common.config.Backplane.BACKPLANE_TYPE.SHARD;
import static build.buildfarm.common.grpc.Channels.createChannel;
import static build.buildfarm.common.io.Utils.formatIOError;
import static build.buildfarm.common.io.Utils.getUser;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.logging.Level.INFO;
import static java.util.logging.Level.SEVERE;

import build.bazel.remote.execution.v2.ActionCacheGrpc;
import build.bazel.remote.execution.v2.ActionCacheGrpc.ActionCacheFutureStub;
import build.bazel.remote.execution.v2.ActionResult;
import build.bazel.remote.execution.v2.Compressor;
import build.bazel.remote.execution.v2.ExecuteResponse;
import build.bazel.remote.execution.v2.ExecutedActionMetadata;
import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.ac.ActionCache;
import build.buildfarm.ac.ActionCache.NullActionCache;
import build.buildfarm.backplane.Backplane;
import build.buildfarm.cas.ContentAddressableStorage;
import build.buildfarm.cas.ContentAddressableStorage.Blob;
import build.buildfarm.cas.MemoryCAS;
import build.buildfarm.cas.cfc.CASFileCache;
import build.buildfarm.cas.cfc.DirectoryEntryCFC;
import build.buildfarm.cas.cfc.LegacyDirectoryCFC;
import build.buildfarm.common.BuildfarmExecutors;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.Dispenser;
import build.buildfarm.common.EmptyInputStreamFactory;
import build.buildfarm.common.FailoverInputStreamFactory;
import build.buildfarm.common.InputStreamFactory;
import build.buildfarm.common.LoggingMain;
import build.buildfarm.common.ZstdDecompressingOutputStream.FixedBufferPool;
import build.buildfarm.common.ZstdDecompressingOutputStream.ZstdFixedBufferPool;
import build.buildfarm.common.config.AC;
import build.buildfarm.common.config.BuildfarmConfigs;
import build.buildfarm.common.config.Cas;
import build.buildfarm.common.config.GrpcMetrics;
import build.buildfarm.common.function.InterruptingConsumer;
import build.buildfarm.common.grpc.DeadlineStubSupplier;
import build.buildfarm.common.grpc.Retrier;
import build.buildfarm.common.grpc.Retrier.Backoff;
import build.buildfarm.common.grpc.TracingMetadataUtils.ServerHeadersInterceptor;
import build.buildfarm.common.services.ByteStreamService;
import build.buildfarm.common.services.ContentAddressableStorageService;
import build.buildfarm.fs.ac.FileSystemActionCache;
import build.buildfarm.instance.Instance;
import build.buildfarm.instance.stub.StubInstance;
import build.buildfarm.metrics.prometheus.PrometheusPublisher;
import build.buildfarm.server.services.ActionCacheService;
import build.buildfarm.server.services.CapabilitiesService;
import build.buildfarm.shard.RemoteInputStreamFactory;
import build.buildfarm.shard.WorkerStubs;
import build.buildfarm.shard.ac.ShardActionCache;
import build.buildfarm.shard.ac.WorkerShardActionCache;
import build.buildfarm.shard.backplane.RedisShardBackplane;
import build.buildfarm.shard.codec.ShardCodec;
import build.buildfarm.stub.ac.StubActionCache;
import build.buildfarm.v1test.Digest;
import build.buildfarm.v1test.PipelineChange;
import build.buildfarm.v1test.QueuedOperationMetadata;
import build.buildfarm.v1test.ShardWorker;
import build.buildfarm.v1test.WorkerExecutedMetadata;
import build.buildfarm.worker.CFCExecFileSystem;
import build.buildfarm.worker.CFCLinkExecFileSystem;
import build.buildfarm.worker.ExecFileSystem;
import build.buildfarm.worker.ExecuteActionStage;
import build.buildfarm.worker.ExecutionContext;
import build.buildfarm.worker.FuseCAS;
import build.buildfarm.worker.InputFetchStage;
import build.buildfarm.worker.MatchStage;
import build.buildfarm.worker.Pipeline;
import build.buildfarm.worker.PipelineStage;
import build.buildfarm.worker.PutOperationStage;
import build.buildfarm.worker.ReportResultStage;
import build.buildfarm.worker.SuperscalarPipelineStage;
import build.buildfarm.worker.WorkerEventObserver;
import build.buildfarm.worker.cgroup.Group;
import build.buildfarm.worker.resources.LocalResourceSet;
import build.buildfarm.worker.resources.LocalResourceSet.PoolResource;
import build.buildfarm.worker.resources.LocalResourceSetUtils;
import com.github.luben.zstd.ZstdInputStreamNoFinalizer;
import com.google.common.base.Strings;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import com.google.longrunning.Operation;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.grpc.Channel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.Status.Code;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import io.grpc.services.AdminInterface;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.UserPrincipal;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Collectors;
import javax.naming.ConfigurationException;
import lombok.extern.java.Log;
import org.jspecify.annotations.Nullable;

@Log
public final class Worker extends LoggingMain {
  /* all docs on using this from io.opentelemetry.semconv result in failure */
  private static final AttributeKey SERVICE_NAME = AttributeKey.stringKey("service.name");

  private static final java.util.logging.Logger nettyLogger =
      java.util.logging.Logger.getLogger("io.grpc.netty");
  private final Counter healthCheckMetric =
      Counter.build()
          .name("health_check")
          .labelNames("lifecycle")
          .help("Service health check.")
          .register();
  private final Counter workerPausedMetric =
      Counter.build().name("worker_paused").help("Worker paused.").register();
  private final Gauge executionSlotUsage = // now Market stock - balance
      Gauge.build().name("execution_slot_usage").help("Execution slot Usage.").register();
  private final Gauge executionSlotsTotal =
      Gauge.build()
          .name("execution_slots_total")
          .help("Total execution slots configured on worker.")
          .register();
  private final Gauge inputFetchSlotsTotal =
      Gauge.build()
          .name("input_fetch_slots_total")
          .help("Total input fetch slots configured on worker.")
          .register();
  private final Gauge reportResultSlotsTotal =
      Gauge.build()
          .name("report_result_slots_total")
          .help("Total report result slots configured on worker.")
          .register();
  private final Counter fetchedBytesTotal =
      Counter.build()
          .name("fetched_bytes_total")
          .help("Total number of bytes fetched for executions.")
          .register();
  private final Counter createdLinkedDirectoriesTotal =
      Counter.build()
          .name("created_linked_directories_total")
          .help("Total number of novel linked input directories created.")
          .register();
  private final Counter completedExecutions =
      Counter.build().name("completed_operations").help("Completed operations.").register();

  private static final int shutdownWaitTimeInSeconds = 10;

  private static BuildfarmConfigs configs = BuildfarmConfigs.getInstance();

  private boolean isPaused = false;

  private WorkerInstance instance;

  private final HealthStatusManager healthStatusManager = new HealthStatusManager();

  private Server server;
  private Path root;
  private ExecFileSystem execFileSystem;
  private ActionCache actionCache;
  private Pipeline pipeline;
  private PipelineStage matchStage;
  private ShardWorkerContext context;
  private Backplane backplane;
  private LoadingCache<String, StubInstance> workerStubs;
  private AtomicBoolean released = new AtomicBoolean(true);
  private AtomicBoolean shutdownInitiated = new AtomicBoolean(false);
  private final SettableFuture<Void> initialRegistration = SettableFuture.create();
  private volatile Thread failsafeRegistrationThread;
  private boolean startWritable = true;
  private SdkTracerProvider oTelSdkTracerProvider;
  private final PrometheusPublisher prometheusPublisher = new PrometheusPublisher();

  /**
   * The method will prepare the worker for graceful shutdown when the worker is ready. Note on
   * using stderr here instead of log. By the time this is called in PreDestroy, the log is no
   * longer available and is not logging messages.
   */
  public void prepareWorkerForGracefulShutdown() {
    if (configs.getWorker().getGracefulShutdownSeconds() == 0) {
      log.info(
          "Graceful Shutdown is not enabled. Worker is shutting down without finishing executions"
              + " in progress.");
    } else {
      log.info(
          "Graceful Shutdown - The current worker will not be registered again and should be"
              + " shutdown gracefully!");
      context.prepareForGracefulShutdown();
      int scanRate = 30; // check every 30 seconds
      int timeWaited = 0;
      int timeOut = configs.getWorker().getGracefulShutdownSeconds();
      try {
        if (pipeline.isEmpty()) {
          log.info("Graceful Shutdown - no work in the pipeline.");
        } else {
          log.info("Graceful Shutdown - waiting for executions to finish.");
        }
        while (!pipeline.isEmpty() && timeWaited < timeOut) {
          SECONDS.sleep(scanRate);
          timeWaited += scanRate;
          log.info(
              String.format(
                  "Graceful Shutdown - Pipeline is still not empty after %d seconds.", timeWaited));
        }
      } catch (InterruptedException e) {
        log.info(
            "Graceful Shutdown - The worker gracefully shutdown is interrupted: " + e.getMessage());
      } finally {
        log.info(
            String.format(
                "Graceful Shutdown - It took the worker %d seconds to %s",
                timeWaited,
                pipeline.isEmpty()
                    ? "finish all actions"
                    : "gracefully shutdown but still cannot finish all actions"));
      }
    }
  }

  private Worker() {
    super("BuildFarmShardWorker");
  }

  private Operation stripOperation(Operation operation) {
    return instance.stripOperation(operation);
  }

  private static class ReleaseClaimStage extends PutOperationStage {
    public ReleaseClaimStage(InterruptingConsumer<Operation> onPut) {
      super(onPut);
    }

    @Override
    public void put(ExecutionContext executionContext) throws InterruptedException {
      executionContext.claim.release();
      super.put(executionContext);
    }
  }

  private Server createServer(
      ServerBuilder<?> serverBuilder,
      Instance instance,
      WorkerProfileService workerProfileService) {
    serverBuilder
        .addService(healthStatusManager.getHealthService())
        .addService(new CapabilitiesService(instance))
        .addService(new ContentAddressableStorageService(instance))
        .addService(new ActionCacheService(instance, /* isWritable= */ true))
        .addService(new ByteStreamService(instance))
        .addService(new WorkerControl(this))
        .addService(ProtoReflectionServiceV1.newInstance());
    if (configs.getWorker().isGrpcChannelz()) {
      serverBuilder.addServices(AdminInterface.getStandardServices());
    }
    serverBuilder.addService(workerProfileService);

    GrpcMetrics.handleGrpcMetricIntercepts(serverBuilder, configs.getWorker().getGrpcMetrics());
    serverBuilder.intercept(new ServerHeadersInterceptor(meta -> {}));
    if (configs.getServer().getMaxInboundMessageSizeBytes() != 0) {
      serverBuilder.maxInboundMessageSize(configs.getServer().getMaxInboundMessageSizeBytes());
    }
    if (configs.getServer().getMaxInboundMetadataSize() != 0) {
      serverBuilder.maxInboundMetadataSize(configs.getServer().getMaxInboundMetadataSize());
    }
    return serverBuilder.build();
  }

  @SuppressWarnings("SynchronizationOnLocalVariableOrMethodParameter")
  private ExecFileSystem createFuseExecFileSystem(
      InputStreamFactory remoteInputStreamFactory, ContentAddressableStorage storage) {
    InputStreamFactory storageInputStreamFactory =
        (compressor, digest, offset) -> {
          checkArgument(compressor == Compressor.Value.IDENTITY);
          return storage.get(digest).getData().substring((int) offset).newInput();
        };

    InputStreamFactory localPopulatingInputStreamFactory =
        (compressor, blobDigest, offset) -> {
          // FIXME use write
          ByteString content =
              ByteString.readFrom(
                  remoteInputStreamFactory.newInput(compressor, blobDigest, offset));

          // needs some treatment for compressor
          if (offset == 0) {
            // extra computations
            Blob blob =
                new Blob(content, new DigestUtil(HashFunction.get(blobDigest.getDigestFunction())));
            // here's hoping that our digest matches...
            try {
              storage.put(blob);
            } catch (InterruptedException e) {
              throw new IOException(e);
            }
          }

          return content.newInput();
        };
    return new FuseExecFileSystem(
        root,
        new FuseCAS(
            root,
            new EmptyInputStreamFactory(
                new FailoverInputStreamFactory(
                    storageInputStreamFactory, localPopulatingInputStreamFactory))),
        storage);
  }

  private @Nullable UserPrincipal getOwner(String name, FileSystem fileSystem)
      throws ConfigurationException {
    try {
      return getUser(name, fileSystem);
    } catch (IOException e) {
      ConfigurationException configException =
          new ConfigurationException("Could not locate " + name);
      configException.initCause(e);
      throw configException;
    }
  }

  private ExecFileSystem createExecFileSystem(
      InputStreamFactory remoteInputStreamFactory,
      ExecutorService removeDirectoryService,
      ExecutorService accessRecorder,
      ExecutorService fetchService,
      ContentAddressableStorage storage,
      LocalResourceSet resourceSet,
      String ownerName,
      List<String> ownerNames,
      WorkerEventObserver workerEventObserver)
      throws ConfigurationException {
    checkState(storage != null, "no exec fs cas specified");
    if (storage instanceof CASFileCache cfc) {
      FileSystem fileSystem = cfc.getRoot().getFileSystem();
      PoolResource execOwnerIndexResource = null;
      ImmutableMap<String, UserPrincipal> owners = ImmutableMap.of();
      // there's some sense that ownerNames might be specifiable as 1, but not 2, and 3 being the
      // minimum passing the config validation
      if (ownerNames.isEmpty()) {
        if (!Strings.isNullOrEmpty(ownerName)) {
          owners = ImmutableMap.of(ownerName, getOwner(ownerName, fileSystem));
          execOwnerIndexResource =
              new PoolResource(new Dispenser<>(ownerName), REPORT_RESULT_STAGE);
        }
      } else {
        ImmutableMap.Builder<String, UserPrincipal> builder = ImmutableMap.builder();
        for (String name : ownerNames) {
          UserPrincipal owner = getOwner(name, fileSystem);
          if (owner == null) {
            throw new ConfigurationException("could not locate user " + name);
          }
          builder.put(name, getOwner(name, fileSystem));
        }
        owners = builder.build();
        execOwnerIndexResource =
            new PoolResource(new ArrayDeque<>(owners.keySet()), REPORT_RESULT_STAGE);
      }
      if (execOwnerIndexResource != null) {
        resourceSet.poolResources.put(
            ShardWorkerContext.EXEC_OWNER_RESOURCE_NAME, execOwnerIndexResource);
      }

      return createCFCExecFileSystem(
          removeDirectoryService, accessRecorder, fetchService, cfc, owners, workerEventObserver);
    } else {
      // FIXME not the only fuse backing capacity...
      return createFuseExecFileSystem(remoteInputStreamFactory, storage);
    }
  }

  /**
   * Fetch every blob compressed and decompress locally, so that a worker to worker transfer moves
   * fewer bytes than the blob itself.
   */
  static InputStreamFactory zstdDecompressingInputStreamFactory(
      InputStreamFactory base, FixedBufferPool zstdBufferPool) {
    return (compressor, digest, offset) -> {
      InputStream zstdStream = base.newInput(Compressor.Value.ZSTD, digest, offset);
      if (compressor != Compressor.Value.IDENTITY) {
        return zstdStream;
      }
      try {
        return new ZstdInputStreamNoFinalizer(zstdStream, new ZstdFixedBufferPool(zstdBufferPool));
      } catch (IOException | RuntimeException e) {
        // The decompressor takes its pool buffer in the constructor, which throws when the
        // borrow times out. Nothing else holds zstdStream, so the remote read stays open.
        try {
          zstdStream.close();
        } catch (IOException closeError) {
          e.addSuppressed(closeError);
        }
        throw e;
      }
    };
  }

  private static ActionCache createGrpcActionCache(AC ac) {
    Channel channel = createChannel(ac.getTarget());
    Duration timeout = Durations.fromSeconds(ac.getTimeout());
    Supplier<ActionCacheFutureStub> stubSupplier = () -> ActionCacheGrpc.newFutureStub(channel);
    return new StubActionCache(
        new DeadlineStubSupplier<>(timeout, stubSupplier), ac.getInstanceName(), ac.isReadOnly());
  }

  private static ActionCache createFileSystemActionCache(
      AC ac, ContentAddressableStorage storage, Path root, ActionCache delegate, Executor executor)
      throws ConfigurationException, IOException {
    return new FileSystemActionCache(
        ac.getMaxEntries(),
        ac.getValidPath(root),
        storage,
        new DigestUtil(HashFunction.get(ac.getDigestFunction())),
        ac.getSaveIntervalSecs(),
        delegate,
        executor);
  }

  private static ActionCache createActionCache(
      AC ac,
      ActionCache delegate,
      ContentAddressableStorage storage,
      Backplane backplane,
      Path root,
      LoadingCache<String, ? extends Instance> workerStubs,
      Random rand,
      ListeningExecutorService service)
      throws ConfigurationException, IOException {
    switch (ac.getType()) {
      default:
        throw new IllegalArgumentException("Invalid ac type specified");
      case BACKPLANE:
        // is the "local cache" really just another AC configuration, with memory/caffiene, with a
        // delegate to XXX?
        return new ShardActionCache(ac.getMaxLocalCacheSize(), backplane, service);
      case GRPC:
        // this isn't quite true, we can definitely apply some delegation semantics
        checkState(delegate == null, "grpc ac cannot delegate");
        return createGrpcActionCache(ac);
      case FILESYSTEM:
        return createFileSystemActionCache(ac, storage, root, delegate, service);
      case SHARD:
        return new WorkerShardActionCache(
            ac.getMaxLocalCacheSize(), backplane, workerStubs, rand, service);
    }
  }

  private ActionCache createActionCaches(
      ContentAddressableStorage storage,
      ListeningExecutorService service,
      List<AC> acs,
      LoadingCache<String, ? extends Instance> workerStubs,
      Random rand)
      throws ConfigurationException, IOException {
    ActionCache actionCache = null;
    ActionCache delegate = new NullActionCache();
    for (AC ac : Lists.reverse(acs)) {
      actionCache =
          createActionCache(ac, delegate, storage, backplane, root, workerStubs, rand, service);
      delegate = actionCache;
    }
    return actionCache;
  }

  private CASFileCache createStorages(
      InputStreamFactory remoteInputStreamFactory,
      ExecutorService removeDirectoryService,
      Executor accessRecorder,
      FixedBufferPool zstdBufferPool,
      List<Cas> storages)
      throws ConfigurationException {
    ContentAddressableStorage storage = null;
    ContentAddressableStorage delegate = null;
    boolean delegateSkipLoad = false;
    for (Cas cas : Lists.reverse(storages)) {
      storage =
          createStorage(
              remoteInputStreamFactory,
              removeDirectoryService,
              accessRecorder,
              zstdBufferPool,
              cas,
              delegate,
              delegateSkipLoad);
      delegate = storage;
      delegateSkipLoad = cas.isSkipLoad();
    }
    return (CASFileCache) storage;
  }

  private ContentAddressableStorage createStorage(
      InputStreamFactory remoteInputStreamFactory,
      ExecutorService removeDirectoryService,
      Executor accessRecorder,
      FixedBufferPool zstdBufferPool,
      Cas cas,
      ContentAddressableStorage delegate,
      boolean delegateSkipLoad)
      throws ConfigurationException {
    switch (cas.getType()) {
      default:
        throw new IllegalArgumentException("Invalid cas type specified");
      case MEMORY:
      case FUSE: // FIXME have FUSE refer to a name for storage backing, and topo
        return new MemoryCAS(cas.getMaxSizeBytes(), this::onStoragePut, delegate);
      case GRPC:
        checkState(delegate == null, "grpc cas cannot delegate");
        return createGrpcCAS(cas);
      case FILESYSTEM:
        return createCASFileCache(
            root.resolve(cas.getValidPath(root)),
            cas,
            configs.getMaxEntrySizeBytes(), // TODO make this a configurable value for each cas
            removeDirectoryService,
            accessRecorder,
            /* storage= */ Maps.newConcurrentMap(),
            zstdBufferPool,
            this::onStoragePut,
            delegate == null ? this::onStorageExpire : (digests) -> {},
            delegate,
            delegateSkipLoad,
            remoteInputStreamFactory);
    }
  }

  private CASFileCache createCASFileCache(
      Path root,
      Cas cas,
      long maxEntrySizeInBytes,
      ExecutorService expireService,
      Executor accessRecorder,
      ConcurrentMap<String, CASFileCache.Entry> storage,
      FixedBufferPool zstdBufferPool,
      Consumer<Digest> onPut,
      Consumer<Iterable<Digest>> onExpire,
      @Nullable ContentAddressableStorage delegate,
      boolean delegateSkipLoad,
      InputStreamFactory externalInputStreamFactory) {
    if (configs.getWorker().isLegacyDirectoryFileCache()) {
      return new LegacyDirectoryCFC(
          root,
          cas.getMaxSizeBytes(),
          maxEntrySizeInBytes, // TODO make this a configurable value for each cas
          cas.getHexBucketLevels(),
          cas.isFileDirectoriesIndexInMemory(),
          cas.isExecRootCopyFallback(),
          expireService,
          accessRecorder,
          storage,
          LegacyDirectoryCFC.DEFAULT_DIRECTORIES_INDEX_NAME,
          zstdBufferPool,
          onPut,
          onExpire,
          delegate,
          delegateSkipLoad,
          externalInputStreamFactory);
    }
    return new DirectoryEntryCFC(
        root,
        cas.getMaxSizeBytes(),
        maxEntrySizeInBytes,
        cas.getHexBucketLevels(),
        expireService,
        accessRecorder,
        storage,
        zstdBufferPool,
        onPut,
        onExpire,
        delegate,
        delegateSkipLoad,
        externalInputStreamFactory);
  }

  private ExecFileSystem createCFCExecFileSystem(
      ExecutorService removeDirectoryService,
      ExecutorService accessRecorder,
      ExecutorService fetchService,
      CASFileCache fileCache,
      ImmutableMap<String, UserPrincipal> owners,
      WorkerEventObserver workerEventObserver) {
    if (configs.getWorker().isLinkExecFileSystem()) {
      return new CFCLinkExecFileSystem(
          root,
          fileCache,
          owners,
          configs.getWorker().isLinkInputDirectories(),
          configs.getWorker().getLinkedInputDirectories(),
          configs.isAllowSymlinkTargetAbsolute(),
          removeDirectoryService,
          accessRecorder,
          fetchService,
          workerEventObserver);
    } else {
      return new CFCExecFileSystem(
          root,
          fileCache,
          owners,
          configs.isAllowSymlinkTargetAbsolute(),
          removeDirectoryService,
          accessRecorder,
          fetchService,
          workerEventObserver);
    }
  }

  private void onStoragePut(Digest digest) {
    announceBlobLocation(
        backplane,
        configs.getWorker().getCapabilities().isCas(),
        configs.getWorker().getPublicName(),
        initialRegistration,
        digest);
  }

  private void failInitialRegistration(String description) {
    initialRegistration.setException(
        Status.UNAVAILABLE.withDescription(description).asRuntimeException());
  }

  private static void awaitInitialRegistration(ListenableFuture<Void> initialRegistration) {
    try {
      initialRegistration.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw Status.CANCELLED.withCause(e).asRuntimeException();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      throw Status.fromThrowable(cause != null ? cause : e).asRuntimeException();
    }
  }

  static void announceBlobLocation(
      Backplane backplane,
      boolean isCas,
      String publicName,
      ListenableFuture<Void> initialRegistration,
      Digest digest) {
    try {
      // if the worker is a CAS member, it can send/modify blobs in the backplane.
      if (isCas) {
        awaitInitialRegistration(initialRegistration);
        backplane.addBlobLocation(digest, publicName);
      }
    } catch (IOException e) {
      throw Status.fromThrowable(e).asRuntimeException();
    }
  }

  private void onStorageExpire(Iterable<Digest> digests) {
    if (configs.getWorker().getCapabilities().isCas()) {
      try {
        // if the worker is a CAS member, it can send/modify blobs in the backplane.
        backplane.removeBlobsLocation(digests, configs.getWorker().getPublicName());
      } catch (IOException e) {
        throw Status.fromThrowable(e).asRuntimeException();
      }
    }
  }

  private static void removeWorker(Backplane backplane, String name) {
    try {
      backplane.removeWorker(name, "removing self prior to initialization");
    } catch (IOException e) {
      Status status = Status.fromThrowable(e);
      if (status.getCode() != Code.UNAVAILABLE && status.getCode() != Code.DEADLINE_EXCEEDED) {
        throw status.asRuntimeException();
      }
      log.log(INFO, "backplane was unavailable or overloaded, deferring removeWorker");
    }
  }

  private static void addBlobsLocation(
      Backplane backplane,
      boolean isCas,
      BooleanSupplier isStopped,
      List<Digest> digests,
      String name) {
    if (!isCas) {
      return;
    }
    while (!isStopped.getAsBoolean()) {
      try {
        backplane.addBlobsLocation(digests, name);
        return;
      } catch (IOException e) {
        Status status = Status.fromThrowable(e);
        if (status.getCode() != Code.UNAVAILABLE && status.getCode() != Code.DEADLINE_EXCEEDED) {
          throw status.asRuntimeException();
        }
      }
    }
    throw Status.UNAVAILABLE.withDescription("worker or backplane stopped").asRuntimeException();
  }

  private static boolean addWorker(
      Backplane backplane, BooleanSupplier isStopped, Supplier<ShardWorker> workerSupplier) {
    while (!isStopped.getAsBoolean()) {
      try {
        backplane.addWorker(workerSupplier.get());
        return true;
      } catch (IOException e) {
        Status status = Status.fromThrowable(e);
        if (status.getCode() != Code.UNAVAILABLE && status.getCode() != Code.DEADLINE_EXCEEDED) {
          throw status.asRuntimeException();
        }
      }
    }
    return false;
  }

  private boolean isWorkerPausedFromNewWork() {
    try {
      File pausedFile = new File(configs.getWorker().getRoot() + "/.paused");
      if (pausedFile.exists() && !isPaused) {
        isPaused = true;
        log.log(Level.INFO, "The current worker is paused from taking on new work!");
        context.prepareForGracefulShutdown();
        workerPausedMetric.inc();
      }
    } catch (Exception e) {
      log.log(Level.WARNING, "Could not open .paused file.", e);
    }
    return isPaused;
  }

  static Thread startFailsafeRegistration(
      Backplane backplane,
      ShardWorker.Builder worker,
      Supplier<Boolean> isReadOnly,
      BooleanSupplier isPausedOrShuttingDown,
      BooleanSupplier isStopped,
      SettableFuture<Void> initialRegistration,
      int registrationIntervalMillis,
      int pollIntervalMillis) {
    int registrationOffsetMillis = registrationIntervalMillis * 3;
    Thread thread =
        new Thread(
            new Runnable() {
              long workerRegistrationExpiresAt = 0;

              ShardWorker nextRegistration(long now) {
                return worker
                    .setExpireAt(now + registrationOffsetMillis)
                    .setReadOnly(isReadOnly.get())
                    .build();
              }

              long nextInterval(long now) {
                return now + registrationIntervalMillis;
              }

              void registerIfExpired() {
                if (isPausedOrShuttingDown.getAsBoolean()) {
                  initialRegistration.setException(
                      Status.UNAVAILABLE
                          .withDescription(
                              "worker is paused or shutting down before initial registration")
                          .asRuntimeException());
                  return;
                }
                long now = System.currentTimeMillis();
                if (now >= workerRegistrationExpiresAt) {
                  // worker must be registered to match
                  if (addWorker(
                      backplane,
                      () -> isStopped.getAsBoolean() || isPausedOrShuttingDown.getAsBoolean(),
                      () -> nextRegistration(System.currentTimeMillis()))) {
                    initialRegistration.set(null);
                    // update every 10 seconds
                    workerRegistrationExpiresAt = nextInterval(System.currentTimeMillis());
                  } else {
                    initialRegistration.setException(
                        Status.UNAVAILABLE
                            .withDescription(
                                "worker registration stopped before initial registration")
                            .asRuntimeException());
                  }
                }
              }

              @Override
              public void run() {
                try {
                  while (!isStopped.getAsBoolean()) {
                    registerIfExpired();
                    Thread.sleep(pollIntervalMillis);
                  }
                } catch (InterruptedException e) {
                  // ignore
                } catch (Throwable t) {
                  initialRegistration.setException(t);
                  throw t;
                } finally {
                  initialRegistration.setException(
                      Status.UNAVAILABLE
                          .withDescription(
                              "worker registration stopped before initial registration")
                          .asRuntimeException());
                }
              }
            },
            "Worker.failsafeRegistration");
    thread.start();
    return thread;
  }

  static ListenableFuture<Void> startStorageAndRegistration(
      Backplane backplane,
      ExecFileSystem execFileSystem,
      Server server,
      String publicName,
      boolean isCas,
      Predicate<String> isValidRootEntry,
      boolean skipLoad,
      boolean startWritable,
      BooleanSupplier isStopped,
      SettableFuture<Void> initialRegistration,
      Executor announceExecutor,
      Runnable startRegistration)
      throws IOException, InterruptedException {
    removeWorker(backplane, publicName);

    Queue<List<Digest>> startupDigests = new ConcurrentLinkedQueue<>();
    ListenableFuture<Void> fileSystemStarted =
        execFileSystem.start(startupDigests::add, isValidRootEntry, skipLoad, startWritable);

    server.start();
    startRegistration.run();

    return Futures.transformAsync(
        Futures.allAsList(fileSystemStarted, initialRegistration),
        ignored -> {
          for (List<Digest> digests : startupDigests) {
            addBlobsLocation(backplane, isCas, isStopped, digests, publicName);
          }
          return Futures.immediateFuture(null);
        },
        announceExecutor);
  }

  private long loadWorkerStartTimeInMillis() {
    try {
      File cache = new File(configs.getWorker().getRoot() + "/cache");
      return Files.readAttributes(cache.toPath(), BasicFileAttributes.class)
          .creationTime()
          .toMillis();
    } catch (IOException e) {
      return System.currentTimeMillis();
    }
  }

  public void start() throws ConfigurationException, InterruptedException, IOException {
    released.set(false);
    String session = UUID.randomUUID().toString();
    ServerBuilder<?> serverBuilder = ServerBuilder.forPort(configs.getWorker().getPort());
    String identifier = "buildfarm-worker-" + configs.getWorker().getPublicName() + "-" + session;
    root = configs.getWorker().getValidRoot();
    if (configs.getWorker().getPublicName().isEmpty()) {
      throw new ConfigurationException("worker's public name should not be empty");
    }

    workerStubs =
        WorkerStubs.create(
            Duration.newBuilder().setSeconds(configs.getServer().getGrpcTimeout()).build());

    if (SHARD.equals(configs.getBackplane().getType())) {
      backplane =
          new RedisShardBackplane(
              identifier,
              /* subscribeToBackplane= */ true,
              /* runFailsafeOperation= */ false,
              this::stripOperation,
              ShardCodec.DEFAULT_CODEC);
      backplane.start(configs.getWorker().getPublicName(), workerStubs::invalidate);
    } else {
      throw new IllegalArgumentException("Shard Backplane not set in config");
    }

    ExecutorService removeDirectoryService = BuildfarmExecutors.getRemoveDirectoryPool();
    ExecutorService accessRecorder = newSingleThreadExecutor();
    ExecutorService fetchService = BuildfarmExecutors.getFetchServicePool();
    FixedBufferPool zstdBufferPool =
        new FixedBufferPool(
            configs.getWorker().getZstdBufferPoolSize(),
            // com.google.protobuf.Duration owns the simple name in this file.
            java.time.Duration.ofMillis(
                configs.getWorker().getZstdBufferPoolBorrowTimeoutMillis()));
    Gauge.build()
        .name("zstd_buffer_pool_used")
        .help("Current number of Zstd decompression buffers active")
        .create()
        .setChild(
            new Gauge.Child() {
              @Override
              public double get() {
                return zstdBufferPool.getNumActive();
              }
            })
        .register();

    int inputFetchStageWidth = configs.getWorker().getInputFetchStageWidth();
    int executeStageWidth = configs.getWorker().getExecuteStageWidth();
    int reportResultStageWidth = configs.getWorker().getReportResultStageWidth();
    LocalResourceSet resourceSet = LocalResourceSetUtils.create(configs.getWorker().getResources());
    List<String> execOwners = configs.getWorker().getExecOwners();
    // need to adapt this to executionMarket
    if (!execOwners.isEmpty()
        && execOwners.size() < inputFetchStageWidth + executeStageWidth + reportResultStageWidth) {
      throw new ConfigurationException(
          "execOwners is not large enough to fill requested stage widths");
    }

    /** need to tie all of the below up together */
    String oTelURL = configs.getWorker().getOpenTelemetryURL();
    Tracer tracer;
    if (!oTelURL.isEmpty()) {
      Resource resource = Resource.getDefault().toBuilder().put(SERVICE_NAME, "Buildfarm").build();
      oTelSdkTracerProvider =
          SdkTracerProvider.builder()
              .setResource(resource)
              .addSpanProcessor(
                  SpanProcessorConfig.batchSpanProcessor(
                      SpanExporterConfig.otlpHttpSpanExporter(oTelURL)))
              .build();

      OpenTelemetry oTel =
          OpenTelemetrySdk.builder().setTracerProvider(oTelSdkTracerProvider).build();

      tracer = oTel.getTracer("Buildfarm Worker");
    } else {
      tracer = null;
    }

    WorkerEventObserver workerEventObserver =
        new WorkerEventObserver() {
          @Override
          public void onFetched(long numBytes) {
            fetchedBytesTotal.inc(numBytes);
          }

          @Override
          public void onCreatedLinkedDirectory() {
            createdLinkedDirectoriesTotal.inc();
          }

          @Override
          public void onCompletedExecution(Operation execution) {
            captureExecutionMetric(execution);
            completedExecutions.inc();
          }

          void captureExecutionMetric(Operation execution) {
            // otel metrics bucketing for:

            RequestMetadata requestMetadata;
            try {
              if (execution.getMetadata().is(QueuedOperationMetadata.class)) {
                QueuedOperationMetadata queuedOperationMetadata =
                    execution.getMetadata().unpack(QueuedOperationMetadata.class);
                requestMetadata = queuedOperationMetadata.getRequestMetadata();
              } else {
                requestMetadata = RequestMetadata.getDefaultInstance();
              }
            } catch (InvalidProtocolBufferException e) {
              requestMetadata = RequestMetadata.getDefaultInstance();
            }

            // requestMetadata:
            // getCorrelatedInvocationsId
            // getToolInvocationId?
            // getActionMnemonic
            // getTargetId
            if (execution.getResultCase() == Operation.ResultCase.RESPONSE) {
              ExecuteResponse response;
              try {
                response = execution.getResponse().unpack(ExecuteResponse.class);
              } catch (InvalidProtocolBufferException e) {
                // unlikely, as this is the only message we put into this field
                response = ExecuteResponse.getDefaultInstance();
              }
              if (response.hasResult()) {
                ActionResult result = response.getResult();
                int statusCode = response.getStatus().getCode();
                int exitCode = result.getExitCode();
                if (result.hasExecutionMetadata()) {
                  // metadata:
                  // with IF, EX, RR durations
                  ExecutedActionMetadata executionMetadata = result.getExecutionMetadata();

                  recordMetric(
                      spanBuilderDecorator(
                          requestMetadata.getCorrelatedInvocationsId(),
                          requestMetadata.getToolInvocationId(),
                          requestMetadata.getActionMnemonic(),
                          requestMetadata.getTargetId(),
                          execution.getName()),
                      statusCode,
                      exitCode,
                      executionMetadata);
                }
              }
            }
          }

          Consumer<SpanBuilder> spanBuilderDecorator(
              String correlatedInvocationsId,
              String toolInvocationId,
              String actionMnemonic,
              String targetId,
              String name) {
            // further parse correlatedInvocationsId to get out host/user qualifier?
            return spanBuilder ->
                spanBuilder
                    .setAttribute("correlated invocations id", correlatedInvocationsId)
                    .setAttribute("tool invocation id", toolInvocationId)
                    .setAttribute("action mnemonic", actionMnemonic)
                    .setAttribute("target id", targetId)
                    .setAttribute("name", name);
          }

          void recordSpan(
              Consumer<SpanBuilder> decorator,
              Consumer<Context> withContext,
              String name,
              Timestamp start,
              Timestamp end) {
            if (tracer != null) {
              SpanBuilder builder = tracer.spanBuilder(name);
              decorator.accept(builder);
              Span span =
                  builder.setStartTimestamp(Timestamps.toNanos(start), NANOSECONDS).startSpan();
              if (withContext != null) {
                withContext.accept(Context.current().with(span));
              }
              span.end(Timestamps.toNanos(end), NANOSECONDS);
            }
          }

          private static void decorateExecution(
              SpanBuilder spanBuilder, ExecutedActionMetadata metadata) {
            WorkerExecutedMetadata workerExecutedMetadata = null;
            // awkward that we have to deserialize these through the Any, but hopefully fast enough
            // given the immediate construction
            for (Any auxiliaryMetadata : metadata.getAuxiliaryMetadataList()) {
              if (auxiliaryMetadata.is(WorkerExecutedMetadata.class)) {
                try {
                  // take the first WorkerExecutedMetadata
                  workerExecutedMetadata = auxiliaryMetadata.unpack(WorkerExecutedMetadata.class);
                  break;
                } catch (InvalidProtocolBufferException e) {
                  // unlikely
                }
              }
            }

            if (workerExecutedMetadata != null) {
              for (Map.Entry<String, Long> entry : workerExecutedMetadata.getUsage().entrySet()) {
                spanBuilder.setAttribute("usage." + entry.getKey(), entry.getValue());
              }
            }
          }

          private static void decorateResult(
              SpanBuilder spanBuilder, int statusCode, int exitCode) {
            spanBuilder.setAttribute("exit_code", exitCode);
            spanBuilder.setAttribute(
                "status_code", com.google.rpc.Code.forNumber(statusCode).toString());
          }

          void recordMetric(
              Consumer<SpanBuilder> decorator,
              int statusCode,
              int exitCode,
              ExecutedActionMetadata metadata) {
            recordSpan(
                decorator,
                parent -> recordAction(parent, statusCode, exitCode, metadata),
                "action",
                metadata.getQueuedTimestamp(),
                metadata.getOutputUploadCompletedTimestamp());
          }

          Consumer<SpanBuilder> parented(Context parent, Consumer<SpanBuilder> delegate) {
            return spanBuilder -> {
              spanBuilder.setParent(parent);
              if (delegate != null) {
                delegate.accept(spanBuilder);
              }
            };
          }

          void recordAction(
              Context parent, int statusCode, int exitCode, ExecutedActionMetadata metadata) {
            // otel
            recordSpan(
                parented(parent, null),
                null,
                "action queued",
                metadata.getQueuedTimestamp(),
                metadata.getWorkerStartTimestamp());
            recordSpan(
                parented(parent, null),
                null,
                "action input fetch",
                metadata.getInputFetchStartTimestamp(),
                metadata.getInputFetchCompletedTimestamp());
            recordSpan(
                parented(parent, spanBuilder -> decorateExecution(spanBuilder, metadata)),
                null,
                "action execution",
                metadata.getExecutionStartTimestamp(),
                metadata.getExecutionCompletedTimestamp());
            recordSpan(
                parented(parent, spanBuilder -> decorateResult(spanBuilder, statusCode, exitCode)),
                null,
                "action report result",
                metadata.getOutputUploadStartTimestamp(),
                metadata.getOutputUploadCompletedTimestamp());
          }
        };

    /** end tie up section */
    Random rand = new Random();
    InputStreamFactory remoteInputStreamFactory =
        new RemoteInputStreamFactory(
            configs.getWorker().getPublicName(),
            backplane,
            rand,
            workerStubs,
            (worker, t, context) -> {});
    if (configs.getWorker().isCompressedBlobTransfer()) {
      remoteInputStreamFactory =
          zstdDecompressingInputStreamFactory(remoteInputStreamFactory, zstdBufferPool);
    }
    CASFileCache storage =
        createStorages(
            remoteInputStreamFactory,
            removeDirectoryService,
            accessRecorder,
            zstdBufferPool,
            configs.getWorker().getStorages());
    // may modify resourceSet to provide additional resources
    execFileSystem =
        createExecFileSystem(
            remoteInputStreamFactory,
            removeDirectoryService,
            accessRecorder,
            fetchService,
            storage,
            resourceSet,
            configs.getWorker().getExecOwner(),
            execOwners,
            workerEventObserver);

    List<AC> acs = configs.getWorker().getAcs();
    actionCache =
        createActionCaches(
            storage, listeningDecorator(removeDirectoryService), acs, workerStubs, rand);

    instance =
        new WorkerInstance(configs.getWorker().getPublicName(), backplane, storage, actionCache);

    // Create the appropriate writer for the context
    CasWriter writer;
    if (!configs.getWorker().getCapabilities().isCas()) {
      Retrier retrier = new Retrier(Backoff.sequential(5), Retrier.DEFAULT_IS_RETRIABLE);
      writer =
          new RemoteCasWriter(
              backplane, workerStubs, retrier, configs.getWorker().isCompressedBlobTransfer());
    } else {
      writer = new LocalCasWriter(execFileSystem);
    }

    String endpointName = configs.getWorker().getPublicName();
    String hostName = InetAddress.getLocalHost().getHostName();

    context =
        new ShardWorkerContext(
            endpointName,
            ImmutableList.of(endpointName, hostName, identifier),
            Duration.newBuilder().setSeconds(configs.getWorker().getOperationPollPeriod()).build(),
            backplane::pollExecution,
            inputFetchStageWidth,
            executeStageWidth,
            reportResultStageWidth,
            configs.getWorker().getInputFetchDeadline(),
            configs.getWorker().getReportResultDeadline(),
            backplane,
            execFileSystem,
            new EmptyInputStreamFactory(
                new FailoverInputStreamFactory(
                    execFileSystem.getStorage(), remoteInputStreamFactory)),
            configs.getWorker().getExecutionPolicies(),
            instance,
            Duration.newBuilder().setSeconds(configs.getDefaultActionTimeout()).build(),
            Duration.newBuilder().setSeconds(configs.getMaximumActionTimeout()).build(),
            configs.getWorker().getDefaultMaxCores(),
            configs.getWorker().isLimitGlobalExecution(),
            configs.getWorker().isOnlyMulticoreTests(),
            configs.getWorker().isAllowBringYourOwnContainer(),
            configs.getWorker().isErrorOperationRemainingResources(),
            configs.getWorker().isErrorOperationOutputSizeExceeded(),
            configs.getWorker().isExecutionMarket(),
            configs.getWorker().getIgnoreMarketExecutionMnemonics(),
            resourceSet,
            writer,
            workerEventObserver);

    // initial balance for market is available slots
    final int marketStock = context.market().balance();
    context.market().onChangeBalance(balance -> executionSlotUsage.set(marketStock - balance));

    pipeline = new Pipeline();
    SuperscalarPipelineStage inputFetchStage = null;
    ExecuteActionStage executeActionStage = null;
    SuperscalarPipelineStage reportResultStage = null;
    PutOperationStage completeStage = null;
    if (configs.getWorker().getCapabilities().isExecution()) {
      // all claims should be released upon pipeline completion, but it is safe to ensure that
      // they are whether empty or not, so do so.
      completeStage = new ReleaseClaimStage(operation -> context.deactivate(operation.getName()));
      PipelineStage errorStage = completeStage; /* new ErrorStage(); */
      reportResultStage = new ReportResultStage(context, completeStage, errorStage);
      executeActionStage = new ExecuteActionStage(context, reportResultStage, errorStage);
      // FIXME this implies and requires that context::requeue performs the context::deactivate
      // function
      PipelineStage releaseClaimAndRequeueStage = new ReleaseClaimStage(context::requeue);
      inputFetchStage =
          new InputFetchStage(context, executeActionStage, releaseClaimAndRequeueStage);
      matchStage = new MatchStage(context, inputFetchStage, releaseClaimAndRequeueStage);

      pipeline.add(matchStage, 4);
      pipeline.add(inputFetchStage, 3);
      pipeline.add(executeActionStage, 2);
      pipeline.add(reportResultStage, 1);
    }

    WorkerProfileService workerProfileService =
        new WorkerProfileService(
            endpointName,
            configs.getWorker().getPublicName(),
            storage,
            matchStage,
            inputFetchStage,
            executeActionStage,
            reportResultStage,
            completeStage);
    server = createServer(serverBuilder, instance, workerProfileService);

    // ignore filename of specified fs ACs in clean
    Set<String> permittedRootEntries =
        acs.stream().map(AC::getFilename).collect(Collectors.toUnmodifiableSet());

    boolean skipLoad = configs.getWorker().getStorages().getFirst().isSkipLoad();
    Backplane startedBackplane = backplane;
    Server startedServer = server;
    BooleanSupplier isStopped =
        () -> startedBackplane.isStopped() || shutdownInitiated.get() || startedServer.isShutdown();
    BooleanSupplier isPausedOrShuttingDown =
        () -> context.inGracefulShutdown() || isWorkerPausedFromNewWork();
    ListenableFuture<Void> workerInitialized =
        startStorageAndRegistration(
            startedBackplane,
            execFileSystem,
            startedServer,
            configs.getWorker().getPublicName(),
            configs.getWorker().getCapabilities().isCas(),
            permittedRootEntries::contains,
            skipLoad,
            startWritable,
            isStopped,
            initialRegistration,
            removeDirectoryService,
            () -> {
              ShardWorker.Builder worker =
                  ShardWorker.newBuilder()
                      .setEndpoint(configs.getWorker().getPublicName())
                      .setWorkerType(configs.getWorker().getWorkerType())
                      .setFirstRegisteredAt(loadWorkerStartTimeInMillis());
              failsafeRegistrationThread =
                  startFailsafeRegistration(
                      startedBackplane,
                      worker,
                      storage::isReadOnly,
                      isPausedOrShuttingDown,
                      isStopped,
                      initialRegistration,
                      /* registrationIntervalMillis= */ 10000,
                      /* pollIntervalMillis= */ 1000);
            });

    Futures.addCallback(
        workerInitialized,
        new FutureCallback<>() {
          @Override
          public void onSuccess(Void result) {
            log.log(INFO, String.format("%s initialized", identifier));
            healthStatusManager.setStatus(
                HealthStatusManager.SERVICE_NAME_ALL_SERVICES, ServingStatus.SERVING);
            prometheusPublisher.startHttpServer(configs.getPrometheusPort());
          }

          @Override
          public void onFailure(Throwable t) {
            log.log(SEVERE, "worker initialization failure", t);
          }
        },
        directExecutor());

    pipeline.start();
    healthCheckMetric.labels("start").inc();
    inputFetchSlotsTotal.set(inputFetchStageWidth);
    executionSlotsTotal.set(marketStock);
    reportResultSlotsTotal.set(reportResultStageWidth);
  }

  @Override
  protected void onShutdown() throws InterruptedException {
    initiateShutdown();
    awaitRelease();
  }

  private void awaitTermination() throws InterruptedException {
    pipeline.join();
    pipeline = null;
    if (configs.getWorker().getCapabilities().isExecution()) {
      initiateShutdown();
    }
    if (server != null && !server.isTerminated()) {
      int retries = 5;
      while (retries > 0) {
        if (shutdownInitiated.get()) {
          server.shutdown();
          retries--;
        }
        if (server.awaitTermination(shutdownWaitTimeInSeconds, SECONDS)) {
          retries = 1;
          break;
        }
      }
      if (retries == 0) {
        server.shutdownNow();
        server.awaitTermination();
      }
    }
  }

  public Iterable<PipelineChange> pipelineChange(Iterable<PipelineChange> changes) {
    for (PipelineChange change : changes) {
      for (PipelineStage stage : pipeline) {
        if (change.getStage().equals(stage.getName())) {
          stage.setPaused(change.getPaused());
          if (change.getWidth() > 0) {
            stage.setWidth(change.getWidth());
          }
        }
      }
    }

    return Iterables.transform(
        pipeline,
        stage ->
            PipelineChange.newBuilder()
                .setStage(stage.getName())
                .setPaused(stage.isPaused())
                .setWidth(stage.getWidth())
                .build());
  }

  public void initiateShutdown() {
    if (context != null) {
      context.prepareForGracefulShutdown();
    }
    if (pipeline != null) {
      pipeline.interrupt(matchStage);
    }
    if (server != null) {
      server.shutdown();
    }
    shutdownInitiated.set(true);
    failInitialRegistration("worker is shutting down");
  }

  private synchronized void awaitRelease() throws InterruptedException {
    while (!released.get()) {
      wait();
    }
  }

  public synchronized void stop() throws InterruptedException {
    try {
      shutdown();
    } finally {
      released.set(true);
      notify();
    }
  }

  private void shutdown() throws InterruptedException {
    log.info("*** shutting down gRPC server since JVM is shutting down");
    prepareWorkerForGracefulShutdown();
    shutdownInitiated.set(true);
    failInitialRegistration("worker is shutting down");
    if (failsafeRegistrationThread != null) {
      failsafeRegistrationThread.interrupt();
    }
    // Clean-up any cgroups that were possibly created/mutated.
    Group.onShutdown();
    prometheusPublisher.stopHttpServer();
    boolean interrupted = Thread.interrupted();
    if (pipeline != null) {
      log.log(INFO, "Closing the pipeline");
      try {
        pipeline.close();
      } catch (InterruptedException e) {
        Thread.interrupted();
        interrupted = true;
      }
    }
    healthStatusManager.setStatus(
        HealthStatusManager.SERVICE_NAME_ALL_SERVICES, ServingStatus.NOT_SERVING);
    healthCheckMetric.labels("stop").inc();
    executionSlotsTotal.set(0);
    inputFetchSlotsTotal.set(0);
    if (actionCache != null) {
      actionCache.stop();
    }
    if (execFileSystem != null) {
      log.info("Stopping exec filesystem");
      try {
        execFileSystem.stop();
      } catch (IOException e) {
        log.log(SEVERE, "error shutting down exec filesystem", e);
      }
      execFileSystem = null;
    }
    if (server != null) {
      log.info("Shutting down the server");
      server.shutdown();

      try {
        server.awaitTermination(shutdownWaitTimeInSeconds, SECONDS);
      } catch (InterruptedException e) {
        interrupted = true;
        log.log(SEVERE, "interrupted while waiting for server shutdown", e);
      } finally {
        server.shutdownNow();
      }
      server = null;
    }
    if (backplane != null) {
      try {
        backplane.stop();
        backplane = null;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (workerStubs != null) {
      workerStubs.invalidateAll();
      workerStubs = null;
    }
    if (oTelSdkTracerProvider != null) {
      oTelSdkTracerProvider.close();
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
      throw new InterruptedException();
    }
    log.info("*** server shut down");
  }

  public static void main(String[] args) throws Exception {
    // Only log severe log messages from Netty. Otherwise it logs warnings that look like this:
    //
    // 170714 08:16:28.552:WT 18 [io.grpc.netty.NettyServerHandler.onStreamError] Stream Error
    // io.netty.handler.codec.http2.Http2Exception$StreamException: Received DATA frame for an
    // unknown stream 11369
    nettyLogger.setLevel(SEVERE);

    configs = BuildfarmConfigs.loadWorkerConfigs(args);
    Worker worker = new Worker();
    try {
      worker.start();
      worker.awaitTermination();
    } catch (IOException e) {
      log.severe(formatIOError(e));
    } catch (InterruptedException e) {
      log.log(Level.WARNING, "interrupted", e);
    } catch (Exception e) {
      log.log(Level.SEVERE, "Error running application", e);
    } finally {
      worker.stop();
    }
  }
}
