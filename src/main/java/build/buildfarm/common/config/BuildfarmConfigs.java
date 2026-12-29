// Copyright 2022-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.common.config;

import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.ExecutionProperties;
import build.buildfarm.common.ExecutionWrapperProperties;
import build.buildfarm.common.Size;
import build.buildfarm.common.SystemProcessors;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.devtools.common.options.OptionsParser;
import com.google.devtools.common.options.OptionsParsingException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.naming.ConfigurationException;
import lombok.Data;
import lombok.extern.java.Log;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.AbstractConstruct;
import org.yaml.snakeyaml.constructor.Constructor;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.Tag;

@Data
@Log
public final class BuildfarmConfigs {
  private static BuildfarmConfigs buildfarmConfigs;
  private static Constructor constructor;

  private static final long DEFAULT_CAS_SIZE = 2147483648L; // 2 * 1024 * 1024 * 1024

  @VisibleForTesting static final int DEFAULT_MAX_SIZE_PERCENT = 90;

  private static final class ImportConstruct extends AbstractConstruct {
    String configsBasePath;

    public ImportConstruct(String configsBasePath) {
      this.configsBasePath = configsBasePath;
    }

    @Override
    public Object construct(Node node) {
      final ScalarNode scalarNode = (ScalarNode) node;
      final String value = scalarNode.getValue();
      try (InputStream input = Files.newInputStream(Path.of(configsBasePath + "/" + value))) {
        final Yaml yaml = new Yaml(constructor);
        return yaml.load(input);
      } catch (NoSuchFileException ex) {
        throw new RuntimeException("Could not find config file: " + value);
      } catch (IOException ex) {
        throw new RuntimeException("Could not read config file: " + value, ex);
      }
    }
  }

  private static class BuildfarmConfigsConstructor extends Constructor {
    public BuildfarmConfigsConstructor(String configsBasePath, LoaderOptions loaderOptions) {
      super(loaderOptions);
      yamlConstructors.put(new Tag("!include"), new ImportConstruct(configsBasePath));
    }
  }

  private DigestUtil.HashFunction digestFunction = DigestUtil.HashFunction.SHA256;
  private long defaultActionTimeout = 600;
  private long maximumActionTimeout = 3600;
  private long maxEntrySizeBytes = 2147483648L; // 2 * 1024 * 1024 * 1024
  private int prometheusPort = 9090;
  private boolean allowSymlinkTargetAbsolute = false;
  private Server server = new Server();
  private Backplane backplane = new Backplane();
  private Worker worker = new Worker();
  private ExecutionWrappers executionWrappers = new ExecutionWrappers();

  private BuildfarmConfigs() {}

  public static BuildfarmConfigs getInstance() {
    if (buildfarmConfigs == null) {
      buildfarmConfigs = new BuildfarmConfigs();
    }
    return buildfarmConfigs;
  }

  public static BuildfarmConfigs loadConfigs(Path configLocation) throws IOException {
    Path parent = configLocation.getParent();
    if (parent == null || !Files.isDirectory(parent)) {
      log.info("Loading configs from single file: " + configLocation);
      Yaml yaml = new Yaml(new Constructor(buildfarmConfigs.getClass(), new LoaderOptions()));
      buildfarmConfigs = yaml.load(Files.newInputStream(configLocation));
      if (buildfarmConfigs == null) {
        throw new RuntimeException("Could not load configs from path: " + configLocation);
      }
      log.info(buildfarmConfigs.toString());
      return buildfarmConfigs;
    }

    try (InputStream inputStream = Files.newInputStream(configLocation)) {
      constructor =
          new BuildfarmConfigsConstructor(
              configLocation.getParent().toString(), new LoaderOptions());
      Yaml yaml = new Yaml(constructor);
      Map<String, Object> customConfigs = yaml.load(inputStream);
      log.info(yaml.dump(customConfigs));
      yaml = new Yaml(new Constructor(buildfarmConfigs.getClass(), new LoaderOptions()));
      buildfarmConfigs = yaml.load(yaml.dump(customConfigs));
      if (buildfarmConfigs == null) {
        throw new RuntimeException("Could not load configs from path: " + configLocation);
      }
      log.info(buildfarmConfigs.toString());
      return buildfarmConfigs;
    }
  }

  public static BuildfarmConfigs loadServerConfigs(String[] args) throws ConfigurationException {
    OptionsParser parser = getOptionsParser(ServerOptions.class, args);
    ServerOptions options = parser.getOptions(ServerOptions.class);
    try {
      buildfarmConfigs = loadConfigs(getConfigurationPath(parser));
    } catch (IOException e) {
      log.severe("Could not parse yml configuration file." + e);
      throw new RuntimeException(e);
    }
    if (!Strings.isNullOrEmpty(options.publicName)) {
      buildfarmConfigs.getServer().setPublicName(options.publicName);
    }
    if (options.port > 0) {
      buildfarmConfigs.getServer().setPort(options.port);
    }
    if (options.prometheusPort >= 0) {
      buildfarmConfigs.setPrometheusPort(options.prometheusPort);
    }
    if (!Strings.isNullOrEmpty(options.redisUri)) {
      buildfarmConfigs.getBackplane().setRedisUri(options.redisUri);
    }
    adjustServerConfigs(buildfarmConfigs);
    return buildfarmConfigs;
  }

  public static BuildfarmConfigs loadWorkerConfigs(String[] args) throws ConfigurationException {
    OptionsParser parser = getOptionsParser(ShardWorkerOptions.class, args);
    ShardWorkerOptions options = parser.getOptions(ShardWorkerOptions.class);
    try {
      buildfarmConfigs = loadConfigs(getConfigurationPath(parser));
    } catch (IOException e) {
      log.severe("Could not parse yml configuration file." + e);
      throw new RuntimeException(e);
    }
    if (!Strings.isNullOrEmpty(options.publicName)) {
      buildfarmConfigs.getWorker().setPublicName(options.publicName);
    }
    if (options.port >= 0) {
      buildfarmConfigs.getWorker().setPort(options.port);
    }
    if (options.prometheusPort >= 0) {
      buildfarmConfigs.setPrometheusPort(options.prometheusPort);
    }
    if (!Strings.isNullOrEmpty(options.redisUri)) {
      buildfarmConfigs.getBackplane().setRedisUri(options.redisUri);
    }
    if (!Strings.isNullOrEmpty(options.root)) {
      buildfarmConfigs.getWorker().setRoot(options.root);
    }
    adjustWorkerConfigs(buildfarmConfigs);
    return buildfarmConfigs;
  }

  private static OptionsParser getOptionsParser(Class clazz, String[] args)
      throws ConfigurationException {
    OptionsParser parser = OptionsParser.newOptionsParser(clazz);
    try {
      parser.parse(args);
    } catch (OptionsParsingException e) {
      log.severe("Could not parse options provided." + e);
      throw new RuntimeException(e);
    }

    return parser;
  }

  private static Path getConfigurationPath(OptionsParser parser) throws ConfigurationException {
    // source config from env variable
    if (!Strings.isNullOrEmpty(System.getenv("CONFIG_PATH"))) {
      return Path.of(System.getenv("CONFIG_PATH"));
    }

    // source config from cli
    List<String> residue = parser.getResidue();
    if (residue.isEmpty()) {
      log.info("Usage: CONFIG_PATH");
      log.info(parser.describeOptions(Collections.emptyMap(), OptionsParser.HelpVerbosity.LONG));
      throw new ConfigurationException("A valid path to a configuration file must be provided.");
    }

    return Path.of(residue.getFirst());
  }

  private static void adjustServerConfigs(BuildfarmConfigs configs) {
    configs
        .getServer()
        .setPublicName(
            adjustPublicName(configs.getServer().getPublicName(), configs.getServer().getPort()));
    adjustRedisUri(configs);
  }

  private static void adjustWorkerConfigs(BuildfarmConfigs configs) throws ConfigurationException {
    configs
        .getWorker()
        .setPublicName(
            adjustPublicName(configs.getWorker().getPublicName(), configs.getWorker().getPort()));
    adjustRedisUri(configs);
    adjustCompressedBlobTransfer(configs);

    // Automatically set disk space to maxSizePercent of the worker volume.
    // User configured value in .yaml will always take precedence.
    for (Cas storage : configs.getWorker().getStorages()) {
      deriveCasStorage(storage);
    }

    adjustExecuteStageWidth(configs);
    adjustInputFetchStageWidth(configs);

    checkExecutionWrapperAvailability(configs);
  }

  private static void adjustExecuteStageWidth(BuildfarmConfigs configs) {
    if (!Strings.isNullOrEmpty(System.getenv("EXECUTION_STAGE_WIDTH"))) {
      configs
          .getWorker()
          .setExecuteStageWidth(Integer.parseInt(System.getenv("EXECUTION_STAGE_WIDTH")));
      log.info(
          String.format(
              "executeStageWidth overwritten to %d", configs.getWorker().getExecuteStageWidth()));
      return;
    }

    if (configs.getWorker().getExecuteStageWidth() == 0) {
      int processorCount = SystemProcessors.get();
      int widthOffset = configs.getWorker().getExecuteStageWidthOffset();
      configs.getWorker().setExecuteStageWidth(Math.max(1, processorCount - widthOffset));
      log.info(
          String.format(
              "executeStageWidth modified to %d", configs.getWorker().getExecuteStageWidth()));
    }
  }

  private static void adjustInputFetchStageWidth(BuildfarmConfigs configs) {
    if (configs.getWorker().getInputFetchStageWidth() == 0) {
      configs
          .getWorker()
          .setInputFetchStageWidth(Math.max(1, configs.getWorker().getExecuteStageWidth() / 5));
      log.info(
          String.format(
              "executeInputFetchWidth modified to %d",
              configs.getWorker().getInputFetchStageWidth()));
    }
  }

  private static String adjustPublicName(String publicName, int port) {
    // use configured value
    if (!Strings.isNullOrEmpty(publicName)) {
      return publicName;
    }

    // use environment override (useful for containerized deployment)
    if (!Strings.isNullOrEmpty(System.getenv("INSTANCE_NAME"))) {
      publicName = System.getenv("INSTANCE_NAME");
      log.info(String.format("publicName overwritten to %s", publicName));
      return publicName;
    }

    // derive a value
    if (Strings.isNullOrEmpty(publicName)) {
      try {
        publicName = InetAddress.getLocalHost().getHostAddress() + ":" + port;
        log.info(String.format("publicName derived to %s", publicName));
        return publicName;
      } catch (Exception e) {
        log.severe("publicName could not be derived:" + e);
      }
    }

    return publicName;
  }

  private static void adjustCompressedBlobTransfer(BuildfarmConfigs configs) {
    // use environment override (useful for containerized deployment)
    if (!Strings.isNullOrEmpty(System.getenv("COMPRESSED_BLOB_TRANSFER"))) {
      configs
          .getWorker()
          .setCompressedBlobTransfer(
              Boolean.parseBoolean(System.getenv("COMPRESSED_BLOB_TRANSFER")));
      log.info(
          String.format(
              "compressedBlobTransfer modified to %b",
              configs.getWorker().isCompressedBlobTransfer()));
    }
  }

  private static void adjustRedisUri(BuildfarmConfigs configs) {
    // use environment override (useful for containerized deployment)
    if (!Strings.isNullOrEmpty(System.getenv("REDIS_URI"))) {
      configs.getBackplane().setRedisUri(System.getenv("REDIS_URI"));
      log.info(
          String.format("RedisUri modified to %s", configs.getBackplane().getRedisUriMasked()));
    }
  }

  @VisibleForTesting
  static void validateCasStorageSizeConfig(Cas storage) throws ConfigurationException {
    long maxSizeBytes = storage.getMaxSizeBytes();
    Integer maxSizePercent = storage.getMaxSizePercent();
    if (maxSizeBytes < 0) {
      throw new ConfigurationException("maxSizeBytes must be non-negative, got: " + maxSizeBytes);
    }
    if (maxSizeBytes != 0 && maxSizePercent != null) {
      throw new ConfigurationException(
          "maxSizeBytes and maxSizePercent cannot both be set; please use one or the other");
    }
    if (maxSizePercent != null && (maxSizePercent <= 0 || maxSizePercent > 100)) {
      throw new ConfigurationException(
          "maxSizePercent must be between 1 and 100, got: " + maxSizePercent);
    }
  }

  @VisibleForTesting
  static void validateCasEvictorConfig(Cas storage) throws ConfigurationException {
    int lowWatermarkPercent = storage.getLowWatermarkPercent();
    Integer configuredPercent = storage.getMaxSizePercent();
    int maxSizePercent = configuredPercent != null ? configuredPercent : 0;
    long maxSizeBytes = storage.getMaxSizeBytes();
    // 0 is the auto-derive sentinel. The bound must match Worker.computeLowBytes' interpretation:
    // in percent-mode (maxSizePercent > 0) both percentages share filesystem-total as their base,
    // so the sweep target must stay below the hard cap (lowWatermarkPercent < maxSizePercent);
    // in bytes-mode (maxSizePercent == 0) lowWatermarkPercent is a percent of the cap itself,
    // so the upper bound is 100.
    int upperBoundExclusive = maxSizePercent > 0 ? maxSizePercent : 100;
    if (lowWatermarkPercent < 0 || lowWatermarkPercent >= upperBoundExclusive) {
      throw new ConfigurationException(
          "lowWatermarkPercent must be < "
              + (maxSizePercent > 0 ? "maxSizePercent (" + maxSizePercent + ")" : "100")
              + " (with 0 = auto-derive); got: "
              + lowWatermarkPercent);
    }
    if (lowWatermarkPercent > 0 && maxSizePercent == 0 && maxSizeBytes == 0) {
      throw new ConfigurationException(
          "lowWatermarkPercent is set but neither maxSizeBytes nor maxSizePercent is configured;"
              + " there is no cap to compute a watermark against");
    }
    long wakeBudgetMillis = storage.getEvictorWakeBudgetMillis();
    // Floor at 1 ms so a misconfiguration cannot starve actual eviction work; cap at
    // 1 s so a misconfiguration cannot wedge MPSC drain behind a long sweep.
    if (wakeBudgetMillis < 1L || wakeBudgetMillis > 1000L) {
      throw new ConfigurationException(
          "evictorWakeBudgetMillis must be in [1, 1000]; got: " + wakeBudgetMillis);
    }
    long heartbeatMillis = storage.getEvictorIdleHeartbeatMillis();
    if (heartbeatMillis < 100L || heartbeatMillis > 60_000L) {
      throw new ConfigurationException(
          "evictorIdleHeartbeatMillis must be in [100, 60000] (100 ms to 1 min); got: "
              + heartbeatMillis);
    }
    if (wakeBudgetMillis >= heartbeatMillis) {
      throw new ConfigurationException(
          "evictorWakeBudgetMillis ("
              + wakeBudgetMillis
              + ") must be < evictorIdleHeartbeatMillis ("
              + heartbeatMillis
              + "); the heartbeat is the backstop for missed wake signals and must outlast a"
              + " sweep");
    }
    // 0 is the auto-derive sentinel; an explicit shard count must be a power of two so the
    // hash(key) & (N - 1) routing is uniform and the snapshot filenames remain stable.
    int evictorShards = storage.getEvictorShards();
    if (evictorShards < 0) {
      throw new ConfigurationException(
          "evictorShards must be >= 0 (0 = auto-derive); got: " + evictorShards);
    }
    if (evictorShards > 0 && Integer.bitCount(evictorShards) != 1) {
      throw new ConfigurationException(
          "evictorShards must be a power of two (or 0 to auto-derive); got: " + evictorShards);
    }
    if (evictorShards > 0) {
      // Resolve the cap (percent-mode included) so the bound is checked even before maxSizeBytes is
      // persisted, rather than being skipped and deferred to a constructor crash at startup.
      long effectiveMaxSizeBytes = resolveMaxSizeBytes(storage);
      int maxShardCount =
          Size.maxShardCountForEntrySize(
              effectiveMaxSizeBytes, getInstance().getMaxEntrySizeBytes());
      if (evictorShards > maxShardCount) {
        throw new ConfigurationException(
            "evictorShards must be <= "
                + maxShardCount
                + " for maxSizeBytes="
                + effectiveMaxSizeBytes
                + " and maxEntrySizeBytes="
                + getInstance().getMaxEntrySizeBytes()
                + "; use fewer shards or lower maxEntrySizeBytes");
      }
    }
  }

  @VisibleForTesting
  static void deriveCasStorage(Cas storage) throws ConfigurationException {
    validateCasStorageSizeConfig(storage);
    if (storage.getMaxSizeBytes() == 0) {
      storage.setMaxSizeBytes(resolveMaxSizeBytes(storage));
      log.info(String.format("CAS size changed to %d", storage.getMaxSizeBytes()));
    }
    validateCasEvictorConfig(storage);
  }

  /**
   * The effective CAS byte cap: explicit {@code maxSizeBytes}, else the percent-of-filesystem cap
   * (falling back to {@link #DEFAULT_CAS_SIZE} if the filesystem size is unavailable). Does not
   * mutate {@code storage}.
   */
  private static long resolveMaxSizeBytes(Cas storage) {
    long maxSizeBytes = storage.getMaxSizeBytes();
    if (maxSizeBytes > 0) {
      return maxSizeBytes;
    }
    Integer configuredPercent = storage.getMaxSizePercent();
    int maxSizePercent = configuredPercent != null ? configuredPercent : DEFAULT_MAX_SIZE_PERCENT;
    try {
      return (long)
          (getInstance().getWorker().getValidRoot().toFile().getTotalSpace()
              * (maxSizePercent / 100.0));
    } catch (Exception e) {
      log.warning("Failed to determine filesystem size, falling back to default CAS size: " + e);
      return DEFAULT_CAS_SIZE;
    }
  }

  @SuppressWarnings("PMD.ConfusingArgumentToVarargsMethod")
  private static ExecutionWrapperProperties createExecutionWrapperProperties(
      BuildfarmConfigs configs) {
    // Create a mapping from the execution wrappers to the features they enable.
    ExecutionWrapperProperties wrapperProperties = new ExecutionWrapperProperties();
    wrapperProperties.mapping.put(
        new ArrayList<String>(Arrays.asList(configs.getExecutionWrappers().getCgroups2())),
        new ArrayList<String>(
            Arrays.asList(
                "limit_execution",
                ExecutionProperties.CORES,
                ExecutionProperties.MIN_CORES,
                ExecutionProperties.MAX_CORES,
                ExecutionProperties.MIN_MEM,
                ExecutionProperties.MAX_MEM)));

    wrapperProperties.mapping.put(
        new ArrayList<String>(Arrays.asList(configs.getExecutionWrappers().getLinuxSandbox())),
        new ArrayList<String>(
            Arrays.asList(
                ExecutionProperties.LINUX_SANDBOX,
                ExecutionProperties.BLOCK_NETWORK,
                ExecutionProperties.TMPFS)));

    wrapperProperties.mapping.put(
        new ArrayList<String>(Arrays.asList(configs.getExecutionWrappers().getAsNobody())),
        new ArrayList<String>(Arrays.asList(ExecutionProperties.AS_NOBODY)));

    wrapperProperties.mapping.put(
        new ArrayList<String>(Arrays.asList(configs.getExecutionWrappers().getProcessWrapper())),
        new ArrayList<String>(Arrays.asList(ExecutionProperties.PROCESS_WRAPPER)));

    return wrapperProperties;
  }

  private static void checkExecutionWrapperAvailability(BuildfarmConfigs configs) {
    ExecutionWrapperProperties wrapperProperties = createExecutionWrapperProperties(configs);

    // Find missing tools, and warn the user that missing tools mean missing features.
    wrapperProperties.mapping.forEach(
        (tools, features) ->
            tools.forEach(
                (tool) -> {
                  if (Files.notExists(Path.of(tool))) {
                    String message =
                        String.format(
                            "the execution wrapper %s is missing and therefore the following"
                                + " features will not be available: %s",
                            tool, String.join(", ", features));
                    log.warning(message);
                  }
                }));
  }
}
