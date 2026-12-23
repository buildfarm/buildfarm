// Copyright 2020-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.common;

import io.prometheus.client.Gauge;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import lombok.extern.java.Log;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

/**
 * @class WorkerIndexer
 * @brief Handle the reindexing the CAS entries based on a departing worker.
 * @details When workers leave the cluster, the CAS keys must be updated to inform other workers
 *     that they can no longer obtain CAS data from the missing worker.
 */
@Log
public class WorkerIndexer {
  private static final Gauge indexerKeysRemovedGauge =
      Gauge.build()
          .name("cas_indexer_removed_keys")
          .labelNames("node")
          .help("Indexer results - Number of keys removed")
          .register();
  private static final Gauge indexerHostsRemovedGauge =
      Gauge.build()
          .name("cas_indexer_removed_hosts")
          .labelNames("node")
          .help("Indexer results - Number of hosts removed")
          .register();

  /**
   * @brief Handle the reindexing the CAS entries based on a departing worker.
   * @details This is intended to be called by a service endpoint as part of gracefully shutting
   *     down a worker.
   * @param cluster An established redis cluster.
   * @param settings Settings on how to traverse the CAS and which worker to remove.
   * @return Results from re-indexing the worker in the CAS.
   * @note Suggested return identifier: indexResults.
   */
  public static CasIndexResults removeWorkerIndexesFromCas(
      UnifiedJedis jedis, CasIndexSettings settings) {
    CasIndexResults results = new CasIndexResults();

    if (jedis instanceof JedisCluster cluster) {
      removeWorkerIndexesFromCluster(cluster, Jedis::new, settings, results);
    } else {
      reindexNode(jedis, jedis.toString(), jedis::scan, settings, results);
    }
    return results;
  }

  private static boolean isMasterNode(Jedis node) {
    List<Object> role = node.role();
    if (role == null || role.isEmpty()) {
      return false;
    }
    Object first = role.get(0);
    if (first instanceof byte[] bytes) {
      return "master".equalsIgnoreCase(new String(bytes, StandardCharsets.UTF_8));
    }
    return "master".equalsIgnoreCase(String.valueOf(first));
  }

  static void removeWorkerIndexesFromCluster(
      JedisCluster cluster,
      Function<Connection, Jedis> nodeFactory,
      CasIndexSettings settings,
      CasIndexResults results) {
    // JedisCluster only supports SCAN commands with MATCH patterns containing hash-tags.
    // This prevents us from using the cluster's SCAN to traverse all of the CAS.
    // That's why we choose to scan each primary node individually.
    for (ConnectionPool pool : cluster.getClusterNodes().values()) {
      try (Jedis node = nodeFactory.apply(pool.getResource())) {
        if (!isMasterNode(node)) {
          continue;
        }
        reindexNode(cluster, node.toString(), node::scan, settings, results);
      }
    }
  }

  /**
   * @brief Scan all CAS entires on existing Jedis node and remove particular worker indices.
   * @details Results are accumulated onto.
   * @param cluster An established redis cluster.
   * @param nodeName Identifier for the scanned node.
   * @param scanner SCAN implementation for the node.
   * @param settings Settings on how to traverse the CAS and which worker to remove.
   * @param results Accumulating results from performing reindexing.
   */
  static final int DIRTY_BATCH_SIZE = 256;

  private record DirtyEntry(String casKey, Set<String> hosts) {}

  @FunctionalInterface
  private interface NodeScanner {
    ScanResult<String> scan(String cursor, ScanParams params);
  }

  private static Set<String> flushDirtyBatch(
      UnifiedJedis cluster,
      String nodeName,
      CasIndexSettings settings,
      List<DirtyEntry> dirtyBatch,
      CasIndexResults nodeResults) {
    // Re-verify against the live storage workers hash after SMEMBERS for every key in the batch
    // (T2 > max(T1,i)) so a worker that registered after the initial snapshot is not pruned.
    Set<String> refreshedWorkers = cluster.hkeys(settings.storageWorkersHashName);
    if (refreshedWorkers == null || refreshedWorkers.isEmpty()) {
      log.warning(
          String.format(
              "Aborting CAS Indexer for Node %s: no workers in %s during re-verification.",
              nodeName, settings.storageWorkersHashName));
      return null;
    }
    for (DirtyEntry entry : dirtyBatch) {
      nodeResults.totalKeys++;
      Set<String> inactiveHosts = new HashSet<>();
      for (String host : entry.hosts()) {
        if (!refreshedWorkers.contains(host)) {
          inactiveHosts.add(host);
        }
      }
      if (inactiveHosts.isEmpty()) {
        continue;
      }
      nodeResults.removedHosts += inactiveHosts.size();
      if (inactiveHosts.size() == entry.hosts().size()) {
        nodeResults.removedKeys++;
      }
      cluster.srem(entry.casKey(), inactiveHosts.toArray(new String[0]));
    }
    dirtyBatch.clear();
    return refreshedWorkers;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static void reindexNode(
      UnifiedJedis cluster,
      String nodeName,
      NodeScanner scanner,
      CasIndexSettings settings,
      CasIndexResults results) {
    CasIndexResults nodeResults = new CasIndexResults();
    Set<String> activeWorkers = cluster.hkeys(settings.storageWorkersHashName);
    if (activeWorkers == null || activeWorkers.isEmpty()) {
      log.warning(
          String.format(
              "Skipping CAS Indexer for Node %s: no workers in %s.",
              nodeName, settings.storageWorkersHashName));
      return;
    }
    log.info(
        String.format(
            "Initializing CAS Indexer for Node %s with %d active workers.",
            nodeName, activeWorkers.size()));

    // iterate over all CAS entries via scanning
    // and remove worker from the CAS keys.
    // construct CAS query
    ScanParams params = new ScanParams();
    params.match(settings.casQuery);
    params.count(settings.scanAmount);

    List<DirtyEntry> dirtyBatch = new ArrayList<>();
    String cursor = "0";
    ScanResult scanResult;
    boolean aborted = false;
    do {
      scanResult = scanner.scan(cursor, params);
      if (scanResult != null) {
        List<String> casKeys = scanResult.getResult();
        for (String casKey : casKeys) {
          Set<String> hosts = cluster.smembers(casKey);
          if (hosts == null || hosts.isEmpty() || activeWorkers.containsAll(hosts)) {
            nodeResults.totalKeys++;
            continue;
          }
          dirtyBatch.add(new DirtyEntry(casKey, hosts));
          if (dirtyBatch.size() >= DIRTY_BATCH_SIZE) {
            Set<String> refreshedWorkers =
                flushDirtyBatch(cluster, nodeName, settings, dirtyBatch, nodeResults);
            if (refreshedWorkers == null) {
              aborted = true;
              break;
            }
            activeWorkers = refreshedWorkers;
          }
        }
        if (!aborted && !dirtyBatch.isEmpty()) {
          Set<String> refreshedWorkers =
              flushDirtyBatch(cluster, nodeName, settings, dirtyBatch, nodeResults);
          if (refreshedWorkers == null) {
            aborted = true;
          } else {
            activeWorkers = refreshedWorkers;
          }
        }
        cursor = scanResult.getCursor();
      }
    } while (!aborted && !cursor.equals("0"));
    results.totalKeys += nodeResults.totalKeys;
    results.removedKeys += nodeResults.removedKeys;
    results.removedHosts += nodeResults.removedHosts;
    indexerHostsRemovedGauge.labels(nodeName).set(nodeResults.removedHosts);
    indexerKeysRemovedGauge.labels(nodeName).set(nodeResults.removedKeys);
  }
}
