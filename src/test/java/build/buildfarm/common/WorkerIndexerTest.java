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

package build.buildfarm.common;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

@RunWith(JUnit4.class)
public class WorkerIndexerTest {
  @Test
  public void removeWorkerIndexesFromClusterSkipsReplicaNodes() {
    JedisCluster cluster = mock(JedisCluster.class);
    Connection master1Conn = mock(Connection.class);
    Connection master2Conn = mock(Connection.class);
    Connection replica1Conn = mock(Connection.class);
    Connection replica2Conn = mock(Connection.class);
    ConnectionPool master1Pool = mock(ConnectionPool.class);
    ConnectionPool master2Pool = mock(ConnectionPool.class);
    ConnectionPool replica1Pool = mock(ConnectionPool.class);
    ConnectionPool replica2Pool = mock(ConnectionPool.class);
    when(master1Pool.getResource()).thenReturn(master1Conn);
    when(master2Pool.getResource()).thenReturn(master2Conn);
    when(replica1Pool.getResource()).thenReturn(replica1Conn);
    when(replica2Pool.getResource()).thenReturn(replica2Conn);

    Map<String, ConnectionPool> pools = new LinkedHashMap<>();
    pools.put("127.0.0.1:7000", master1Pool);
    pools.put("127.0.0.1:7003", replica1Pool);
    pools.put("127.0.0.1:7001", master2Pool);
    pools.put("127.0.0.1:7004", replica2Pool);
    when(cluster.getClusterNodes()).thenReturn(pools);

    Jedis master1 = mock(Jedis.class);
    Jedis master2 = mock(Jedis.class);
    Jedis replica1 = mock(Jedis.class);
    Jedis replica2 = mock(Jedis.class);
    when(master1.role()).thenReturn(List.of("master", 0L, List.of()));
    when(master2.role())
        .thenReturn(List.of("master".getBytes(StandardCharsets.UTF_8), 0L, List.of()));
    when(replica1.role()).thenReturn(List.of("slave", "127.0.0.1", 7000L, "connected", 0L));
    when(replica2.role())
        .thenReturn(
            List.of("slave".getBytes(StandardCharsets.UTF_8), "127.0.0.1", 7001L, "connected", 0L));

    String dirtyKey = "ContentAddressableStorage:dirty/1";
    String cleanKey = "ContentAddressableStorage:clean/1";
    when(master1.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(dirtyKey)));
    when(replica1.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(dirtyKey)));
    when(master2.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(cleanKey)));
    when(replica2.scan(eq("0"), any(ScanParams.class)))
        .thenReturn(new ScanResult<>("0", ImmutableList.of(cleanKey)));

    when(cluster.hkeys("Workers_storage")).thenReturn(ImmutableSet.of("active"));
    when(cluster.smembers(dirtyKey)).thenReturn(ImmutableSet.of("active", "departed"));
    when(cluster.smembers(cleanKey)).thenReturn(ImmutableSet.of("active"));

    Map<Connection, Jedis> nodesByConn =
        Map.of(
            master1Conn, master1,
            master2Conn, master2,
            replica1Conn, replica1,
            replica2Conn, replica2);

    CasIndexSettings settings = new CasIndexSettings();
    settings.casQuery = "ContentAddressableStorage:*";
    settings.scanAmount = 1000;
    settings.storageWorkersHashName = "Workers_storage";

    CasIndexResults results = new CasIndexResults();
    WorkerIndexer.removeWorkerIndexesFromCluster(cluster, nodesByConn::get, settings, results);

    verify(master1, times(1)).scan(eq("0"), any(ScanParams.class));
    verify(master2, times(1)).scan(eq("0"), any(ScanParams.class));
    verify(replica1, never()).scan(anyString(), any(ScanParams.class));
    verify(replica2, never()).scan(anyString(), any(ScanParams.class));
    verify(cluster, times(3)).hkeys("Workers_storage");
    verify(cluster, times(1)).srem(dirtyKey, "departed");
    assertThat(results.totalKeys).isEqualTo(2);
    assertThat(results.removedKeys).isEqualTo(0);
    assertThat(results.removedHosts).isEqualTo(1);
  }
}
