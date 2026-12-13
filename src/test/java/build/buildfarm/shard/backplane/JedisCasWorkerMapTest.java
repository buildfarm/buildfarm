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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import build.buildfarm.common.DigestUtil;
import build.buildfarm.v1test.Digest;
import com.github.fppt.jedismock.RedisServer;
import com.github.fppt.jedismock.server.ServiceOptions;
import java.io.IOException;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.UnifiedJedis;

@RunWith(JUnit4.class)
public class JedisCasWorkerMapTest {
  private static final String CAS_PREFIX = "ContentAddressableStorage";

  private RedisServer redisServer;
  private JedisCluster jedis;
  private JedisCasWorkerMap jedisCasWorkerMap;

  @Before
  public void setup() throws IOException {
    redisServer =
        RedisServer.newRedisServer(0, InetAddress.getByName("localhost"))
            .setOptions(ServiceOptions.defaultOptions().withClusterModeEnabled())
            .start();
    jedis =
        new JedisCluster(
            Collections.singleton(
                new HostAndPort(redisServer.getHost(), redisServer.getBindPort())),
            DefaultJedisClientConfig.builder().serverDefaultProtocol().build());
    jedisCasWorkerMap = new JedisCasWorkerMap(jedis, CAS_PREFIX, 60);
  }

  @Test
  public void testSetExpire() throws IOException {
    Digest testDigest1 = Digest.newBuilder().setHash("abc").build();
    Digest testDigest2 = Digest.newBuilder().setHash("xyz").build();

    String casKey1 = CAS_PREFIX + ":" + DigestUtil.toString(testDigest1);
    String casKey2 = CAS_PREFIX + ":" + DigestUtil.toString(testDigest2);

    jedis.sadd(casKey1, "worker1");
    jedisCasWorkerMap.setExpire(Arrays.asList(testDigest1, testDigest2));

    assertThat(jedis.ttl(casKey1)).isGreaterThan(0);
    assertThat(jedis.ttl(casKey2)).isEqualTo(-2);
  }

  @Test
  public void adjustBatchesAddAndRemoveWorkersInVariadicCommands() {
    UnifiedJedis mockJedis = mock(UnifiedJedis.class);
    JedisCasWorkerMap map = new JedisCasWorkerMap(mockJedis, CAS_PREFIX, 60);
    Digest digest = Digest.newBuilder().setHash("batchhash").setSize(42).build();
    String key = CAS_PREFIX + ":" + DigestUtil.toString(digest);

    Set<String> addWorkers = new LinkedHashSet<>();
    for (int i = 0; i < 1200; i++) {
      addWorkers.add("add-worker-" + i);
    }
    Set<String> removeWorkers = new LinkedHashSet<>();
    for (int i = 0; i < 2500; i++) {
      removeWorkers.add("dead-worker-" + i);
    }

    map.adjust(digest, addWorkers, removeWorkers);

    ArgumentCaptor<String[]> addCaptor = ArgumentCaptor.forClass(String[].class);
    verify(mockJedis, times(2)).sadd(eq(key), addCaptor.capture());
    Set<String> added = new LinkedHashSet<>();
    for (String[] batch : addCaptor.getAllValues()) {
      assertThat(batch.length).isAtMost(1000);
      added.addAll(Arrays.asList(batch));
    }
    assertThat(added).containsExactlyElementsIn(addWorkers);

    ArgumentCaptor<String[]> removeCaptor = ArgumentCaptor.forClass(String[].class);
    verify(mockJedis, times(3)).srem(eq(key), removeCaptor.capture());
    Set<String> removed = new LinkedHashSet<>();
    for (String[] batch : removeCaptor.getAllValues()) {
      assertThat(batch.length).isAtMost(1000);
      removed.addAll(Arrays.asList(batch));
    }
    assertThat(removed).containsExactlyElementsIn(removeWorkers);

    verify(mockJedis, times(1)).expire(key, 60);
  }

  @Test
  public void adjustRemovesLargeBatchAgainstCluster() {
    Digest digest = Digest.newBuilder().setHash("clusterbatch").setSize(16).build();
    String casKey = CAS_PREFIX + ":" + DigestUtil.toString(digest);
    jedis.sadd(casKey, "active-worker");
    Set<String> deadWorkers = new LinkedHashSet<>();
    for (int i = 0; i < 1500; i++) {
      deadWorkers.add("dead-worker-" + i);
    }
    jedis.sadd(casKey, deadWorkers.toArray(new String[0]));

    jedisCasWorkerMap.adjust(digest, Collections.emptySet(), deadWorkers);

    assertThat(jedis.smembers(casKey)).containsExactly("active-worker");
    assertThat(jedis.ttl(casKey)).isGreaterThan(0);
  }

  @After
  public void tearDown() throws IOException {
    redisServer.stop();
  }
}
