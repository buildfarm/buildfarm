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

package build.buildfarm.common.redis;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.SetParams;

@RunWith(JUnit4.class)
public class LeaderElectionMockTest {
  private static final String ELECTION_KEY = "dispatchedmonitor";

  @Test
  public void tryBecomeLeaderPropagatesJedisExceptionAndIsLeaderFailsOpenUntilRecovery() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.set(anyString(), anyString(), any(SetParams.class)))
        .thenThrow(new JedisDataException("NOPERM"))
        .thenReturn(null);

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      assertThrows(JedisDataException.class, () -> election.tryBecomeLeader(jedis, ELECTION_KEY));
      // Subsequent isLeader calls surface the last Redis error so callers can fail open.
      assertThrows(JedisDataException.class, () -> election.isLeader(jedis, ELECTION_KEY));

      // Once Redis responds cleanly (another node holds the lease), the error clears.
      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isFalse();
      assertThat(election.isLeader(jedis, ELECTION_KEY)).isFalse();
    }
  }

  @Test
  public void isLeaderPropagatesJedisExceptionWhileHoldingLease() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.set(anyString(), anyString(), any(SetParams.class))).thenReturn("OK");
    when(jedis.get(anyString())).thenThrow(new JedisConnectionException("timeout"));
    when(jedis.eval(anyString(), anyList(), anyList())).thenReturn(1L);

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isTrue();
      assertThrows(JedisConnectionException.class, () -> election.isLeader(jedis, ELECTION_KEY));
    }
  }

  @Test
  public void renewLeadershipPropagatesJedisExceptionAndIsLeaderFailsOpenUntilRecovery() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    AtomicReference<String> storedValue = new AtomicReference<>();
    when(jedis.set(anyString(), anyString(), any(SetParams.class)))
        .thenAnswer(
            invocation -> {
              storedValue.set(invocation.getArgument(1));
              return "OK";
            });
    when(jedis.get(anyString())).thenAnswer(invocation -> storedValue.get());
    when(jedis.eval(anyString(), anyList(), anyList()))
        .thenThrow(new JedisDataException("READONLY"))
        .thenReturn(1L);

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isTrue();
      assertThrows(JedisDataException.class, () -> election.renewLeadership(jedis, ELECTION_KEY));

      // After renewal failure, isLeader must still surface the Redis error for fail-open.
      assertThrows(JedisDataException.class, () -> election.isLeader(jedis, ELECTION_KEY));

      // Recovery via re-acquisition clears the error.
      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isTrue();
      assertThat(election.isLeader(jedis, ELECTION_KEY)).isTrue();
    }
  }

  @Test
  public void getCurrentLeaderAndResignLeadershipPropagateJedisException() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.set(anyString(), anyString(), any(SetParams.class))).thenReturn("OK");
    when(jedis.get(anyString())).thenThrow(new JedisDataException("NOPERM"));
    when(jedis.eval(anyString(), anyList(), anyList())).thenThrow(new JedisDataException("NOPERM"));

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      assertThrows(JedisDataException.class, () -> election.getCurrentLeader(jedis, ELECTION_KEY));

      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isTrue();
      assertThrows(JedisDataException.class, () -> election.resignLeadership(jedis, ELECTION_KEY));
    }
  }

  @Test
  public void stopParticipatingClearsLastError() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.set(anyString(), anyString(), any(SetParams.class)))
        .thenThrow(new JedisDataException("NOPERM"));

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      assertThrows(JedisDataException.class, () -> election.tryBecomeLeader(jedis, ELECTION_KEY));
      assertThrows(JedisDataException.class, () -> election.isLeader(jedis, ELECTION_KEY));

      election.stopParticipating(jedis, ELECTION_KEY);
      assertThat(election.isLeader(jedis, ELECTION_KEY)).isFalse();
    }
  }

  @Test
  public void concurrentCloseDuringTryBecomeLeaderReleasesAcquiredLease() {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.eval(anyString(), anyList(), anyList())).thenReturn(1L);

    LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20));
    AtomicReference<String> acquiredValue = new AtomicReference<>();
    when(jedis.set(anyString(), anyString(), any(SetParams.class)))
        .thenAnswer(
            invocation -> {
              acquiredValue.set(invocation.getArgument(1));
              // Simulate close() completing concurrently while SET NX PX is in flight.
              election.close();
              return "OK";
            });

    boolean becameLeader = election.tryBecomeLeader(jedis, ELECTION_KEY);
    assertThat(becameLeader).isFalse();
    assertThat(election.isClosed()).isTrue();
    verify(jedis)
        .eval(
            anyString(),
            org.mockito.ArgumentMatchers.eq(List.of("buildfarm:leader:" + ELECTION_KEY)),
            org.mockito.ArgumentMatchers.eq(List.of(acquiredValue.get())));
  }

  @Test
  public void callbackMutationDuringNotificationIsThreadSafe() throws InterruptedException {
    UnifiedJedis jedis = mock(UnifiedJedis.class);
    when(jedis.set(anyString(), anyString(), any(SetParams.class))).thenReturn("OK");
    when(jedis.eval(anyString(), anyList(), anyList())).thenReturn(1L);

    try (LeaderElection election =
        new LeaderElection("node-1", Duration.ofSeconds(60), Duration.ofSeconds(20))) {
      CountDownLatch latch = new CountDownLatch(1);
      AtomicReference<BiConsumer<String, Boolean>> selfRef = new AtomicReference<>();
      BiConsumer<String, Boolean> mutatingCallback =
          (key, isLeader) -> {
            election.removeLeadershipCallback(selfRef.get());
            election.addLeadershipCallback((k, l) -> {});
            latch.countDown();
          };
      selfRef.set(mutatingCallback);
      election.addLeadershipCallback(mutatingCallback);
      election.addLeadershipCallback((key, isLeader) -> {});
      assertThat(election.tryBecomeLeader(jedis, ELECTION_KEY)).isTrue();
      assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    }
  }
}
