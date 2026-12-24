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

package build.buildfarm.common.redis;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import io.grpc.Status;
import io.grpc.Status.Code;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.exceptions.JedisClusterException;
import redis.clients.jedis.exceptions.JedisClusterOperationException;
import redis.clients.jedis.exceptions.JedisConnectionException;

@RunWith(JUnit4.class)
public class RedisClientTest {
  @Test
  public void runExceptionEndOfStreamIsUnavailable() throws IOException, InterruptedException {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    Status status = Status.UNKNOWN;
    try {
      client.run(
          jedis -> {
            throw new JedisConnectionException("Unexpected end of stream.");
          });
    } catch (IOException e) {
      status = Status.fromThrowable(e);
    }
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
  }

  @Test
  public void runExceptionConnectionResetIsUnavailable() throws IOException, InterruptedException {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    Status status = Status.UNKNOWN;
    try {
      client.run(
          jedis -> {
            throw new JedisConnectionException(new SocketException("Connection reset"));
          });
    } catch (IOException e) {
      status = Status.fromThrowable(e);
    }
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
  }

  @Test
  public void runExceptionSocketTimeoutExceptionIsDeadlineExceeded()
      throws IOException, InterruptedException {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    Status status = Status.UNKNOWN;
    try {
      client.run(
          jedis -> {
            throw new JedisConnectionException(new SocketTimeoutException());
          });
    } catch (IOException e) {
      status = Status.fromThrowable(e);
    }
    assertThat(status.getCode()).isEqualTo(Code.DEADLINE_EXCEEDED);
  }

  @Test
  public void runJedisClusterMaxAttemptsExceptionIsUnavailable() {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    Status status = Status.UNKNOWN;
    try {
      JedisClusterOperationException jcoe =
          new JedisClusterOperationException("No more cluster attempts left.");
      jcoe.addSuppressed(new JedisConnectionException(new SocketException("Connection reset")));
      client.run(
          jedis -> {
            throw jcoe;
          });
    } catch (IOException e) {
      status = Status.fromThrowable(e);
    }
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
  }

  @Test
  public void callJedisClusterDownExceptionIsUnavailable() {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    JedisClusterException clusterDown =
        new JedisClusterException("CLUSTERDOWN The cluster is down");
    Status status = Status.UNKNOWN;
    Throwable cause = null;
    try {
      client.call(
          jedis -> {
            throw clusterDown;
          });
    } catch (IOException e) {
      status = Status.fromThrowable(e);
      cause = status.getCause();
    }
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(cause).isSameInstanceAs(clusterDown);
  }

  @Test
  public void callNonClusterDownJedisClusterExceptionIsRethrown() {
    RedisClient client = new RedisClient(mock(JedisCluster.class));
    JedisClusterException crossSlot =
        new JedisClusterException("CROSSSLOT Keys in request don't hash to the same slot");
    JedisClusterException thrown =
        assertThrows(
            JedisClusterException.class,
            () ->
                client.call(
                    jedis -> {
                      throw crossSlot;
                    }));
    assertThat(thrown).isSameInstanceAs(crossSlot);
  }
}
