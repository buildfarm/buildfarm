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

import io.opentelemetry.instrumentation.annotations.SpanAttribute;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import java.io.Closeable;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.logging.Level;
import lombok.extern.java.Log;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;

/**
 * @class LeaderElection
 * @brief Redis-based distributed leader election implementation.
 * @details Implements a leader election algorithm using Redis atomic operations. Multiple identical
 *     replicas can compete for leadership of various resources, each identified by a unique String
 *     (election key). The class uses Redis SET with NX (Not eXists) and PX (exPire) options to
 *     implement distributed locking with automatic expiration. Features include: - Automatic lease
 *     renewal for active leaders - Configurable lease duration and renewal intervals - Asynchronous
 *     callbacks for leadership changes - Thread-safe operations - OpenTelemetry instrumentation
 *     <p>Usage Example:
 *     <pre>{@code
 * LeaderElection election = new LeaderElection(
 *     "worker-node-1",
 *     Duration.ofSeconds(60),
 *     Duration.ofSeconds(20)
 * );
 *
 * election.addLeadershipCallback((electionKey, isLeader) -> {
 *     if (isLeader) {
 *         System.out.println("Became leader for: " + electionKey);
 *     } else {
 *         System.out.println("Lost leadership for: " + electionKey);
 *     }
 * });
 *
 * if (election.tryBecomeLeader(jedis, "build-scheduler")) {
 *     // This node is now the leader for "build-scheduler"
 *     // Lease will be automatically renewed
 * }
 *
 * // Later, when shutting down
 * election.resignLeadership(jedis, "build-scheduler");
 * election.close();
 *
 * }</pre>
 */
@Log
public class LeaderElection implements Closeable {
  private static final String REDIS_KEY_PREFIX = "buildfarm:leader:";

  private static String ifLeaderScript(String command) {
    return "if redis.call('get', KEYS[1]) == ARGV[1] then return " + command + " else return 0 end";
  }

  // Lua script for atomic renewal - checks ownership before extending TTL
  private static final String RENEWAL_SCRIPT =
      ifLeaderScript("redis.call('pexpire', KEYS[1], ARGV[2])");

  // Lua script for atomic resignation - checks ownership before deleting
  private static final String RESIGN_SCRIPT = ifLeaderScript("redis.call('del', KEYS[1])");

  private static final Gauge isLeaderGauge =
      Gauge.build()
          .name("leader_election_is_leader")
          .labelNames("election_key")
          .help(
              "Whether this node currently holds leadership for an election key (1 = leader, 0 ="
                  + " follower).")
          .register();

  private static final Counter electionAttempts =
      Counter.build()
          .name("leader_election_attempts_total")
          .labelNames("election_key", "result")
          .help("Total number of leader election acquisition attempts by outcome.")
          .register();

  private static final Counter electionRenewals =
      Counter.build()
          .name("leader_election_renewals_total")
          .labelNames("election_key", "result")
          .help("Total number of leader election lease renewal attempts by outcome.")
          .register();

  private static final Counter electionResignations =
      Counter.build()
          .name("leader_election_resignations_total")
          .labelNames("election_key", "result")
          .help("Total number of leader election resignations by outcome.")
          .register();

  private static final Counter leadershipChanges =
      Counter.build()
          .name("leader_election_leadership_changes_total")
          .labelNames("election_key", "state")
          .help("Total number of leadership state transitions.")
          .register();

  /**
   * @field nodeId The unique identifier for this node (e.g., hostname, UUID)
   */
  private final String nodeId;

  /**
   * @field leaseDuration How long the leadership lease lasts before expiring
   */
  private final Duration leaseDuration;

  /**
   * @field renewalInterval How often the leader should renew the lease
   */
  private final Duration renewalInterval;

  /**
   * @field renewalExecutor Scheduled executor for automatic lease renewal
   */
  private final ScheduledExecutorService renewalExecutor;

  /**
   * @field closed Flag indicating if this election instance has been closed
   */
  private final AtomicBoolean closed = new AtomicBoolean(false);

  /**
   * @field activeElections Map of election keys this node is currently leading
   */
  private final Map<String, ElectionState> activeElections = new ConcurrentHashMap<>();

  /**
   * @field candidateElections Election keys this node wants to lead. Persistent across acquisition
   *     failures and leadership losses so the renewal task can re-attempt acquisition until {@link
   *     #stopParticipating} or {@link #close} is called.
   */
  private final Map<String, UnifiedJedis> candidateElections = new ConcurrentHashMap<>();

  /**
   * @field lastErrors Most recent {@link JedisException} per election key encountered during
   *     acquisition or renewal. Cleared once Redis responds normally, and rethrown by {@link
   *     #isLeader} while set so callers can fail open when Redis is unavailable or rejects lease
   *     commands.
   */
  private final Map<String, JedisException> lastErrors = new ConcurrentHashMap<>();

  /**
   * @field leadershipCallbacks Thread-safe list of callbacks to invoke on leadership changes
   */
  private final List<BiConsumer<String, Boolean>> leadershipCallbacks =
      new CopyOnWriteArrayList<>();

  /**
   * @class ElectionState
   * @brief Tracks the state of a specific election this node is participating in.
   */
  private static class ElectionState {
    final UnifiedJedis jedis;
    final String leaderValue;
    final long acquisitionTimestamp;

    ElectionState(UnifiedJedis jedis, String leaderValue) {
      this.jedis = jedis;
      this.leaderValue = leaderValue;
      this.acquisitionTimestamp = System.currentTimeMillis();
    }
  }

  /**
   * @brief Constructor with configurable lease duration and renewal interval.
   * @details Creates a new LeaderElection instance with automatic lease renewal. The renewal
   *     interval should be significantly less than the lease duration (recommended: renewal <
   *     leaseDuration / 2) to avoid race conditions during renewal.
   * @param nodeId Unique identifier for this node (must be stable across restarts if persistence is
   *     desired)
   * @param leaseDuration How long the leadership lease lasts before automatic expiration
   * @param renewalInterval How often the leader should attempt to renew the lease
   * @throws IllegalArgumentException if renewalInterval >= leaseDuration
   */
  public LeaderElection(String nodeId, Duration leaseDuration, Duration renewalInterval) {
    if (nodeId == null || nodeId.isEmpty()) {
      throw new IllegalArgumentException("nodeId cannot be null or empty");
    }
    if (leaseDuration == null || leaseDuration.isNegative() || leaseDuration.isZero()) {
      throw new IllegalArgumentException("leaseDuration must be positive");
    }
    if (renewalInterval == null || renewalInterval.isNegative() || renewalInterval.isZero()) {
      throw new IllegalArgumentException("renewalInterval must be positive");
    }
    if (renewalInterval.compareTo(leaseDuration) >= 0) {
      throw new IllegalArgumentException("renewalInterval must be less than leaseDuration");
    }

    this.nodeId = nodeId;
    this.leaseDuration = leaseDuration;
    this.renewalInterval = renewalInterval;
    this.renewalExecutor =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread thread = new Thread(r, "leader-election-renewal");
              thread.setDaemon(true);
              return thread;
            });

    startRenewalTask();
    log.info(
        String.format(
            "LeaderElection initialized for node '%s' (lease: %ds, renewal: %ds)",
            nodeId, leaseDuration.getSeconds(), renewalInterval.getSeconds()));
  }

  /**
   * @brief Constructor with default renewal interval (leaseDuration / 3).
   * @param nodeId Unique identifier for this node
   * @param leaseDuration How long the leadership lease lasts before automatic expiration
   */
  public LeaderElection(String nodeId, Duration leaseDuration) {
    this(nodeId, leaseDuration, leaseDuration.dividedBy(3));
  }

  /**
   * @brief Constructor with default lease duration (60 seconds) and renewal interval (20 seconds).
   * @param nodeId Unique identifier for this node
   */
  public LeaderElection(String nodeId) {
    this(nodeId, Duration.ofSeconds(60), Duration.ofSeconds(20));
  }

  /**
   * @brief Attempt to become the leader for a specific election.
   * @details Uses Redis SET with NX (not exists) and PX (expire milliseconds) to atomically acquire
   *     leadership. If successful, automatic renewal begins. This method is idempotent - calling it
   *     multiple times while already leader has no effect.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for what needs a leader (e.g., "build-scheduler")
   * @return true if this node became (or already was) the leader, false otherwise
   */
  @WithSpan
  public boolean tryBecomeLeader(
      UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    if (closed.get()) {
      log.warning(
          String.format(
              "Attempted to become leader for '%s' but LeaderElection is closed", electionKey));
      return false;
    }

    String redisKey = getRedisKey(electionKey);

    try {
      // Register as a candidate so the renewal task keeps re-attempting after losses
      // or initial failures (e.g., stale lease from a prior leader).
      candidateElections.put(electionKey, jedis);

      // If we already hold this election in-process, nothing to do.
      ElectionState existing = activeElections.get(electionKey);
      if (existing != null) {
        log.fine(String.format("Node '%s' already leader for '%s'", nodeId, electionKey));
        return true;
      }

      // Attempt to acquire leadership with SET NX PX (atomic operation)
      String value = newLeaderValue();
      SetParams params = new SetParams().nx().px(leaseDuration.toMillis());
      String result = jedis.set(redisKey, value, params);
      lastErrors.remove(electionKey);

      boolean acquired = "OK".equals(result);
      if (acquired) {
        if (closed.get()) {
          releaseIfOwned(jedis, redisKey, value, electionKey);
          candidateElections.remove(electionKey);
          return false;
        }
        ElectionState state = new ElectionState(jedis, value);
        activeElections.put(electionKey, state);
        if (closed.get()) {
          if (activeElections.remove(electionKey, state)) {
            releaseIfOwned(jedis, redisKey, value, electionKey);
          }
          candidateElections.remove(electionKey);
          return false;
        }
        electionAttempts.labels(electionKey, "acquired").inc();
        isLeaderGauge.labels(electionKey).set(1);
        log.info(String.format("Node '%s' became leader for '%s'", nodeId, electionKey));
        notifyLeadershipChange(electionKey, true);
      } else {
        if (closed.get()) {
          candidateElections.remove(electionKey);
        }
        electionAttempts.labels(electionKey, "contended").inc();
        isLeaderGauge.labels(electionKey).set(0);
        log.fine(
            String.format(
                "Node '%s' failed to become leader for '%s' (already held by another node)",
                nodeId, electionKey));
      }

      return acquired;
    } catch (JedisException e) {
      if (!closed.get()) {
        lastErrors.put(electionKey, e);
      }
      electionAttempts.labels(electionKey, "error").inc();
      log.log(
          Level.SEVERE,
          String.format("Error attempting to become leader for '%s'", electionKey),
          e);
      throw e;
    }
  }

  /**
   * @brief Renew leadership for a specific election.
   * @details Uses a Lua script to atomically verify ownership and extend the TTL. This method is
   *     called automatically by the renewal task, but can also be called manually.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for the election
   * @return true if renewal was successful (this node is still leader), false otherwise
   */
  @WithSpan
  public boolean renewLeadership(
      UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    if (closed.get()) {
      return false;
    }

    ElectionState state = activeElections.get(electionKey);
    if (state == null) {
      return false;
    }

    String redisKey = getRedisKey(electionKey);
    String value = state.leaderValue;

    try {
      // Use Lua script for atomic check-and-renew
      Object result =
          jedis.eval(
              RENEWAL_SCRIPT,
              Collections.singletonList(redisKey),
              List.of(value, String.valueOf(leaseDuration.toMillis())));
      lastErrors.remove(electionKey);

      boolean renewed = Long.valueOf(1).equals(result);
      if (renewed) {
        electionRenewals.labels(electionKey, "renewed").inc();
        isLeaderGauge.labels(electionKey).set(1);
        log.fine(String.format("Node '%s' renewed leadership for '%s'", nodeId, electionKey));
      } else {
        electionRenewals.labels(electionKey, "lost").inc();
        log.warning(
            String.format(
                "Node '%s' failed to renew leadership for '%s' (lost)", nodeId, electionKey));
        handleLeadershipLoss(electionKey, state);
      }

      return renewed;
    } catch (JedisException e) {
      if (!closed.get()) {
        lastErrors.put(electionKey, e);
      }
      electionRenewals.labels(electionKey, "error").inc();
      log.log(Level.SEVERE, String.format("Error renewing leadership for '%s'", electionKey), e);
      handleLeadershipLoss(electionKey, state);
      throw e;
    }
  }

  /**
   * @brief Check if this node is currently the leader for a specific election.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for the election
   * @return true if this node is the current leader, false otherwise
   */
  @WithSpan
  public boolean isLeader(UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    if (closed.get()) {
      return false;
    }

    ElectionState state = activeElections.get(electionKey);
    if (state == null) {
      JedisException lastError = lastErrors.get(electionKey);
      if (lastError != null) {
        throw lastError;
      }
      return false;
    }

    String redisKey = getRedisKey(electionKey);

    try {
      String currentLeader = jedis.get(redisKey);
      lastErrors.remove(electionKey);
      return state.leaderValue.equals(currentLeader);
    } catch (JedisException e) {
      log.log(Level.SEVERE, String.format("Error checking leadership for '%s'", electionKey), e);
      throw e;
    }
  }

  /**
   * @brief Get the current leader's node ID for a specific election.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for the election
   * @return The node ID of the current leader, or null if there is no leader
   */
  @WithSpan
  public String getCurrentLeader(
      UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    if (closed.get()) {
      return null;
    }

    String redisKey = getRedisKey(electionKey);

    try {
      String value = jedis.get(redisKey);
      if (value == null) {
        return null;
      }

      // Parse nodeId from value (format: nodeId:timestamp:uuid)
      int firstSeparator = value.indexOf(':');
      // nodeId itself is "host:port", so the nodeId/timestamp boundary is the second-to-last ':'.
      int lastSeparator = value.lastIndexOf(':');
      int penultimate = lastSeparator > 0 ? value.lastIndexOf(':', lastSeparator - 1) : -1;
      if (penultimate > 0) {
        return value.substring(0, penultimate);
      }
      if (firstSeparator > 0) {
        return value.substring(0, firstSeparator);
      }
      return value;
    } catch (JedisException e) {
      log.log(Level.SEVERE, String.format("Error getting current leader for '%s'", electionKey), e);
      throw e;
    }
  }

  /**
   * @brief Resign leadership for a specific election.
   * @details Uses a Lua script to atomically verify ownership before deleting the key. This ensures
   *     that only the current leader can resign. After resigning, automatic renewal stops for this
   *     election.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for the election
   * @return true if resignation was successful, false if not currently leader
   */
  @WithSpan
  public boolean resignLeadership(
      UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    return resignLeadership(jedis, electionKey, false);
  }

  private boolean resignLeadership(
      UnifiedJedis jedis, String electionKey, boolean allowWhenClosed) {
    if (closed.get() && !allowWhenClosed) {
      return false;
    }

    ElectionState state = activeElections.get(electionKey);
    if (state == null) {
      log.warning(
          String.format(
              "Node '%s' failed to resign leadership for '%s' (not current leader)",
              nodeId, electionKey));
      return false;
    }

    String redisKey = getRedisKey(electionKey);
    String value = state.leaderValue;

    try {
      // Use Lua script for atomic check-and-delete
      Object result =
          jedis.eval(RESIGN_SCRIPT, Collections.singletonList(redisKey), List.of(value));

      boolean resigned = Long.valueOf(1).equals(result);
      if (resigned) {
        electionResignations.labels(electionKey, "resigned").inc();
        if (activeElections.remove(electionKey, state)) {
          isLeaderGauge.labels(electionKey).set(0);
          log.info(String.format("Node '%s' resigned leadership for '%s'", nodeId, electionKey));
          notifyLeadershipChange(electionKey, false);
        }
      } else {
        electionResignations.labels(electionKey, "not_leader").inc();
        log.warning(
            String.format(
                "Node '%s' failed to resign leadership for '%s' (not current leader)",
                nodeId, electionKey));
        handleLeadershipLoss(electionKey, state);
      }

      return resigned;
    } catch (JedisException e) {
      electionResignations.labels(electionKey, "error").inc();
      log.log(Level.SEVERE, String.format("Error resigning leadership for '%s'", electionKey), e);
      throw e;
    }
  }

  /**
   * @brief Add a callback to be invoked when leadership changes.
   * @details Callbacks are invoked asynchronously on the renewal thread. The callback receives the
   *     election key and a boolean indicating whether this node gained (true) or lost (false)
   *     leadership.
   * @param callback BiConsumer that accepts (electionKey, isLeader)
   */
  public void addLeadershipCallback(BiConsumer<String, Boolean> callback) {
    if (callback != null) {
      leadershipCallbacks.add(callback);
      log.fine("Leadership callback added");
    }
  }

  /**
   * @brief Remove a previously registered callback.
   * @param callback The callback to remove
   * @return true if the callback was found and removed, false otherwise
   */
  public boolean removeLeadershipCallback(BiConsumer<String, Boolean> callback) {
    return leadershipCallbacks.remove(callback);
  }

  /**
   * @brief Get the node ID for this election instance.
   * @return The unique node identifier
   */
  public String getNodeId() {
    return nodeId;
  }

  /**
   * @brief Get the configured lease duration.
   * @return The lease duration
   */
  public Duration getLeaseDuration() {
    return leaseDuration;
  }

  /**
   * @brief Get the configured renewal interval.
   * @return The renewal interval
   */
  public Duration getRenewalInterval() {
    return renewalInterval;
  }

  /**
   * @brief Check if this LeaderElection instance has been closed.
   * @return true if closed, false otherwise
   */
  public boolean isClosed() {
    return closed.get();
  }

  /**
   * @brief Close this LeaderElection instance and release all resources.
   * @details Stops the renewal task, resigns all active leaderships, and shuts down the executor.
   *     After closing, no further operations can be performed.
   */
  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      log.info(String.format("Closing LeaderElection for node '%s'", nodeId));

      // Resign all active leaderships
      activeElections.forEach(
          (electionKey, state) -> {
            try {
              resignLeadership(state.jedis, electionKey, true);
            } catch (Exception e) {
              log.warning(
                  String.format(
                      "Error resigning leadership for '%s' during close: %s",
                      electionKey, e.getMessage()));
            }
          });

      // Stop renewal after all leadership-loss callbacks have been submitted. shutdown() allows
      // those already-submitted callbacks to complete before awaitTermination returns.
      renewalExecutor.shutdown();

      // Wait for executor shutdown
      try {
        if (!renewalExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
          renewalExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        renewalExecutor.shutdownNow();
        Thread.currentThread().interrupt();
      }

      activeElections.keySet().forEach(electionKey -> isLeaderGauge.labels(electionKey).set(0));
      activeElections.clear();
      candidateElections.clear();
      lastErrors.clear();
      leadershipCallbacks.clear();
      log.info(String.format("LeaderElection closed for node '%s'", nodeId));
    }
  }

  /**
   * @brief Start the automatic renewal task.
   * @details Runs periodically at the configured renewal interval to renew all active leaderships.
   */
  private void startRenewalTask() {
    renewalExecutor.scheduleAtFixedRate(
        () -> {
          if (closed.get()) {
            return;
          }

          // Renew leases we currently hold.
          activeElections.forEach(
              (electionKey, state) -> {
                try {
                  // Renewal failures are handled inside renewLeadership via
                  // handleLeadershipLoss; the boolean result is intentionally ignored.
                  renewLeadership(state.jedis, electionKey);
                } catch (JedisException e) {
                  // Already logged, recorded in lastErrors, and leadership loss handled by
                  // renewLeadership.
                } catch (Exception e) {
                  log.log(
                      Level.SEVERE,
                      String.format("Error in renewal task for '%s'", electionKey),
                      e);
                  handleLeadershipLoss(electionKey, state);
                }
              });

          // Re-attempt acquisition for any election we want but don't hold. This covers
          // initial start-up against a stale lease, and recovery after losing leadership.
          candidateElections.forEach(
              (electionKey, jedis) -> {
                if (activeElections.containsKey(electionKey)) {
                  return;
                }
                try {
                  tryBecomeLeader(jedis, electionKey);
                } catch (Exception e) {
                  log.log(
                      Level.FINE,
                      String.format("Candidate acquisition attempt failed for '%s'", electionKey),
                      e);
                }
              });
        },
        renewalInterval.toMillis(),
        renewalInterval.toMillis(),
        TimeUnit.MILLISECONDS);

    log.fine(String.format("Renewal task started (interval: %dms)", renewalInterval.toMillis()));
  }

  /**
   * @brief Stop participating in an election. Cancels candidacy and resigns if currently leader.
   * @param jedis UnifiedJedis client for Redis operations
   * @param electionKey Unique identifier for the election
   */
  @WithSpan
  public void stopParticipating(
      UnifiedJedis jedis, @SpanAttribute("electionKey") String electionKey) {
    candidateElections.remove(electionKey);
    lastErrors.remove(electionKey);
    if (activeElections.containsKey(electionKey)) {
      resignLeadership(jedis, electionKey);
    } else {
      isLeaderGauge.labels(electionKey).set(0);
    }
  }

  /**
   * @brief Handle loss of leadership for an election.
   * @param electionKey The election key for which leadership was lost
   * @param expectedState The ElectionState instance that lost leadership
   */
  private void handleLeadershipLoss(String electionKey, ElectionState expectedState) {
    if (activeElections.remove(electionKey, expectedState)) {
      isLeaderGauge.labels(electionKey).set(0);
      log.warning(String.format("Node '%s' lost leadership for '%s'", nodeId, electionKey));
      notifyLeadershipChange(electionKey, false);
    }
  }

  private void releaseIfOwned(
      UnifiedJedis jedis, String redisKey, String value, String electionKey) {
    try {
      jedis.eval(RESIGN_SCRIPT, Collections.singletonList(redisKey), List.of(value));
    } catch (JedisException e) {
      log.log(
          Level.WARNING,
          String.format("Error releasing lease for '%s' after concurrent close", electionKey),
          e);
    }
  }

  /**
   * @brief Notify all registered callbacks of a leadership change.
   * @param electionKey The election key
   * @param isLeader true if leadership was gained, false if lost
   */
  private void notifyLeadershipChange(String electionKey, boolean isLeader) {
    leadershipChanges.labels(electionKey, isLeader ? "gained" : "lost").inc();
    if (leadershipCallbacks.isEmpty()) {
      return;
    }

    // Invoke callbacks asynchronously to avoid blocking
    try {
      renewalExecutor.execute(
          () -> {
            for (BiConsumer<String, Boolean> callback : leadershipCallbacks) {
              try {
                callback.accept(electionKey, isLeader);
              } catch (Exception e) {
                log.log(
                    Level.SEVERE,
                    String.format("Error in leadership callback for '%s'", electionKey),
                    e);
              }
            }
          });
    } catch (RejectedExecutionException e) {
      log.log(
          Level.FINE,
          String.format(
              "Skipping leadership callback for '%s' (isLeader=%s) because executor is shut down",
              electionKey, isLeader),
          e);
    }
  }

  /**
   * @brief Get the Redis key for an election.
   * @param electionKey The election key
   * @return The full Redis key
   */
  private String getRedisKey(String electionKey) {
    return REDIS_KEY_PREFIX + electionKey;
  }

  /**
   * @brief Mint a new unique value to store in Redis for a fresh acquisition.
   * @details Format: nodeId:timestamp:uuid. The value must remain stable for the lifetime of an
   *     acquisition so renewal/resign Lua scripts can verify ownership.
   * @return A freshly minted leader value string
   */
  private String newLeaderValue() {
    return nodeId + ":" + Instant.now().toEpochMilli() + ":" + UUID.randomUUID();
  }
}
