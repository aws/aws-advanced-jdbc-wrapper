/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package software.amazon.jdbc.plugin;

import java.lang.ref.WeakReference;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.C3P0PooledConnectionProvider;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPools;
import software.amazon.jdbc.util.ExecutorFactory;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.ResourceLock;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.SynchronousExecutor;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

public class OpenedConnectionTracker {

  static final Map<String, TrackedConnectionList> openedConnections = new ConcurrentHashMap<>();
  private static final Map<String, TrackedConnectionList> blueGreenConnections = new ConcurrentHashMap<>();
  // Internal closes also use this index when BG is disabled. Lookups and iteration need no global lock.
  private static final Map<Integer, List<TrackedConnectionList.Node>> blueGreenConnectionsByIdentity =
      new ConcurrentHashMap<>();
  private static long blueGreenRegistrationSequence;
  private static final Map<WeakReference<Connection>, Map<String, GracePeriod>> gracePeriods =
      new ConcurrentHashMap<>();
  private static final Map<WeakReference<Connection>, Integer> graceHashes = new HashMap<>();
  private static final Map<Integer, Set<WeakReference<Connection>>> graceConnections = new HashMap<>();
  private static final Map<Integer, List<WeakReference<Connection>>> blueGreenAbortedConnections =
      new ConcurrentHashMap<>();
  // Keep the same private lock across cache clears while a close or abort may still be running.
  private static final Map<Integer, List<ConnectionLock>> connectionLocks = new HashMap<>();
  // A pool return claimed before a switchover belongs to the old pool, which drains on rotation.
  private static final Map<WeakReference<Connection>, Thread> returningPoolLeases = new HashMap<>();
  private static final Map<String, BlueGreenGrace> blueGreenGrace = new ConcurrentHashMap<>();
  private static final Map<String, BlueGreenConnectionPools> poolGenerations = new HashMap<>();
  private static final String TELEMETRY_INVALIDATE_CONNECTIONS = "invalidate connections";
  private static final int PRUNE_INTERVAL_SEC = 30;
  static final int MAX_BLUE_GREEN_WORKERS = 8;
  private static final ResourceLock lock = new ResourceLock();
  private static volatile ScheduledExecutorService pruneConnectionsExecutorService;
  private static volatile ExecutorService invalidateConnectionsExecutorService;
  private static ExecutorService blueGreenExecutor;
  private static final Executor abortConnectionExecutor = new SynchronousExecutor();

  private static final Logger LOGGER = Logger.getLogger(OpenedConnectionTracker.class.getName());
  private static final RdsUtils rdsUtils = new RdsUtils();

  private static final Set<String> safeToCheckClosedClasses = new HashSet<>(Arrays.asList(
      "HikariProxyConnection",
      "org.postgresql.jdbc.PgConnection",
      "com.mysql.cj.jdbc.ConnectionImpl",
      "org.mariadb.jdbc.Connection"));

  private final PluginService pluginService;
  private final Map<String, TrackedConnectionList> connections;

  private static final class ConnectionLock extends WeakReference<Connection> {
    final ReentrantLock retirement = new ReentrantLock();

    ConnectionLock(final Connection connection) {
      super(connection);
    }
  }

  private static ReentrantLock connectionLock(final Connection connection) {
    try (ResourceLock ignored = lock.obtain()) {
      final List<ConnectionLock> locks =
          connectionLocks.computeIfAbsent(System.identityHashCode(connection), key -> new ArrayList<>());
      for (ConnectionLock connectionLock : locks) {
        if (connectionLock.get() == connection) {
          return connectionLock.retirement;
        }
      }
      final ConnectionLock connectionLock = new ConnectionLock(connection);
      locks.add(connectionLock);
      return connectionLock.retirement;
    }
  }

  /** Closes an internal connection, retiring a captured pool lease before it can be borrowed again. */
  public static void closeConnection(final Connection connection) throws SQLException {
    final List<TrackedConnectionList.Node> nodes = blueGreenConnectionsByIdentity.get(
        System.identityHashCode(connection));
    if (nodes == null) {
      connection.close();
      return;
    }
    closeTrackedNodes(connection, () -> {
      connection.close();
      return null;
    }, nodes, null, SQLException.class);
  }

  public <T, E extends Exception> T closeTrackedConnection(
      final Connection connection, final JdbcCallable<T, E> closeFunc,
      final List<TrackedConnectionList.Node> trackedNodes, final String bgdId, final Class<E> exceptionClass) throws E {
    final List<TrackedConnectionList.Node> snapshot;
    synchronized (trackedNodes) {
      snapshot = new ArrayList<>(trackedNodes);
    }
    final T result = closeTrackedNodes(connection, closeFunc, snapshot, bgdId, exceptionClass);
    synchronized (trackedNodes) {
      trackedNodes.removeIf(node -> !node.isAlive());
    }
    return result;
  }

  public void removeAbortedConnection(final Connection connection, final List<TrackedConnectionList.Node> nodes) {
    final boolean pooled;
    synchronized (nodes) {
      pooled = nodes.stream().anyMatch(node -> node.isPooled() && node.tracks(connection));
      nodes.removeIf(node -> {
        if (node.tracks(connection)) {
          removeTrackedNode(node);
          return true;
        }
        return !node.isAlive();
      });
    }
    if (pooled) {
      this.pluginService.evictConnection(connection);
    }
  }

  private static <T, E extends Exception> T closeTrackedNodes(
      final Connection connection, final JdbcCallable<T, E> closeFunc,
      final List<TrackedConnectionList.Node> trackedNodes, final @Nullable String bgdId,
      final Class<E> exceptionClass) throws E {
    final List<TrackedConnectionList.Node> nodes = new ArrayList<>();
    for (TrackedConnectionList.Node node : trackedNodes) {
      if (node.tracks(connection)) {
        nodes.add(node);
      }
    }
    if (nodes.stream().anyMatch(TrackedConnectionList.Node::isPooled)) {
      boolean retire = false;
      boolean ownsReturn = false;
      try (ResourceLock ignored = lock.obtain()) {
        for (TrackedConnectionList.Node node : nodes) {
          final Thread returning = returningPoolLeases.get(node.connectionRef);
          if (returning != null && returning != Thread.currentThread()) {
            throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass,
                new SQLException(Messages.get("bgd.poolReturnInProgress"), "HY010"));
          }
          final String deployment = node.blueGreenDeploymentId != null ? node.blueGreenDeploymentId : bgdId;
          retire |= deployment != null && isBlueGreenCaptured(connection, deployment);
        }
        retire |= hasBlueGreenGrace(connection);
        if (!retire && !returningPoolLeases.containsKey(nodes.get(0).connectionRef)) {
          nodes.forEach(node -> returningPoolLeases.put(node.connectionRef, Thread.currentThread()));
          ownsReturn = true;
        }
      }
      if (!retire) {
        if (!ownsReturn) {
          return closeFunc.call();
        }
        boolean closed = false;
        try {
          final T result = closeFunc.call();
          closed = true;
          return result;
        } finally {
          try (ResourceLock ignored = lock.obtain()) {
            for (TrackedConnectionList.Node node : nodes) {
              returningPoolLeases.remove(node.connectionRef);
              node.checkedCaptureVersion = 0;
              if (closed) {
                removeTrackedNode(node);
              } else if (node.blueGreenDeploymentId != null) {
                // A switchover may have started while the driver was attempting the return.
                isBlueGreenCaptured(connection, node.blueGreenDeploymentId);
              }
            }
          }
        }
      }
      if (!invalidateSnapshot(nodes, true)) {
        throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass,
            new SQLException(Messages.get("bgd.blueCleanupFailed"), "08006"));
      }
    }
    // Driver close may need a concurrent abort to interrupt network I/O.
    final T result = closeFunc.call();
    nodes.forEach(OpenedConnectionTracker::removeTrackedNode);
    return result;
  }

  private static final class GracePeriod {
    volatile long startNano;
    final long durationNano;

    GracePeriod(final long graceMs) {
      this.durationNano = TimeUnit.MILLISECONDS.toNanos(graceMs);
    }

    boolean isActive() {
      return System.nanoTime() - this.startNano < this.durationNano;
    }
  }

  private static final class BlueGreenGrace {
    final GracePeriod period;
    final ExecutorService worker = getOrCreateBlueGreenExecutor();
    final long registrationCutoff;
    volatile long captureVersion;
    CountDownLatch routingPublished = new CountDownLatch(1);
    boolean routingFailed;
    final Set<String> sourceKeys = new HashSet<>();
    final Set<String> sourceInstanceIds = new HashSet<>();
    final Set<String> targetInstanceIds = new HashSet<>();
    final Set<WeakReference<Connection>> selectedReferences = new HashSet<>();
    final List<TrackedConnectionList.Node> snapshot = new ArrayList<>();
    final Map<Integer, List<BlueGreenConnection>> captured = new ConcurrentHashMap<>();
    final Set<String> recoveredSourceIds = new HashSet<>();
    BlueGreenRoutingUpdate sourcePolicy = BlueGreenRoutingUpdate.ROUTING_ONLY;
    boolean requirePromotedTarget;
    boolean completed;
    int pendingTasks = 1;

    BlueGreenGrace(final long graceMs, final long startNano, final long registrationCutoff) {
      this.period = new GracePeriod(graceMs);
      this.period.startNano = startNano;
      this.registrationCutoff = registrationCutoff;
      this.captureVersion = registrationCutoff;
    }

    boolean isConfirmedTarget(final @Nullable String id) {
      return id != null && !this.sourceInstanceIds.isEmpty()
          && this.targetInstanceIds.contains(id) && !this.sourceInstanceIds.contains(id);
    }

    boolean contains(final Connection connection) {
      return this.find(connection) != null;
    }

    @Nullable BlueGreenConnection find(final Connection connection) {
      final List<BlueGreenConnection> entries = this.captured.get(System.identityHashCode(connection));
      if (entries == null) {
        return null;
      }
      return entries.stream().filter(entry -> entry.connection.get() == connection).findFirst().orElse(null);
    }
  }

  private static final class BlueGreenConnection {
    final WeakReference<Connection> connection;
    boolean completed;
    boolean failed;

    BlueGreenConnection(final Connection connection) {
      this.connection = new WeakReference<>(connection);
    }
  }

  /** Captures candidates and starts the deadline once, even before the source topology is available. */
  public void startBlueGreenGrace(final String bgdId, final long graceMs, final List<HostSpec> hosts) {
    startBlueGreenGrace(bgdId, graceMs, hosts, Collections.emptyList());
  }

  public void startBlueGreenGrace(final String bgdId, final long graceMs, final List<HostSpec> hosts,
      final List<HostSpec> targetHosts) {
    try (ResourceLock ignored = lock.obtain()) {
      if (blueGreenGrace.containsKey(bgdId)) {
        addBlueGreenHosts(bgdId, hosts);
        return;
      }
      final BlueGreenGrace grace = new BlueGreenGrace(graceMs, System.nanoTime(), ++blueGreenRegistrationSequence);
      for (HostSpec target : targetHosts) {
        final String id = target.getHostId();
        if (!StringUtils.isNullOrEmpty(id)) {
          grace.targetInstanceIds.add(id);
        }
      }
      blueGreenGrace.put(bgdId, grace);
      final BlueGreenConnectionPools previousPools = poolGenerations.put(bgdId,
          new BlueGreenConnectionPools(grace.registrationCutoff));
      if (previousPools != null) {
        previousPools.retire(grace.worker);
      }
      addBlueGreenHosts(bgdId, hosts);
      final long delay = Math.max(0, grace.period.durationNano - (System.nanoTime() - grace.period.startNano));
      getOrCreatePruneExecutor().schedule(() -> grace.worker.execute(() -> {
        try (ResourceLock graceLock = lock.obtain()) {
          if (grace.sourceKeys.isEmpty()) {
            LOGGER.warning(() -> Messages.get("bgd.blueSourceTopologyUnknown", new Object[] {bgdId}));
          } else if (grace.sourceInstanceIds.isEmpty()) {
            LOGGER.warning(() -> Messages.get("bgd.blueSourceInstanceIdsUnknown", new Object[] {bgdId}));
          }
        }
        selectBlueGreenCandidates(bgdId, grace);
        final List<TrackedConnectionList.Node> snapshot;
        try (ResourceLock graceLock = lock.obtain()) {
          snapshot = new ArrayList<>(grace.snapshot);
        }
        dispatchBlueGreenCleanup(grace, bgdId, snapshot);
      }), delay, TimeUnit.NANOSECONDS);
    }
  }

  /** A connect may use this generation once its routing rules are visible in storage. */
  public static BlueGreenConnectionPools awaitBlueGreenRouting(final String bgdId, final long deadlineNano)
      throws SQLException {
    while (true) {
      final CountDownLatch publication;
      try (ResourceLock ignored = lock.obtain()) {
        final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
        if (grace != null && grace.routingFailed) {
          throw new SQLException(Messages.get("bgd.connectRoutingUnavailable"), "08001");
        }
        if (grace == null || grace.routingPublished.getCount() == 0) {
          return poolGenerations.computeIfAbsent(bgdId, unused -> new BlueGreenConnectionPools(0));
        }
        publication = grace.routingPublished;
      }
      try {
        if (!publication.await(deadlineNano - System.nanoTime(), TimeUnit.NANOSECONDS)
            || deadlineNano - System.nanoTime() <= 0) {
          throw new SQLTimeoutException(Messages.get("bgd.connectRoutingTimeout"));
        }
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new SQLException(Messages.get("bgd.connectRoutingInterrupted"), ex);
      }
    }
  }

  public enum BlueGreenRoutingUpdate {
    ROUTING_ONLY, BLOCK_KNOWN_SOURCE, PROMOTED
  }

  public static void publishBlueGreenRouting(final String bgdId, final BlueGreenRoutingUpdate update,
      final List<String> availableSourceIds, final Runnable publish) {
    final BlueGreenGrace grace;
    try (ResourceLock ignored = lock.obtain()) {
      grace = blueGreenGrace.get(bgdId);
      if (grace != null && grace.routingPublished.getCount() == 0) {
        grace.routingPublished = new CountDownLatch(1);
      }
    }
    // Storage callbacks may block. Only this deployment's connects wait for publication.
    try {
      publish.run();
    } catch (RuntimeException ex) {
      failBlueGreenRouting(bgdId);
      throw ex;
    }
    try (ResourceLock ignored = lock.obtain()) {
      if (grace != null && blueGreenGrace.get(bgdId) == grace) {
        grace.routingFailed = false;
        if (update == BlueGreenRoutingUpdate.ROUTING_ONLY) {
          grace.requirePromotedTarget = false;
          if (grace.sourcePolicy == BlueGreenRoutingUpdate.BLOCK_KNOWN_SOURCE) {
            for (String id : availableSourceIds) {
              if (grace.sourceInstanceIds.contains(id)) {
                grace.recoveredSourceIds.add(id);
              }
            }
          }
        } else {
          grace.sourcePolicy = update;
          grace.recoveredSourceIds.clear();
          if (update == BlueGreenRoutingUpdate.PROMOTED) {
            grace.requirePromotedTarget = grace.targetInstanceIds.stream().anyMatch(grace::isConfirmedTarget);
          }
        }
        grace.routingPublished.countDown();
      }
    }
  }

  public static void failBlueGreenRouting(final String bgdId) {
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      if (grace != null) {
        grace.routingFailed = true;
        grace.routingPublished.countDown();
      }
    }
  }

  /** End live target verification when the monitors discard this topology. Known retired IDs remain fenced. */
  public static void blueGreenMonitoringReset(final String bgdId) {
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      if (grace != null) {
        grace.requirePromotedTarget = false;
      }
    }
  }

  /** Check the routing decision and register the connection atomically with the start of a switchover. */
  public boolean tryRegisterBlueGreenConnection(
      final String bgdId, final @Nullable Long routingVersion, final HostSpec identifiedHost,
      final Connection connection, final boolean pooled, final List<TrackedConnectionList.Node> trackedNodes) {
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      final String instanceId = identifiedHost.getHostId();
      if (routingVersion != null && grace != null) {
        if (grace.routingFailed
            || (routingVersion == grace.registrationCutoff && grace.routingPublished.getCount() > 0)) {
          return false;
        }
        if ((routingVersion != grace.registrationCutoff || grace.requirePromotedTarget)
            && !grace.isConfirmedTarget(instanceId)) {
          return false;
        }
        if (grace.sourcePolicy != BlueGreenRoutingUpdate.ROUTING_ONLY && instanceId != null
            && grace.sourceInstanceIds.contains(instanceId) && !grace.targetInstanceIds.contains(instanceId)
            && !grace.recoveredSourceIds.contains(instanceId)) {
          return false;
        }
      }
      final TrackedConnectionList.Node node = registerConnection(identifiedHost, connection, pooled, bgdId);
      if (node != null) {
        trackedNodes.add(node);
      }
    }
    logOpenedConnections();
    return true;
  }

  private static void dispatchBlueGreenCleanup(
      final BlueGreenGrace grace, final String bgdId, final List<TrackedConnectionList.Node> snapshot) {
    final Map<WeakReference<Connection>, List<TrackedConnectionList.Node>> groups = new IdentityHashMap<>();
    for (TrackedConnectionList.Node node : snapshot) {
      groups.computeIfAbsent(node.connectionRef, unused -> new ArrayList<>()).add(node);
    }
    synchronized (grace) {
      grace.pendingTasks += groups.size();
    }
    for (Map.Entry<WeakReference<Connection>, List<TrackedConnectionList.Node>> group : groups.entrySet()) {
      final List<TrackedConnectionList.Node> nodes = group.getValue();
      final Connection connection = group.getKey().get();
      if (connection == null) {
        try (ResourceLock ignored = lock.obtain()) {
          clearGracePeriod(nodes, bgdId, grace.period);
        }
        completeBlueGreenTask(grace);
        continue;
      }
      final WeakReference<Connection> connectionRef = new WeakReference<>(connection);
      grace.worker.execute(() -> {
        boolean retired = false;
        try {
          retired = invalidateSnapshot(nodes);
        } finally {
          try (ResourceLock ignored = lock.obtain()) {
            clearGracePeriod(nodes, bgdId, grace.period);
          }
          synchronized (grace) {
            final Connection capturedConnection = connectionRef.get();
            final BlueGreenConnection entry = capturedConnection == null ? null : grace.find(capturedConnection);
            if (entry != null) {
              entry.completed = true;
              entry.failed = !retired;
            }
          }
          completeBlueGreenTask(grace);
        }
      });
    }
    completeBlueGreenTask(grace);
  }

  private static void completeBlueGreenTask(final BlueGreenGrace grace) {
    synchronized (grace) {
      grace.pendingTasks--;
      if (grace.pendingTasks == 0) {
        grace.completed = true;
      }
      grace.notifyAll();
    }
  }

  /** Resolves only candidates captured at the start of the grace period. */
  public void addBlueGreenHosts(final String bgdId, final List<HostSpec> hosts) {
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      if (grace == null) {
        return;
      }
      boolean changed = false;
      for (HostSpec host : hosts) {
        changed |= grace.sourceKeys.add(host.getHostAndPort());
        changed |= grace.sourceKeys.add(host.getHost());
        final String hostId = host.getHostId();
        if (!StringUtils.isNullOrEmpty(hostId)) {
          changed |= grace.sourceKeys.add(hostId);
          changed |= grace.sourceInstanceIds.add(hostId);
        }
      }
      if (changed) {
        grace.captureVersion = ++blueGreenRegistrationSequence;
        synchronized (grace) {
          grace.pendingTasks++;
          grace.completed = false;
        }
        grace.worker.execute(() -> {
          try {
            selectBlueGreenCandidates(bgdId, grace);
          } finally {
            completeBlueGreenTask(grace);
          }
        });
      }
    }
  }

  private static void selectBlueGreenCandidates(final String bgdId, final BlueGreenGrace grace) {
    final List<TrackedConnectionList.Node> lateNodes = new ArrayList<>();
    for (List<TrackedConnectionList.Node> group : blueGreenConnectionsByIdentity.values()) {
      for (TrackedConnectionList.Node node : group) {
        try (ResourceLock ignored = lock.obtain()) {
          if (blueGreenGrace.get(bgdId) != grace) {
            dispatchLateBlueGreenNodes(bgdId, grace, lateNodes);
            return;
          }
          captureBlueGreenNode(bgdId, grace, node, lateNodes);
        }
      }
    }
    try (ResourceLock ignored = lock.obtain()) {
      dispatchLateBlueGreenNodes(bgdId, grace, lateNodes);
    }
  }

  // The tracker lock protects registration order, host matching, and snapshot membership.
  private static void captureBlueGreenNode(
      final String bgdId, final BlueGreenGrace grace, final TrackedConnectionList.Node node,
      final List<TrackedConnectionList.Node> lateNodes) {
    final Connection connection = node.connectionRef.get();
    final boolean hostMatches;
    if (node.blueGreenDeploymentId != null) {
      hostMatches = bgdId.equals(node.blueGreenDeploymentId) && !grace.isConfirmedTarget(node.instanceId);
    } else {
      hostMatches = node.instanceId != null ? grace.sourceInstanceIds.contains(node.instanceId)
          : !Collections.disjoint(node.hostKeys, grace.sourceKeys);
    }
    if (connection == null || returningPoolLeases.containsKey(node.connectionRef)
        || node.registrationSequence > grace.registrationCutoff
        || node.registrationNano - grace.period.startNano > 0
        || !hostMatches
        || !grace.selectedReferences.add(node.connectionRef)) {
      return;
    }
    synchronized (grace) {
      if (!grace.contains(connection)) {
        grace.captured.computeIfAbsent(System.identityHashCode(connection), unused -> new CopyOnWriteArrayList<>())
            .add(new BlueGreenConnection(connection));
      }
    }
    if (grace.period.isActive()) {
      grace.snapshot.add(node);
    } else {
      if (lateNodes.isEmpty()) {
        synchronized (grace) {
          grace.pendingTasks++;
          grace.completed = false;
        }
      }
      lateNodes.add(node);
    }
    if (!graceHashes.containsKey(node.connectionRef)) {
      final int hash = System.identityHashCode(connection);
      graceHashes.put(node.connectionRef, hash);
      graceConnections.computeIfAbsent(hash, unused -> new HashSet<>()).add(node.connectionRef);
    }
    gracePeriods.computeIfAbsent(node.connectionRef, unused -> new ConcurrentHashMap<>()).put(bgdId, grace.period);
  }

  private static void dispatchLateBlueGreenNodes(
      final String bgdId, final BlueGreenGrace grace, final List<TrackedConnectionList.Node> lateNodes) {
    if (!lateNodes.isEmpty()) {
      grace.worker.execute(() -> dispatchBlueGreenCleanup(grace, bgdId, lateNodes));
    }
  }

  public static boolean isBlueGreenCaptured(final @Nullable Connection connection, final String bgdId) {
    final BlueGreenGrace active = blueGreenGrace.get(bgdId);
    if (connection == null || active == null) {
      return false;
    }
    if (active.contains(connection)) {
      return true;
    }
    final List<TrackedConnectionList.Node> candidates = blueGreenConnectionsByIdentity.get(
        System.identityHashCode(connection));
    if (candidates == null || candidates.stream().noneMatch(node -> node.tracks(connection)
        && node.registrationSequence <= active.registrationCutoff
        && node.checkedCaptureVersion != active.captureVersion)) {
      return false;
    }
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      if (grace == null) {
        return false;
      }
      final List<TrackedConnectionList.Node> nodes =
          blueGreenConnectionsByIdentity.get(System.identityHashCode(connection));
      if (nodes != null) {
        final List<TrackedConnectionList.Node> lateNodes = new ArrayList<>();
        for (TrackedConnectionList.Node node : nodes) {
          if (node.tracks(connection)) {
            captureBlueGreenNode(bgdId, grace, node, lateNodes);
            node.checkedCaptureVersion = grace.captureVersion;
          }
        }
        dispatchLateBlueGreenNodes(bgdId, grace, lateNodes);
      }
      synchronized (grace) {
        return grace.contains(connection);
      }
    }
  }

  /** Waits until the captured connection has been handed off to asynchronous cleanup. */
  public static boolean awaitBlueGreenCleanup(final Connection connection, final String bgdId, final long timeoutMs)
      throws InterruptedException, SQLException {
    final BlueGreenGrace grace;
    try (ResourceLock ignored = lock.obtain()) {
      grace = blueGreenGrace.get(bgdId);
    }
    if (grace == null) {
      return true;
    }
    synchronized (grace) {
      final BlueGreenConnection entry = grace.find(connection);
      if (entry == null) {
        return true;
      }
      final long remainingGrace = Math.max(0,
          grace.period.durationNano - (System.nanoTime() - grace.period.startNano));
      final long timeoutNano = Math.max(0, TimeUnit.MILLISECONDS.toNanos(timeoutMs));
      final long totalWait = remainingGrace > Long.MAX_VALUE - timeoutNano
          ? Long.MAX_VALUE : remainingGrace + timeoutNano;
      final long waitStarted = System.nanoTime();
      while (!grace.completed && !entry.completed) {
        final long elapsed = System.nanoTime() - waitStarted;
        final long remaining = totalWait - elapsed;
        if (remaining <= 0) {
          return false;
        }
        TimeUnit.NANOSECONDS.timedWait(grace, remaining);
      }
      if (entry.failed) {
        throw new SQLException(Messages.get("bgd.blueCleanupFailed"), "08006");
      }
      return true;
    }
  }

  /** Allows a newly discovered deployment to establish a new grace period. */
  public static boolean resetCompletedBlueGreenGrace(final String bgdId) {
    try (ResourceLock ignored = lock.obtain()) {
      final BlueGreenGrace grace = blueGreenGrace.get(bgdId);
      if (grace != null) {
        synchronized (grace) {
          if (grace.completed) {
            grace.routingPublished.countDown();
            blueGreenGrace.remove(bgdId);
            return true;
          }
          return false;
        }
      }
      return true;
    }
  }

  /**
   * Returns whether the currently tracked physical connection was captured for a grace period.
   */
  public static boolean isInGracePeriod(final PluginService pluginService, final String bgdId) {
    final TrackedConnectionList.Node node = pluginService.getTrackedConnectionNode();
    return isInGracePeriod(node, pluginService.getCurrentConnection(), bgdId);
  }

  public static boolean isInGracePeriod(
      final TrackedConnectionList.@Nullable Node node, final @Nullable Connection currentConnection,
      final String bgdId) {
    if (node == null) {
      return false;
    }
    final Connection connection = node.connectionRef.get();
    if (connection == null || connection != currentConnection) {
      return false;
    }
    final Map<String, GracePeriod> periods = gracePeriods.get(node.connectionRef);
    final GracePeriod gracePeriod = periods == null ? null : periods.get(bgdId);
    return gracePeriod != null && gracePeriod.isActive();
  }

  private static boolean hasBlueGreenGrace(final Connection connection) {
    if (blueGreenGrace.isEmpty() && gracePeriods.isEmpty()
        && !blueGreenAbortedConnections.containsKey(System.identityHashCode(connection))) {
      return false;
    }
    try (ResourceLock ignored = lock.obtain()) {
      final List<WeakReference<Connection>> aborted = blueGreenAbortedConnections.get(
          System.identityHashCode(connection));
      final Set<WeakReference<Connection>> captured = graceConnections.get(System.identityHashCode(connection));
      if ((aborted != null && aborted.stream().anyMatch(ref -> ref.get() == connection))
          || (captured != null && captured.stream().anyMatch(ref -> ref.get() == connection))) {
        return true;
      }
      for (Map.Entry<String, BlueGreenGrace> entry : blueGreenGrace.entrySet()) {
        if (isBlueGreenCaptured(connection, entry.getKey())) {
          synchronized (entry.getValue()) {
            final BlueGreenConnection selected = entry.getValue().find(connection);
            if (selected != null && !selected.completed) {
              return true;
            }
          }
        }
      }
      return false;
    }
  }

  /** Schedule a follow-up drain on the same cleanup workers while the driver is running. */
  public static void retryBlueGreenPoolCleanup(final Runnable cleanup) {
    try (ResourceLock ignored = lock.obtain()) {
      final ScheduledExecutorService timer = pruneConnectionsExecutorService;
      final ExecutorService worker = blueGreenExecutor;
      if (timer != null && !timer.isShutdown() && worker != null && !worker.isShutdown()) {
        timer.schedule(() -> worker.execute(cleanup), 1, TimeUnit.SECONDS);
      }
    }
  }

  private static ScheduledExecutorService getOrCreatePruneExecutor() {
    ScheduledExecutorService executor = pruneConnectionsExecutorService;
    if (executor == null || executor.isShutdown()) {
      try (ResourceLock ignored = lock.obtain()) {
        executor = pruneConnectionsExecutorService;
        if (executor == null || executor.isShutdown()) {
          executor = ExecutorFactory.newSingleThreadScheduledThreadExecutor("pruneConnection");
          executor.scheduleAtFixedRate(
              OpenedConnectionTracker::pruneConnections, PRUNE_INTERVAL_SEC, PRUNE_INTERVAL_SEC, TimeUnit.SECONDS);
          pruneConnectionsExecutorService = executor;
        }
      }
    }
    return executor;
  }

  // Keep blocked driver aborts bounded and independent of ordinary Aurora failover invalidation.
  private static ExecutorService getOrCreateBlueGreenExecutor() {
    try (ResourceLock ignored = lock.obtain()) {
      if (blueGreenExecutor == null || blueGreenExecutor.isShutdown()) {
        blueGreenExecutor = ExecutorFactory.newFixedThreadPoolWithIdleTimeout(
            MAX_BLUE_GREEN_WORKERS, 60, TimeUnit.SECONDS, "blueGreenCleanup");
      }
      return blueGreenExecutor;
    }
  }

  private static ExecutorService getOrCreateInvalidateExecutor() {
    ExecutorService executor = invalidateConnectionsExecutorService;
    if (executor == null || executor.isShutdown()) {
      try (ResourceLock ignored = lock.obtain()) {
        executor = invalidateConnectionsExecutorService;
        if (executor == null || executor.isShutdown()) {
          executor = ExecutorFactory.newCachedThreadPool("invalidateConnection");
          invalidateConnectionsExecutorService = executor;
        }
      }
    }
    return executor;
  }

  public OpenedConnectionTracker(final PluginService pluginService) {
    this(pluginService, openedConnections);
  }

  private OpenedConnectionTracker(
      final PluginService pluginService, final Map<String, TrackedConnectionList> connections) {
    this.pluginService = pluginService;
    this.connections = connections;
  }

  public static OpenedConnectionTracker forBlueGreen(final PluginService pluginService) {
    return new OpenedConnectionTracker(pluginService, blueGreenConnections);
  }

  public TrackedConnectionList.@Nullable Node populateOpenedConnectionQueue(
      final HostSpec hostSpec, final Connection conn) {
    return populateOpenedConnectionQueue(hostSpec, conn, false);
  }

  public TrackedConnectionList.@Nullable Node populateOpenedConnectionQueue(
      final HostSpec hostSpec, final Connection conn, final boolean pooled) {
    return populateOpenedConnectionQueue(hostSpec, conn, pooled, null);
  }

  public TrackedConnectionList.@Nullable Node populateOpenedConnectionQueue(
      final HostSpec hostSpec, final Connection conn, final boolean pooled, final @Nullable String bgdId) {
    if (hostSpec == null || conn == null) {
      return null;
    }

    final TrackedConnectionList.Node node;
    if (this.connections == blueGreenConnections) {
      try (ResourceLock ignored = lock.obtain()) {
        node = registerConnection(hostSpec, conn, pooled, bgdId);
      }
    } else {
      node = registerConnection(hostSpec, conn, pooled, bgdId);
    }
    logOpenedConnections();
    return node;
  }

  // Caller holds the tracker lock so a switchover snapshot cannot split a registration.
  private TrackedConnectionList.@Nullable Node registerConnection(final HostSpec hostSpec,
      final Connection conn, final boolean pooled, final @Nullable String bgdId) {
    // Share the reference so closing or invalidating a connection also invalidates its aliases.
    final WeakReference<Connection> connectionRef = new WeakReference<>(conn);
    final boolean instanceEndpoint = rdsUtils.isRdsInstance(hostSpec.getHost());
    final String hostId = hostSpec.getHostId();
    final @Nullable String instanceId = StringUtils.isNullOrEmpty(hostId) ? null : hostId;
    final String hostAndPort = hostSpec.getHostAndPort();
    final Set<String> hostKeys = new HashSet<>();
    hostKeys.add(hostSpec.getHost());
    hostKeys.add(hostAndPort);
    if (!StringUtils.isNullOrEmpty(hostId)) {
      hostKeys.add(hostId);
    }
    TrackedConnectionList.Node node = null;
    final long registrationNano = System.nanoTime();
    final long sequence = this.connections == blueGreenConnections ? ++blueGreenRegistrationSequence : 0;
    if ((!instanceEndpoint || this.connections == blueGreenConnections) && !StringUtils.isNullOrEmpty(hostId)) {
      node = trackConnection(hostId, connectionRef, pooled, registrationNano, sequence, hostKeys, instanceId, bgdId);
    }
    if (instanceEndpoint || !StringUtils.isNullOrEmpty(hostAndPort)) {
      node = trackConnection(hostAndPort, connectionRef, pooled, registrationNano, sequence, hostKeys, instanceId,
          bgdId);
    }
    if (this.connections == blueGreenConnections && node != null) {
      blueGreenConnectionsByIdentity.computeIfAbsent(
          System.identityHashCode(conn), key -> new CopyOnWriteArrayList<>())
          .add(node);
    }
    return node;
  }

  /**
   * Invalidates all opened connections pointing to the same node in a daemon thread. 1
   *
   * @param hostSpec The {@link HostSpec} object containing the url of the node.
   */
  public void invalidateAllConnections(final HostSpec hostSpec) {
    if (hostSpec == null) {
      return;
    }
    invalidateAllConnections(hostSpec.getHostAndPort(), hostSpec.getHost(), hostSpec.getHostId());
  }

  public void invalidateAllConnections(final HostSpec hostSpec, final String bgdId) {
    if (hostSpec == null) {
      return;
    }
    invalidateConnectionsForDeployment(bgdId, hostSpec.getHostAndPort(), hostSpec.getHost(), hostSpec.getHostId());
  }

  public void invalidateAllConnections(final @Nullable String... keys) {
    invalidateConnectionsForDeployment(null, keys);
  }

  private void invalidateConnectionsForDeployment(final @Nullable String bgdId, final @Nullable String... keys) {
    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_INVALIDATE_CONNECTIONS, TelemetryTraceLevel.NESTED);

    try {
      if (this.connections == blueGreenConnections) {
        final List<TrackedConnectionList.Node> snapshot = new ArrayList<>();
        try (ResourceLock ignored = lock.obtain()) {
          for (String key : keys) {
            if (key == null) {
              continue;
            }
            final TrackedConnectionList list = this.connections.get(key);
            logConnectionList(key, list);
            if (list != null) {
              list.collectNodes(snapshot);
            }
          }
          if (bgdId != null) {
            snapshot.removeIf(node -> node.blueGreenDeploymentId != null
                && !node.blueGreenDeploymentId.equals(bgdId));
          }
        }
        if (!snapshot.isEmpty()) {
          getOrCreateBlueGreenExecutor().submit(() -> invalidateSnapshot(snapshot));
        }
        return;
      }
      for (String key : keys) {
        if (key == null) {
          continue;
        }
        try {
          final TrackedConnectionList connectionList = this.connections.get(key);
          logConnectionList(key, connectionList);
          invalidateConnections(connectionList);
        } catch (Exception ex) {
          // ignore and continue
        }
      }
    } finally {
      if (telemetryContext != null) {
        telemetryContext.closeContext();
      }
    }
  }

  /**
   * Schedules invalidation of the connections currently tracked for these hosts. Endpoints can
   * point to the new deployment by the time the grace period expires.
   */
  public void scheduleInvalidation(final List<HostSpec> hosts, final long graceMs) {
    scheduleInvalidation(hosts, graceMs, "1");
  }

  public void scheduleInvalidation(final List<HostSpec> hosts, final long graceMs, final String bgdId) {
    final Set<String> keys = new HashSet<>();
    for (HostSpec host : hosts) {
      keys.add(host.getHostAndPort());
      keys.add(host.getHost());
      final String hostId = host.getHostId();
      if (hostId != null) {
        keys.add(hostId);
      }
    }
    try (ResourceLock ignored = lock.obtain()) {
      final List<TrackedConnectionList.Node> snapshot = new ArrayList<>();
      for (String key : keys) {
        final TrackedConnectionList list = this.connections.get(key);
        if (list != null) {
          list.collectNodes(snapshot);
        }
      }
      final GracePeriod gracePeriod = new GracePeriod(graceMs);
      for (TrackedConnectionList.Node node : snapshot) {
        node.invalidateAliases = true;
        final Connection connection = node.connectionRef.get();
        if (connection != null && !graceHashes.containsKey(node.connectionRef)) {
          final int hash = System.identityHashCode(connection);
          graceHashes.put(node.connectionRef, hash);
          graceConnections.computeIfAbsent(hash, key -> new HashSet<>()).add(node.connectionRef);
        }
        gracePeriods.computeIfAbsent(node.connectionRef, key -> new ConcurrentHashMap<>()).put(bgdId, gracePeriod);
      }
      try {
        gracePeriod.startNano = System.nanoTime();
        scheduleInvalidation(() -> {
          try {
            invalidateSnapshot(snapshot);
          } finally {
            try (ResourceLock graceLock = lock.obtain()) {
              clearGracePeriod(snapshot, bgdId, gracePeriod);
            }
          }
        }, graceMs);
      } catch (RuntimeException ex) {
        clearGracePeriod(snapshot, bgdId, gracePeriod);
        throw ex;
      }
    }
  }

  void scheduleInvalidation(final Runnable task, final long graceMs) {
    final ExecutorService worker = getOrCreateInvalidateExecutor();
    getOrCreatePruneExecutor().schedule(() -> worker.execute(task), graceMs, TimeUnit.MILLISECONDS);
  }

  private static void clearGracePeriod(
      final List<TrackedConnectionList.Node> snapshot, final String bgdId, final GracePeriod gracePeriod) {
    for (TrackedConnectionList.Node node : snapshot) {
      final Map<String, GracePeriod> periods = gracePeriods.get(node.connectionRef);
      if (periods != null) {
        periods.remove(bgdId, gracePeriod);
        if (periods.isEmpty()) {
          removeGraceReference(node.connectionRef);
        }
      }
    }
  }

  // Called under the tracker lock. All aliases of a registration share the same reference.
  private static void removeGraceReference(final WeakReference<Connection> ref) {
    gracePeriods.remove(ref);
    final Integer hash = graceHashes.remove(ref);
    if (hash != null) {
      final Set<WeakReference<Connection>> refs = graceConnections.get(hash);
      if (refs != null) {
        refs.remove(ref);
        if (refs.isEmpty()) {
          graceConnections.remove(hash);
        }
      }
    }
  }

  private static boolean invalidateSnapshot(final List<TrackedConnectionList.Node> snapshot) {
    return invalidateSnapshot(snapshot, false);
  }

  private static boolean invalidateSnapshot(final List<TrackedConnectionList.Node> snapshot, final boolean poolReturn) {
    boolean allRetired = true;
    final Map<Connection, List<TrackedConnectionList.Node>> connections = new IdentityHashMap<>();
    for (TrackedConnectionList.Node node : snapshot) {
      final Connection conn = node.connectionRef.get();
      if (conn != null) {
        connections.computeIfAbsent(conn, key -> new ArrayList<>()).add(node);
      }
    }
    LOGGER.finest(() -> Messages.get("OpenedConnectionTracker.invalidatingSnapshot",
        new Object[] {connections.size()}));
    for (Map.Entry<Connection, List<TrackedConnectionList.Node>> entry : connections.entrySet()) {
      final Connection conn = entry.getKey();
      final ReentrantLock retirement = connectionLock(conn);
      if (poolReturn) {
        // A worker already retiring this lease may be blocked in the driver. Do not recycle it or wait for it.
        if (!retirement.tryLock()) {
          allRetired = false;
          continue;
        }
      } else {
        retirement.lock();
      }
      try {
        boolean tracked = false;
        final Set<PluginService> owners = Collections.newSetFromMap(new IdentityHashMap<>());
        for (TrackedConnectionList.Node node : entry.getValue()) {
          if (node.tracks(conn)) {
            tracked = true;
            final WeakReference<PluginService> ownerRef = node.ownerService;
            final PluginService owner = ownerRef == null ? null : ownerRef.get();
            if (owner != null) {
              owners.add(owner);
            }
          }
        }
        if (tracked) {
          boolean retired = false;
          try {
            boolean alreadyAborted;
            try (ResourceLock ignored = lock.obtain()) {
              final List<WeakReference<Connection>> aborted = blueGreenAbortedConnections.get(
                  System.identityHashCode(conn));
              alreadyAborted = aborted != null && aborted.stream().anyMatch(ref -> ref.get() == conn);
            }
            if (!alreadyAborted) {
              if (!conn.getClass().getName().startsWith("com.mchange.v2.c3p0.")
                  || !C3P0PooledConnectionProvider.abortPooledConnection(conn, abortConnectionExecutor)) {
                conn.abort(abortConnectionExecutor);
              }
            }
            retired = true;
          } catch (SQLException | RuntimeException ex) {
            // Continue aborting the remaining connections.
          }
          for (PluginService owner : owners) {
            try {
              retired |= owner.evictConnection(conn);
            } catch (RuntimeException ex) {
              // Continue evicting connections from other providers.
            }
          }
          if (retired) {
            try (ResourceLock ignored = lock.obtain()) {
              final List<WeakReference<Connection>> aborted = blueGreenAbortedConnections.computeIfAbsent(
                  System.identityHashCode(conn), key -> new ArrayList<>());
              if (aborted.stream().noneMatch(ref -> ref.get() == conn)) {
                aborted.add(new WeakReference<>(conn));
              }
            }
            for (TrackedConnectionList.Node node : entry.getValue()) {
              removeTrackedNode(node);
            }
          } else {
            allRetired = false;
          }
        }
      } finally {
        retirement.unlock();
      }
    }
    return allRetired;
  }

  /**
   * Removes a tracked connection in O(1) using a direct node reference.
   *
   * @param node the node returned by {@link #populateOpenedConnectionQueue}
   */
  public void removeConnectionTracking(final TrackedConnectionList.Node node) {
    if (node == null) {
      return;
    }
    removeTrackedNode(node);
  }

  /**
   * Removes a tracked connection by scanning the list for the given host.
   * This is the O(n) fallback used when no node reference is available.
   *
   * @param hostSpec the host specification identifying the connection's host
   * @param connection the connection to remove from tracking
   */
  public void removeConnectionTracking(final HostSpec hostSpec, final Connection connection) {
    final String hostAndPort = rdsUtils.isRdsInstance(hostSpec.getHost())
        ? hostSpec.getHostAndPort()
        : null;

    if (StringUtils.isNullOrEmpty(hostAndPort)) {
      return;
    }

    final TrackedConnectionList connectionList = this.connections.get(hostAndPort);
    if (connectionList != null) {
      final Connection target = connection;
      connectionList.removeIf(
          connectionWeakReference -> {
            final Connection conn = connectionWeakReference.get();
            return conn == null || conn == target;
          });
    }
  }

  private static void removeTrackedNode(final TrackedConnectionList.Node node) {
    node.ownerList.remove(node);
    if (!node.invalidateAliases) {
      return;
    }
    try (ResourceLock ignored = lock.obtain()) {
      removeGraceReference(node.connectionRef);
    }
  }

  private TrackedConnectionList.Node trackConnection(
      final String instanceEndpoint, final WeakReference<Connection> connectionRef, final boolean pooled,
      final long registrationNano, final long sequence, final Set<String> hostKeys, final @Nullable String instanceId,
      final @Nullable String bgdId) {
    getOrCreatePruneExecutor();
    final TrackedConnectionList connectionList =
        this.connections.computeIfAbsent(
            instanceEndpoint,
            (k) -> new TrackedConnectionList());
    final WeakReference<PluginService> owner = this.connections == blueGreenConnections
        ? new WeakReference<>(this.pluginService) : null;
    return connectionList.addReference(
        connectionRef, owner, pooled, registrationNano, sequence, hostKeys, instanceId, bgdId);
  }

  private void invalidateConnections(final @Nullable TrackedConnectionList connectionList) {
    if (connectionList == null || connectionList.isEmpty()) {
      return;
    }
    // connectionList is non-null past the guard; capture it so the refinement holds inside the lambda.
    final TrackedConnectionList list = connectionList;
    getOrCreateInvalidateExecutor().submit(() -> {
      final List<Connection> connections = list.drainAll();
      for (final Connection conn : connections) {
        if (this.connections == openedConnections && hasBlueGreenGrace(conn)) {
          continue;
        }
        try {
          conn.abort(abortConnectionExecutor);
        } catch (final SQLException e) {
          // The driver may already have closed the connection.
        }
      }
    });
  }

  public void logOpenedConnections() {
    LOGGER.finest(() -> {
      final StringBuilder builder = new StringBuilder();
      this.connections.forEach((key, list) -> {
        if (!list.isEmpty()) {
          builder.append("\t");
          builder.append(key).append(" :");
          builder.append("\n\t{");
          list.appendTo(builder);
          builder.append("\n\t}\n");
        }
      });
      return String.format("Opened Connections Tracked: \n[\n%s\n]", builder);
    });
  }

  private void logConnectionList(final String host, final @Nullable TrackedConnectionList list) {
    if (list == null || list.isEmpty()) {
      return;
    }

    final StringBuilder builder = new StringBuilder();
    builder.append(host).append("\n[");
    list.appendTo(builder);
    builder.append("\n]");
    LOGGER.finest(() -> Messages.get("OpenedConnectionTracker.invalidatingConnections",
        new Object[] {builder.toString()}));
  }

  protected static void pruneConnections() {
    pruneConnections(openedConnections);
    pruneConnections(blueGreenConnections);
    try (ResourceLock ignored = lock.obtain()) {
      final List<WeakReference<Connection>> stale = new ArrayList<>();
      for (WeakReference<Connection> ref : gracePeriods.keySet()) {
        if (ref.get() == null) {
          stale.add(ref);
        }
      }
      stale.forEach(OpenedConnectionTracker::removeGraceReference);
      blueGreenAbortedConnections.values().forEach(refs -> refs.removeIf(ref -> ref.get() == null));
      blueGreenAbortedConnections.values().removeIf(List::isEmpty);
      connectionLocks.values().forEach(refs -> refs.removeIf(ref -> ref.get() == null));
      connectionLocks.values().removeIf(List::isEmpty);
      blueGreenConnectionsByIdentity.values().forEach(nodes -> nodes.removeIf(node -> !node.isAlive()));
      blueGreenConnectionsByIdentity.values().removeIf(List::isEmpty);
      blueGreenGrace.values().forEach(grace -> {
        grace.selectedReferences.removeIf(ref -> ref.get() == null);
        grace.snapshot.removeIf(node -> !node.isAlive());
        synchronized (grace) {
          grace.captured.values().forEach(entries -> entries.removeIf(entry -> entry.connection.get() == null));
          grace.captured.values().removeIf(List::isEmpty);
        }
      });
    }
  }

  private static void pruneConnections(final Map<String, TrackedConnectionList> connections) {
    for (TrackedConnectionList list : connections.values()) {
      final List<TrackedConnectionList.Node> snapshot = new ArrayList<>();
      list.collectNodes(snapshot);
      for (TrackedConnectionList.Node node : snapshot) {
        final Connection conn = node.connectionRef.get();
        if (conn == null) {
          list.remove(node);
        } else if (safeToCheckClosedClasses.contains(conn.getClass().getSimpleName())
            || safeToCheckClosedClasses.contains(conn.getClass().getName())) {
          try {
            // Even a local driver check can wait for I/O in another thread. Never retain the list lock here.
            if (conn.isClosed()) {
              list.remove(node);
            }
          } catch (SQLException ex) {
            // Leave it tracked for the next sweep.
          }
        }
      }
    }
  }

  public static void clearCache() {
    clearCache(true);
  }

  private static void clearCache(final boolean retirePools) {
    try (ResourceLock ignored = lock.obtain()) {
      // Cancel pending grace snapshots. Ordinary invalidation workers may still be draining their lists.
      gracePeriods.keySet().forEach(WeakReference::clear);
      openedConnections.clear();
      blueGreenConnections.values().forEach(list -> list.removeIf(ref -> true));
      blueGreenConnections.clear();
      blueGreenConnectionsByIdentity.clear();
      gracePeriods.clear();
      graceHashes.clear();
      graceConnections.clear();
      blueGreenAbortedConnections.clear();
      blueGreenGrace.values().forEach(grace -> {
        grace.routingPublished.countDown();
        synchronized (grace) {
          grace.completed = true;
          grace.notifyAll();
        }
      });
      blueGreenGrace.clear();
      if (retirePools && !poolGenerations.isEmpty()) {
        final ExecutorService worker = getOrCreateBlueGreenExecutor();
        poolGenerations.values().forEach(pools -> pools.retire(worker));
      }
      poolGenerations.clear();
    }
  }

  public static void releaseResources() {
    try (ResourceLock ignored = lock.obtain()) {
      if (pruneConnectionsExecutorService != null) {
        pruneConnectionsExecutorService.shutdownNow();
      }
      if (blueGreenExecutor != null) {
        blueGreenExecutor.shutdownNow();
      }
      if (invalidateConnectionsExecutorService != null) {
        invalidateConnectionsExecutorService.shutdownNow();
      }
      // Driver.releaseResources() also closes the native connection providers.
      clearCache(false);
    }
  }
}
