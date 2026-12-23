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

package software.amazon.jdbc.hostlistprovider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.storage.StorageService;

class ClusterTopologyMonitorImplPanicModeTest {

  private static final String CLUSTER_ID = "cluster-id";
  private static final long NO_PROGRESS_TIMEOUT_MS = 100;
  private static final long WAIT_MS = 10_000;

  @Mock private FullServicesContainer servicesContainer;
  @Mock private PluginService pluginService;
  @Mock private StorageService storageService;
  @Mock private EventPublisher eventPublisher;
  @Mock private TargetDriverDialect targetDriverDialect;
  @Mock private Dialect dialect;
  @Mock private TopologyUtils topologyUtils;
  @Mock private Connection connection;
  @Mock private MonitoringConnectionHandler connectionHandler;

  private final AtomicReference<Topology> storedTopology = new AtomicReference<>();
  private final HostSpec initialHost = host("cluster-ro.example.com", HostRole.READER);
  private final HostSpec staleHost = host("mycluster-restore-0-temporary.example.com", HostRole.READER);
  private final HostSpec writer = host("mycluster-0.example.com", HostRole.WRITER);

  private AutoCloseable closeable;
  private TestMonitor monitor;
  private Thread monitorThread;

  private static HostSpec host(final String name, final HostRole role) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host(name).port(5432).role(role).hostId(name).build();
  }

  @BeforeEach
  void setUp() throws Exception {
    this.closeable = MockitoAnnotations.openMocks(this);

    when(this.servicesContainer.getPluginService()).thenReturn(this.pluginService);
    when(this.servicesContainer.getStorageService()).thenReturn(this.storageService);
    when(this.servicesContainer.getEventPublisher()).thenReturn(this.eventPublisher);
    when(this.pluginService.getTargetDriverDialect()).thenReturn(this.targetDriverDialect);
    when(this.pluginService.getDialect()).thenReturn(this.dialect);

    when(this.storageService.get(any(), any(), anyBoolean()))
        .thenAnswer(invocation -> this.storedTopology.get());
    doAnswer(invocation -> {
      this.storedTopology.set(invocation.getArgument(1));
      return null;
    }).when(this.storageService).set(any(), any());

    this.storedTopology.set(new Topology(Collections.singletonList(this.staleHost)));
  }

  @AfterEach
  void tearDown() throws Exception {
    if (this.monitor != null) {
      this.monitor.stop();
    }
    if (this.monitorThread != null) {
      this.monitorThread.join(5000);
    }
    this.closeable.close();
  }

  private void initialEndpointReachesWriter() throws SQLException {
    when(this.pluginService.forceConnect(any(HostSpec.class), any(Properties.class))).thenReturn(this.connection);
    when(this.topologyUtils.isWriterInstance(this.connection)).thenReturn(true);
    when(this.topologyUtils.queryForTopology(any(), any(), any()))
        .thenReturn(Collections.singletonList(this.writer));
    when(this.connectionHandler.acceptConnection(any(), anyBoolean(), any())).thenAnswer(invocation -> {
      this.monitor.monitoringConnection.set(invocation.<Connection>getArgument(0), false);
      return true;
    });
  }

  private void startMonitor(final WorkerBehavior workerBehavior) {
    this.startMonitor(workerBehavior, NO_PROGRESS_TIMEOUT_MS);
  }

  private void startMonitor(final WorkerBehavior workerBehavior, final long noProgressTimeoutMs) {
    this.monitor = new TestMonitor(workerBehavior);
    this.monitor.noProgressTimeoutMs = noProgressTimeoutMs;
    this.monitorThread = new Thread(() -> {
      try {
        this.monitor.monitor();
      } catch (Exception ex) {
        // The tests fail on their assertions.
      }
    });
    this.monitorThread.start();
  }

  private static void waitUntil(final java.util.function.BooleanSupplier condition) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
  }

  private void waitForChecks(final int checks) throws InterruptedException {
    waitUntil(() -> this.monitor.checks.get() >= checks);
  }

  private void waitForExpiredChecks(final int checks) throws InterruptedException {
    waitUntil(() -> this.monitor.expiredChecks.get() >= checks);
  }

  @Test
  void test_storedHostWithUnresolvableName_panicModeEndsThroughInitialEndpoint() throws Exception {
    this.initialEndpointReachesWriter();

    this.startMonitor(monitor -> { });

    waitUntil(() -> this.monitor.monitoringConnection.get() != null
        && this.storedTopology.get().getHosts().contains(this.writer));

    assertSame(this.connection, this.monitor.monitoringConnection.get(),
        "The monitor did not fall back to the initial endpoint while its only node monitor kept retrying a dead host");
    assertTrue(this.monitor.workersStarted.get() >= 1, "The node monitors were not started for the stored host");
    final List<HostSpec> hosts = this.storedTopology.get().getHosts();
    assertFalse(hosts.contains(this.staleHost), "The stale host is still the only stored topology");
    assertTrue(hosts.contains(this.writer));
  }

  @Test
  void test_nodeMonitorPublishesTopology_doesNotFallBackToInitialEndpoint() throws Exception {
    this.initialEndpointReachesWriter();

    this.startMonitor(monitor -> monitor.nodeThreadsLatestTopology.set(Collections.singletonList(this.staleHost)));

    this.waitForExpiredChecks(3);

    verify(this.pluginService, never()).forceConnect(any(HostSpec.class), any(Properties.class));
    assertEquals(1, this.monitor.workersStarted.get(), "The node monitors were restarted although one made progress");
    assertNull(this.monitor.monitoringConnection.get());
  }

  @Test
  void test_nodeMonitorFindsWriter_usesItInsteadOfInitialEndpoint() throws Exception {
    this.initialEndpointReachesWriter();

    this.startMonitor(monitor -> monitor.nodeThreadsWriterHostSpec.set(this.writer));

    verify(this.connectionHandler, timeout(WAIT_MS)).acceptConnections(any(), any(), any());

    verify(this.pluginService, never()).forceConnect(any(HostSpec.class), any(Properties.class));
    assertSame(this.writer, this.monitor.writerHostSpec.get());
  }

  @Test
  void test_initialEndpointUnreachable_nodeMonitorsAreRestartedAndMonitorKeepsRunning() throws Exception {
    when(this.pluginService.forceConnect(any(HostSpec.class), any(Properties.class)))
        .thenThrow(new SQLException("unreachable"));

    this.startMonitor(monitor -> { });

    waitUntil(() -> this.monitor.workersStarted.get() >= 3);

    assertTrue(
        this.monitor.workersStarted.get() >= 3, "The node monitors were not restarted after the failed fallback");
    assertTrue(this.monitor.workersStarted.get() <= 20, "The node monitors were restarted in a tight loop");
    assertTrue(this.monitorThread.isAlive(), "The monitor thread stopped");
    assertEquals(
        Collections.singletonList(this.staleHost),
        this.storedTopology.get().getHosts(),
        "A failed fallback must not change the stored topology");
  }

  @Test
  void test_noProgressTimeoutNotReached_nodeMonitorsKeepRunning() throws Exception {
    this.initialEndpointReachesWriter();

    this.startMonitor(monitor -> { }, 60_000);
    this.waitForChecks(3);

    verify(this.pluginService, never()).forceConnect(any(HostSpec.class), any(Properties.class));
    assertEquals(1, this.monitor.workersStarted.get());
  }

  @Test
  void test_hasNodeMonitorsMadeNoProgress_requiresNoTopologyNoFatalErrorAndExpiredTimeout() throws Exception {
    this.monitor = new TestMonitor(monitor -> { });
    this.monitor.workerReady = true;
    this.monitor.noProgressTimeoutMs = 0;
    this.monitor.nodeMonitorsStartNano = System.nanoTime() - TimeUnit.SECONDS.toNanos(1);

    assertTrue(this.monitor.hasNodeMonitorsMadeNoProgress());

    this.monitor.nodeThreadsLatestTopology.set(Collections.singletonList(this.writer));
    assertFalse(this.monitor.hasNodeMonitorsMadeNoProgress(), "A published topology is progress");
    this.monitor.nodeThreadsLatestTopology.set(null);
    assertTrue(this.monitor.hasNodeMonitorsMadeNoProgress());

    this.monitor.fatalError.set(new SQLException("fatal"));
    assertFalse(this.monitor.hasNodeMonitorsMadeNoProgress(), "A fatal error must not trigger repeated fallbacks");
    this.monitor.fatalError.set(null);
    assertTrue(this.monitor.hasNodeMonitorsMadeNoProgress());

    this.monitor.noProgressTimeoutMs = 60_000;
    assertFalse(this.monitor.hasNodeMonitorsMadeNoProgress(), "The timeout has not expired yet");
  }

  @FunctionalInterface
  private interface WorkerBehavior {
    void run(TestMonitor monitor);
  }

  private class TestMonitor extends ClusterTopologyMonitorImpl {
    final AtomicInteger workersStarted = new AtomicInteger();
    final AtomicInteger checks = new AtomicInteger();
    final AtomicInteger expiredChecks = new AtomicInteger();
    final WorkerBehavior workerBehavior;
    volatile boolean workerReady;
    volatile long noProgressTimeoutMs = NO_PROGRESS_TIMEOUT_MS;

    TestMonitor(final WorkerBehavior workerBehavior) {
      super(
          ClusterTopologyMonitorImplPanicModeTest.this.servicesContainer,
          ClusterTopologyMonitorImplPanicModeTest.this.topologyUtils,
          CLUSTER_ID,
          ClusterTopologyMonitorImplPanicModeTest.this.initialHost,
          new Properties(),
          ClusterTopologyMonitorImplPanicModeTest.this.initialHost,
          TimeUnit.MILLISECONDS.toNanos(20),
          TimeUnit.MILLISECONDS.toNanos(10));
      this.workerBehavior = workerBehavior;
    }

    @Override
    protected boolean hasNodeMonitorsMadeNoProgress() {
      final boolean result = super.hasNodeMonitorsMadeNoProgress();
      this.checks.incrementAndGet();
      if (System.nanoTime() - this.nodeMonitorsStartNano > this.getNodeMonitorsNoProgressTimeoutNano()) {
        this.expiredChecks.incrementAndGet();
      }
      return result;
    }

    @Override
    protected long getNodeMonitorsNoProgressTimeoutNano() {
      return this.workerReady ? TimeUnit.MILLISECONDS.toNanos(this.noProgressTimeoutMs) : Long.MAX_VALUE / 2;
    }

    @Override
    protected MonitoringConnectionHandler createConnectionHandler() {
      return ClusterTopologyMonitorImplPanicModeTest.this.connectionHandler;
    }

    @Override
    protected Runnable getNodeMonitoringWorker(
        final HostSpec hostSpec, final HostSpec writerHostSpec, final boolean someRegionsInaccessible) {
      return () -> {
        this.workersStarted.incrementAndGet();
        this.workerBehavior.run(this);
        this.workerReady = true;
        try {
          while (!this.nodeThreadsStop.get()) {
            TimeUnit.MILLISECONDS.sleep(10);
          }
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
        }
      };
    }
  }
}
