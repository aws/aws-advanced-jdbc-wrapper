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

package software.amazon.jdbc.plugin.bluegreen;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.AtomicConnection;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.util.FullServicesContainer;

/**
 * Tests how a monitor chooses the cluster it watches from the rows of the deployment status table.
 */
class BlueGreenStatusMonitorTest {

  private static final String PRODUCTION_CLUSTER = "app-db.cluster-abc123.us-east-2.rds.amazonaws.com";
  private static final String GREEN_CLUSTER = "app-db-green-x1y2z3.cluster-abc123.us-east-2.rds.amazonaws.com";
  private static final String PRODUCTION_IP = "10.0.0.1";
  private static final String GREEN_IP = "10.0.1.1";

  @Mock private FullServicesContainer mockServicesContainer;
  @Mock private PluginService mockPluginService;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockStatement;

  private AutoCloseable closeable;
  private Dialect mockDialect;
  private final HostSpec productionHostSpec =
      new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host(PRODUCTION_CLUSTER).port(3306).build();

  @BeforeEach
  void setUp() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
    mockDialect = mock(Dialect.class, withSettings().extraInterfaces(BlueGreenDialect.class));
    when(mockServicesContainer.getPluginService()).thenReturn(mockPluginService);
    when(mockPluginService.getDialect()).thenReturn(mockDialect);
    when(((BlueGreenDialect) mockDialect).isBlueGreenStatusAvailable(any())).thenReturn(true);
    when(((BlueGreenDialect) mockDialect).getBlueGreenStatusQuery()).thenReturn("SELECT 1");
    when(mockConnection.isClosed()).thenReturn(false);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockStatement);
  }

  @AfterEach
  void tearDown() throws Exception {
    closeable.close();
  }

  /** A monitor connected to the application's endpoint, which has not chosen its cluster yet. */
  private BlueGreenStatusMonitor newMonitor() {
    return this.newMonitor(new CountDownLatch(0), new CountDownLatch(0));
  }

  private BlueGreenStatusMonitor newMonitor(
      final CountDownLatch cleanupStarted,
      final CountDownLatch cleanupCompleted) {
    final Map<BlueGreenIntervalRate, Long> intervals = new EnumMap<>(BlueGreenIntervalRate.class);
    final BlueGreenStatusMonitor monitor = new BlueGreenStatusMonitor(
        BlueGreenRole.TARGET, "bgd-1", productionHostSpec, mockServicesContainer, new Properties(), intervals, null) {
      @Override
      protected Optional<String> getIpAddress(final String host) {
        return Optional.of(PRODUCTION_CLUSTER.equals(host) ? PRODUCTION_IP : GREEN_IP);
      }

      @Override
      protected void initHostListProvider() {
        // Not needed here: the tests read whether the cluster was chosen.
      }

      @Override
      protected void cleanConnection() {
        cleanupStarted.countDown();
        super.cleanConnection();
        cleanupCompleted.countDown();
      }
    };
    monitor.connection.set(mockConnection);
    monitor.connectionHostSpec.set(productionHostSpec);
    monitor.connectedIpAddress.set(PRODUCTION_IP);
    return monitor;
  }

  /** Makes the status table answer one TARGET row. */
  private void statusRow(final String status, final String endpoint) throws SQLException {
    final ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getString("version")).thenReturn("1.0");
    when(resultSet.getString("endpoint")).thenReturn(endpoint);
    when(resultSet.getInt("port")).thenReturn(3306);
    when(resultSet.getString("role")).thenReturn("BLUE_GREEN_DEPLOYMENT_TARGET");
    when(resultSet.getString("status")).thenReturn(status);
    when(mockStatement.executeQuery()).thenReturn(resultSet);
  }

  @ParameterizedTest
  @ValueSource(strings = {"SWITCHOVER_COMPLETED", "SWITCHOVER_IN_POST_PROCESSING"})
  void finishedRowAtTheConnectedEndpointDoesNotChooseTheCluster(final String status) throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    statusRow(status, PRODUCTION_CLUSTER);

    monitor.collectStatus();

    assertFalse(monitor.connectionHostSpecCorrect.get());
    assertTrue(monitor.panicMode.get());
    assertEquals(productionHostSpec, monitor.connectionHostSpec.get());
  }

  @Test
  void finishedRowAtAnotherEndpointDoesNotReconnectTheMonitor() throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    statusRow("SWITCHOVER_COMPLETED", GREEN_CLUSTER);

    monitor.collectStatus();

    assertFalse(monitor.connectionHostSpecCorrect.get());
    assertEquals(productionHostSpec, monitor.connectionHostSpec.get());
  }

  @Test
  void createdRowAtTheConnectedEndpointChoosesTheCluster() throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    statusRow("AVAILABLE", PRODUCTION_CLUSTER);

    monitor.collectStatus();

    assertTrue(monitor.connectionHostSpecCorrect.get());
    assertFalse(monitor.panicMode.get());
    assertEquals(productionHostSpec, monitor.connectionHostSpec.get());
  }

  @Test
  void createdRowAtAnotherEndpointReconnectsTheMonitor() throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    statusRow("AVAILABLE", GREEN_CLUSTER);

    monitor.collectStatus();

    assertTrue(monitor.connectionHostSpecCorrect.get());
    assertEquals(GREEN_CLUSTER, monitor.connectionHostSpec.get().getHost());
  }

  @Test
  void newDeploymentAfterAFinishedRowIsStillTargeted() throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    statusRow("SWITCHOVER_COMPLETED", PRODUCTION_CLUSTER);
    monitor.collectStatus();
    assertFalse(monitor.connectionHostSpecCorrect.get());

    // The next deployment is created: its green cluster is another endpoint, so the monitor moves to it
    monitor.connection.set(mockConnection);
    statusRow("AVAILABLE", GREEN_CLUSTER);
    monitor.collectStatus();

    assertTrue(monitor.connectionHostSpecCorrect.get());
    assertEquals(GREEN_CLUSTER, monitor.connectionHostSpec.get().getHost());
  }

  @Test
  void lateConnectionResultIsClosedDuringStop() throws Exception {
    final BlueGreenStatusMonitor monitor = newMonitor();
    final Connection lateConnection = mock(Connection.class);
    final CountDownLatch connectStarted = new CountDownLatch(1);
    final CountDownLatch blockedConnect = new CountDownLatch(1);
    monitor.connection.set(null);
    when(mockPluginService.forceConnect(any(), any())).thenAnswer(invocation -> {
      connectStarted.countDown();
      try {
        blockedConnect.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException ex) {
        // Emulate a JDBC driver that completes its connection attempt despite cancellation.
      }
      return lateConnection;
    });

    monitor.openConnection();
    assertTrue(connectStarted.await(5, TimeUnit.SECONDS));
    monitor.stop();

    verify(lateConnection).close();
    assertTrue(monitor.executorService.isShutdown());
    assertTrue(monitor.openConnectionExecutorService.isShutdown());
  }

  @Test
  void terminalCleanupSerializesWithConnectionInstallation() throws Exception {
    final CountDownLatch cleanupStarted = new CountDownLatch(1);
    final CountDownLatch cleanupCompleted = new CountDownLatch(1);
    final CountDownLatch installStarted = new CountDownLatch(1);
    final CountDownLatch allowInstall = new CountDownLatch(1);
    final BlueGreenStatusMonitor monitor = newMonitor(cleanupStarted, cleanupCompleted);
    final Connection lateConnection = mock(Connection.class);

    monitor.connection.clean();
    monitor.connection = new AtomicConnection(monitor) {
      @Override
      public void set(final @Nullable Connection connection) {
        installStarted.countDown();
        try {
          if (!allowInstall.await(5, TimeUnit.SECONDS)) {
            throw new AssertionError("Timed out waiting to finish the test connection installation.");
          }
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new AssertionError(ex);
        }
        super.set(connection);
      }
    };

    final FutureTask<Boolean> installResult =
        new FutureTask<>(() -> monitor.installConnection(lateConnection));
    final Thread installThread = new Thread(installResult, "bg-monitor-install-test");
    installThread.setDaemon(true);
    installThread.start();

    final FutureTask<Void> cleanupResult = new FutureTask<>(() -> {
      monitor.awaitStop(System.nanoTime() + TimeUnit.SECONDS.toNanos(5));
      return null;
    });
    final Thread cleanupThread = new Thread(cleanupResult, "bg-monitor-cleanup-test");
    cleanupThread.setDaemon(true);

    try {
      assertTrue(installStarted.await(5, TimeUnit.SECONDS));
      assertTrue(monitor.connectionLifecycleLock.isLocked());
      monitor.requestStop();
      cleanupThread.start();
      assertTrue(cleanupStarted.await(5, TimeUnit.SECONDS));
      assertEquals(1, cleanupCompleted.getCount());
    } finally {
      allowInstall.countDown();
    }

    assertFalse(installResult.get(5, TimeUnit.SECONDS));
    cleanupResult.get(5, TimeUnit.SECONDS);
    verify(lateConnection).close();
    assertNull(monitor.connection.get());
  }

  @Test
  void stopFromMonitoringThreadDoesNotWaitForItself() throws Exception {
    final BlueGreenStatusMonitor monitor = newMonitor();
    final Future<Boolean> stopCompleted = monitor.executorService.submit(() -> {
      monitor.monitoringThread = Thread.currentThread();
      monitor.stop();
      return true;
    });
    monitor.executorService.shutdown();

    assertTrue(stopCompleted.get(1, TimeUnit.SECONDS));

    monitor.monitoringThread = null;
    monitor.awaitStop(System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
    assertTrue(monitor.executorService.isTerminated());
  }

  @Test
  void stoppedMonitorCannotResume() {
    final BlueGreenStatusMonitor monitor = newMonitor();
    try {
      assertThrows(IllegalArgumentException.class, () -> monitor.setStop(false));
    } finally {
      monitor.stop();
    }
  }

  @Test
  void parallelConnectionThreadsAreDaemonThreads() throws SQLException {
    final BlueGreenStatusMonitor monitor = newMonitor();
    final AtomicBoolean daemonThread = new AtomicBoolean(false);
    final Connection ipConnection = mock(Connection.class);
    @Nullable Connection winner = null;
    monitor.connection.set(null);
    monitor.startIpAddressesByHostMap.put(PRODUCTION_CLUSTER, Optional.of(PRODUCTION_IP));
    PropertyDefinition.CONNECT_TIMEOUT.set(monitor.props, "1000");
    try {
      when(mockPluginService.forceConnect(any(), any())).thenAnswer(invocation -> {
        daemonThread.set(Thread.currentThread().isDaemon());
        return ipConnection;
      });

      winner = monitor.tryConnectToAllInstances(productionHostSpec);

      assertTrue(daemonThread.get());
      assertSame(ipConnection, winner);
      verify(ipConnection, never()).close();
    } finally {
      if (winner != null) {
        winner.close();
      }
      monitor.stop();
    }
  }

  @Test
  void parallelConnectionFinishingAfterTimeoutIsClosed() throws Exception {
    final BlueGreenStatusMonitor monitor = newMonitor();
    final Connection lateConnection = mock(Connection.class);
    final CountDownLatch connectStarted = new CountDownLatch(1);
    final CountDownLatch blockedConnect = new CountDownLatch(1);
    monitor.connection.set(null);
    monitor.startIpAddressesByHostMap.put(PRODUCTION_CLUSTER, Optional.of(PRODUCTION_IP));
    PropertyDefinition.CONNECT_TIMEOUT.set(monitor.props, "10");
    when(mockPluginService.forceConnect(any(), any())).thenAnswer(invocation -> {
      connectStarted.countDown();
      try {
        blockedConnect.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException ex) {
        // Emulate a JDBC driver that completes its connection attempt despite cancellation.
      }
      return lateConnection;
    });

    final FutureTask<@Nullable Connection> result =
        new FutureTask<>(() -> monitor.tryConnectToAllInstances(productionHostSpec));
    final Thread attemptThread = new Thread(result, "bg-parallel-connect-timeout-test");
    attemptThread.setDaemon(true);
    try {
      attemptThread.start();
      assertTrue(connectStarted.await(5, TimeUnit.SECONDS));

      assertNull(result.get(5, TimeUnit.SECONDS));
      verify(lateConnection, timeout(5000)).close();
    } finally {
      blockedConnect.countDown();
      monitor.stop();
    }
  }

  /**
   * A monitor loop that is still running when the application's main thread returns must not keep
   * the JVM alive, so its threads have to be daemon threads like every other wrapper thread.
   */
  @Test
  void monitorThreadsAreDaemonThreads() throws Exception {
    final BlueGreenStatusMonitor monitor = newMonitor();
    try {
      final Future<Boolean> loopThreadIsDaemon =
          monitor.executorService.submit(() -> Thread.currentThread().isDaemon());
      final Future<Boolean> openConnectionThreadIsDaemon =
          monitor.openConnectionExecutorService.submit(() -> Thread.currentThread().isDaemon());
      assertTrue(loopThreadIsDaemon.get(5, TimeUnit.SECONDS));
      assertTrue(openConnectionThreadIsDaemon.get(5, TimeUnit.SECONDS));
    } finally {
      monitor.stop();
    }
    assertTrue(monitor.executorService.isShutdown());
    assertTrue(monitor.openConnectionExecutorService.isShutdown());
  }
}
