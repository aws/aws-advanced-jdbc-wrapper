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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mchange.v2.c3p0.DataSources;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Field;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import software.amazon.jdbc.ConnectionPlugin;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginManagerService;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.RdsMysqlDialect;
import software.amazon.jdbc.dialect.RdsPgDialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.plugin.OpenedConnectionTracker.BlueGreenRoutingUpdate;
import software.amazon.jdbc.plugin.bluegreen.routing.BaseExecuteRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SubstituteConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SuspendConnectRouting;
import software.amazon.jdbc.plugin.readwritesplitting.ReadWriteSplittingPlugin;
import software.amazon.jdbc.targetdriverdialect.PgTargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.ResourceLock;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.wrapper.CallableStatementWrapper;
import software.amazon.jdbc.wrapper.ConnectionWrapper;

class BlueGreenTransactionGraceTest {

  private final PluginService service = mock(PluginService.class);
  private final FullServicesContainer services = mock(FullServicesContainer.class);
  private final StorageService storage = mock(StorageService.class);
  private final Connection connection = mockConnection();
  private final Dialect dialect = mock(Dialect.class);
  private final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
      .host("blue.example.com").hostId("instance-1").build();
  private final AtomicBoolean transactionActive = new AtomicBoolean(true);
  private BlueGreenConnectionPlugin plugin;
  private OpenedConnectionTracker tracker;

  @BeforeEach
  void setUp() throws SQLException {
    final HostListProvider hostListProvider = mock(HostListProvider.class);
    when(hostListProvider.getClusterId()).thenReturn("cluster");
    when(service.getHostListProvider()).thenReturn(hostListProvider);
    when(service.getCurrentHostSpec()).thenReturn(host);
    when(service.getCurrentConnection()).thenReturn(connection);
    when(service.getDialect()).thenReturn(dialect);
    when(dialect.getHostId(any(Connection.class))).thenReturn(Pair.create("instance-1", "blue"));
    when(service.getAllHosts()).thenReturn(Collections.singletonList(host));
    when(service.isInTransaction()).thenAnswer(invocation -> transactionActive.get());
    when(service.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    when(service.getTelemetryFactory()).thenReturn(mock(TelemetryFactory.class));
    when(services.getPluginService()).thenReturn(service);
    when(services.getStorageService()).thenReturn(storage);

    final Map<String, BlueGreenRole> roles = new HashMap<>();
    roles.put(host.getHost(), BlueGreenRole.SOURCE);
    final BlueGreenStatus status = new BlueGreenStatus("1", BlueGreenPhase.IN_PROGRESS,
        Collections.emptyList(), Collections.singletonList(new HoldRouting()), roles, Collections.emptyMap());
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(status);
    final Properties pluginProps = new Properties();
    pluginProps.setProperty("bgDropBlueConnectionsGraceMs", "2000");
    plugin = new BlueGreenConnectionPlugin(services, pluginProps,
        (container, props, bgdId, clusterId) -> mock(BlueGreenStatusProvider.class));
    tracker = OpenedConnectionTracker.forBlueGreen(service);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> connection);
  }

  @AfterEach
  void tearDown() {
    BlueGreenConnectionPlugin.provider.clear();
    OpenedConnectionTracker.releaseResources();
  }

  @Test
  void capturedTransactionAndIdleWorkKeepTheirDeadlineAfterPostAndReset() throws Exception {
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 1200, Collections.singletonList(host));
    final Map<String, BlueGreenRole> roles = new HashMap<>();
    roles.put(host.getHost(), BlueGreenRole.SOURCE);
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(new BlueGreenStatus(
        "1", BlueGreenPhase.POST, Collections.emptyList(), Collections.emptyList(), roles, Collections.emptyMap()));
    assertEquals("committed", execute("Connection.commit", () -> {
      transactionActive.set(false);
      return "committed";
    }));

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final CountDownLatch started = new CountDownLatch(1);
      final Future<String> idleCall = executor.submit(() -> {
        started.countDown();
        return execute("Statement.execute", () -> {
          assertEquals(0, aborted.getCount());
          return "downstream";
        });
      });
      assertTrue(started.await(2, TimeUnit.SECONDS));
      when(storage.get(BlueGreenStatus.class, "1")).thenReturn(null);
      Thread.sleep(100);
      assertFalse(idleCall.isDone());
      assertEquals("downstream", idleCall.get(5, TimeUnit.SECONDS));
      verify(connection, times(1)).abort(any());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void lateTopologyUsesOriginalCandidatesAndDuplicateDetectionKeepsFirstDeadline() throws Exception {
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 1000, Collections.emptyList());
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(new BlueGreenStatus("1", BlueGreenPhase.POST));
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
        Collections.emptyList(), () -> { });
    final Connection green = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> green);
    tracker.startBlueGreenGrace("1", 5000, Collections.singletonList(host));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(connection, "1"));
    assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(green, "1"));
    assertTrue(aborted.await(3, TimeUnit.SECONDS));
    verify(connection, times(1)).abort(any());
    verify(green, never()).abort(any());
  }

  @Test
  void topologyFoundAfterDeadlineAbortsOnlyOriginalCandidatesImmediately() throws Exception {
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 100, Collections.emptyList());
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(new BlueGreenStatus("1", BlueGreenPhase.POST));
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
        Collections.emptyList(), () -> { });
    final Connection green = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> green);
    Thread.sleep(200);
    tracker.addBlueGreenHosts("1", Collections.singletonList(host));
    assertTrue(aborted.await(3, TimeUnit.SECONDS));
    verify(green, never()).abort(any());
  }

  @Test
  void idleCallTimesOutIfTheDriverDoesNotFinishAbort() throws Exception {
    plugin.props.setProperty("bgConnectTimeoutMs", "100");
    transactionActive.set(false);
    final CountDownLatch abortStarted = new CountDownLatch(1);
    final CountDownLatch releaseAbort = new CountDownLatch(1);
    doAnswer(invocation -> {
      abortStarted.countDown();
      releaseAbort.await(5, TimeUnit.SECONDS);
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 100, Collections.singletonList(host));
    try {
      assertTrue(abortStarted.await(2, TimeUnit.SECONDS));
      assertThrows(SQLTimeoutException.class, () -> execute("Statement.execute", () -> "unexpected"));
    } finally {
      releaseAbort.countDown();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void idleCallableBatchWaitsForCleanupThroughTheWrapper(final boolean fetchEntireResultSet) throws Exception {
    final Properties props = new Properties();
    props.setProperty("wrapperPlugins", "bg");
    props.setProperty("wrapperAssumeFetchEntireResultSet", Boolean.toString(fetchEntireResultSet));
    props.setProperty("bgConnectTimeoutMs", "100");
    props.setProperty("bgDropBlueConnectionsGraceMs", "100");
    when(services.getPluginManagerService()).thenReturn(mock(PluginManagerService.class));
    final ConnectionPluginManager manager = new ConnectionPluginManager(
        props, service.getTelemetryFactory(), mock(ConnectionProvider.class), null);
    manager.initPlugins(services, null);
    BlueGreenConnectionPlugin.provider.put("1", mock(BlueGreenStatusProvider.class));
    final ConnectionWrapper wrapper = mock(ConnectionWrapper.class);
    when(wrapper.getCurrentConnection()).thenReturn(connection);
    when(wrapper.getServicesContainer()).thenReturn(services);
    final CallableStatement statement = mock(CallableStatement.class);
    final CallableStatementWrapper callable = new CallableStatementWrapper(statement, wrapper, manager);

    transactionActive.set(false);
    final CountDownLatch release = new CountDownLatch(1);
    doAnswer(invocation -> {
      release.await(5, TimeUnit.SECONDS);
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 100, Collections.singletonList(host));
    try {
      assertThrows(SQLTimeoutException.class, callable::executeBatch);
      verify(statement, never()).executeBatch();
    } finally {
      release.countDown();
    }
  }

  @Test
  void slowAbortDoesNotDelayCleanupOfOtherCapturedConnections() throws Exception {
    final Connection other = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> other);
    final CountDownLatch slowStarted = new CountDownLatch(1);
    final CountDownLatch releaseSlow = new CountDownLatch(1);
    final CountDownLatch otherAborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      slowStarted.countDown();
      releaseSlow.await(5, TimeUnit.SECONDS);
      return null;
    }).when(connection).abort(any());
    doAnswer(invocation -> {
      otherAborted.countDown();
      return null;
    }).when(other).abort(any());
    when(service.getCurrentConnection()).thenReturn(other);
    transactionActive.set(false);
    tracker.startBlueGreenGrace("1", 100, Collections.singletonList(host));
    try {
      assertTrue(slowStarted.await(3, TimeUnit.SECONDS));
      assertTrue(otherAborted.await(3, TimeUnit.SECONDS));
      assertEquals("downstream", execute("Statement.execute", () -> "downstream"));
    } finally {
      releaseSlow.countDown();
    }
  }

  @Test
  void expiredIdleCallReachesFailoverWithClosedConnection() throws Exception {
    final AtomicBoolean closed = new AtomicBoolean();
    final AtomicBoolean failoverInvoked = new AtomicBoolean();
    when(connection.isClosed()).thenAnswer(invocation -> closed.get());
    doAnswer(invocation -> {
      closed.set(true);
      return null;
    }).when(connection).abort(any());
    final software.amazon.jdbc.plugin.failover2.FailoverConnectionPlugin failover =
        new software.amazon.jdbc.plugin.failover2.FailoverConnectionPlugin(services, new Properties()) {
          @Override
          protected void pickNewConnection() {
            failoverInvoked.set(true);
          }
        };
    transactionActive.set(false);
    tracker.startBlueGreenGrace("1", 150, Collections.singletonList(host));
    final String result = plugin.execute(String.class, SQLException.class, connection, "Statement.execute",
        () -> failover.execute(String.class, SQLException.class, connection, "Statement.execute",
            () -> "downstream", null), null);
    assertEquals("downstream", result);
    assertTrue(failoverInvoked.get());
  }

  @Test
  void failedAbortDoesNotRunIdleWorkOnTheOldConnection() throws Exception {
    transactionActive.set(false);
    doThrow(new SQLException("abort failed")).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 100, Collections.singletonList(host));
    final AtomicBoolean executed = new AtomicBoolean();
    final SQLException error = assertThrows(SQLException.class, () -> execute("Statement.execute", () -> {
      executed.set(true);
      return "unexpected";
    }));
    assertEquals("08006", error.getSQLState());
    assertFalse(executed.get());
  }

  @Test
  void successfulEvictionPreventsAuroraFromAbortingTheConnectionAgain() throws Exception {
    final OpenedConnectionTracker aurora = new OpenedConnectionTracker(service);
    final Connection marker = mockConnection();
    final CountDownLatch evicted = new CountDownLatch(1);
    final CountDownLatch auroraFinished = new CountDownLatch(1);
    aurora.populateOpenedConnectionQueue(host, connection);
    aurora.populateOpenedConnectionQueue(host, marker);
    doThrow(new SQLException("abort failed")).when(connection).abort(any());
    when(service.evictConnection(connection)).thenAnswer(invocation -> {
      evicted.countDown();
      return true;
    });
    doAnswer(invocation -> {
      auroraFinished.countDown();
      return null;
    }).when(marker).abort(any());
    tracker.startBlueGreenGrace("1", 100, Collections.singletonList(host));
    assertTrue(evicted.await(3, TimeUnit.SECONDS));
    aurora.invalidateAllConnections(host);
    assertTrue(auroraFinished.await(3, TimeUnit.SECONDS));
    verify(connection, times(1)).abort(any());
  }

  @Test
  void pooledReturnDoesNotReuseConnectionWhenRetirementFails() throws Exception {
    final Connection pooled = mockConnection();
    when(service.isPooledConnection()).thenReturn(true);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> pooled);
    when(service.getCurrentConnection()).thenReturn(pooled);
    when(service.isPooledConnection()).thenReturn(null);
    doThrow(new SQLException("abort failed")).doNothing().when(pooled).abort(any());
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    final AtomicBoolean returned = new AtomicBoolean();
    assertThrows(SQLException.class, () -> execute("Connection.close", () -> {
      returned.set(true);
      return "closed";
    }));
    assertFalse(returned.get());
    assertEquals("closed", execute("Connection.close", () -> {
      returned.set(true);
      return "closed";
    }));
    assertTrue(returned.get());
    verify(pooled, times(2)).abort(any());
  }

  @Test
  void activeTransactionCanRunMultipleCallsAndCommitDuringGrace() throws Exception {
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    tracker.scheduleInvalidation(Collections.singletonList(host), 500, "1");
    Thread.sleep(200);
    assertEquals("executed", execute("Statement.execute", () -> "executed"));
    assertEquals("executed", execute("PreparedStatement.executeUpdate", () -> "executed"));
    assertEquals("committed", execute("Connection.commit", () -> {
      transactionActive.set(false);
      return "committed";
    }));
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
  }

  @Test
  void postPhaseKeepsScheduledCleanupAndExcludesNewConnections() throws Exception {
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.scheduleInvalidation(Collections.singletonList(host), 500, "1");
    Thread.sleep(200);
    final Map<String, BlueGreenRole> roles = new HashMap<>();
    roles.put(host.getHost(), BlueGreenRole.SOURCE);
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(new BlueGreenStatus(
        "1", BlueGreenPhase.POST, Collections.emptyList(), Collections.emptyList(), roles, Collections.emptyMap()));

    assertEquals("committed", execute("Connection.commit", () -> "committed"));
    final Connection green = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> green);
    assertTrue(aborted.await(5, TimeUnit.SECONDS));
    verify(connection, times(1)).abort(any());
    verify(green, never()).abort(any());
  }

  @Test
  void idleAndNewConnectionsDoNotBypassRouting() throws Exception {
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");
    transactionActive.set(false);
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    transactionActive.set(true);
    final Connection green = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> green);
    when(service.getCurrentConnection()).thenReturn(green);
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    when(service.getCurrentConnection()).thenReturn(connection);
  }

  @Test
  void closedConnectionDoesNotBypassRouting() throws Exception {
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");

    execute("Connection.close", () -> "closed");
    assertEquals("held", execute("Connection.commit", () -> "unexpected"));
  }

  @Test
  void releasingPluginResourcesRemovesTrackedConnections() throws Exception {
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");
    plugin.releaseResources();
    assertEquals("held", execute("Connection.commit", () -> "unexpected"));
  }

  @Test
  void activeXaBranchCanContinueDuringGrace() throws Exception {
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");
    transactionActive.set(false);
    when(service.isXaTransactionActive()).thenReturn(true);
    assertEquals("executed", execute("Statement.execute", () -> "executed"));
  }

  @Test
  void pooledConnectionIsTrackedForTransactionGrace() throws Exception {
    final Connection pooled = mockConnection();
    when(service.isPooledConnection()).thenReturn(true);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> pooled);
    when(service.getCurrentConnection()).thenReturn(pooled);
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");

    assertEquals("executed", execute("Connection.commit", () -> "executed"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void switchoverDuringIdentificationRetiresBlueAndReroutesAfterPublication(final boolean force) throws Exception {
    final Connection blue = mockConnection();
    final Connection green = mockConnection();
    final CountDownLatch retired = new CountDownLatch(1);
    final AtomicInteger opens = new AtomicInteger();
    final AtomicReference<BlueGreenStatus> status = new AtomicReference<>();
    when(storage.get(BlueGreenStatus.class, "1")).thenAnswer(invocation -> status.get());
    when(service.isPooledConnection()).thenReturn(true);
    when(dialect.getHostId(blue)).thenAnswer(invocation -> {
      tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
      return Pair.create("instance-1", "blue");
    });
    when(service.evictConnection(blue)).thenAnswer(invocation -> {
      retired.countDown();
      return true;
    });
    when(dialect.getHostId(green)).thenReturn(Pair.create("instance-2", "green"));
    final HostSpec target = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("green.example.com").build();
    when(service.connect(target, plugin.props, plugin)).thenReturn(green);
    when(service.forceConnect(target, plugin.props, plugin)).thenReturn(green);
    final JdbcCallable<Connection, SQLException> open = () -> {
      assertEquals(1, opens.incrementAndGet());
      return blue;
    };
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<Connection> result = executor.submit(() -> force
          ? plugin.forceConnect("jdbc:postgresql:", host, plugin.props, false, open)
          : plugin.connect("jdbc:postgresql:", host, plugin.props, true, open));
      assertTrue(retired.await(5, TimeUnit.SECONDS));
      assertEquals(1, opens.get());
      assertFalse(result.isDone());
      final BlueGreenStatus inProgress = new BlueGreenStatus("1", BlueGreenPhase.IN_PROGRESS,
          Collections.singletonList(new SuspendConnectRouting(null, BlueGreenRole.SOURCE, "1")),
          Collections.emptyList(), Collections.singletonMap(host.getHost(), BlueGreenRole.SOURCE),
          Collections.emptyMap());
      final CountDownLatch readInProgress = new CountDownLatch(1);
      when(storage.get(BlueGreenStatus.class, "1")).thenAnswer(invocation -> {
        final BlueGreenStatus current = status.get();
        if (current == inProgress) {
          readInProgress.countDown();
        }
        return current;
      });
      status.set(inProgress);
      OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
          Collections.emptyList(), () -> { });
      assertTrue(readInProgress.await(5, TimeUnit.SECONDS));
      assertEquals(1, opens.get());
      status.set(new BlueGreenStatus("1", BlueGreenPhase.POST,
          Collections.singletonList(new SubstituteConnectRouting(null, BlueGreenRole.SOURCE, target, null, null)),
          Collections.emptyList(), Collections.singletonMap(host.getHost(), BlueGreenRole.SOURCE),
          Collections.emptyMap()));
      assertSame(green, result.get(5, TimeUnit.SECONDS));
      if (force) {
        verify(service).forceConnect(target, plugin.props, plugin);
      } else {
        verify(service).connect(target, plugin.props, plugin);
      }
      verify(blue).abort(any());
      verify(service).evictConnection(blue);
      verify(green, never()).abort(any());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void switchoverDuringConnectKeepsIdentifiedGreenOnSharedEndpoint() throws Exception {
    final Connection green = mockConnection();
    when(dialect.getHostId(green)).thenReturn(Pair.create("green-instance", "green"));
    assertSame(green, plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
      tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(
          new HostSpecBuilder(host.getHostAvailabilityStrategy()).copyFrom(host).hostId("green-instance").build()));
      return green;
    }));
    assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(green, "1"));
    verify(green, never()).abort(any());
  }

  @Test
  void unresolvedOverlapTimesOutWithoutOpeningAnotherConnection() throws Exception {
    final Connection unknown = mockConnection();
    final AtomicInteger opens = new AtomicInteger();
    plugin.props.setProperty("bgConnectTimeoutMs", "25");
    when(dialect.getHostId(unknown)).thenAnswer(invocation -> {
      TimeUnit.MILLISECONDS.sleep(50);
      return null;
    });
    assertThrows(SQLTimeoutException.class, () -> plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
      opens.incrementAndGet();
      tracker.startBlueGreenGrace("1", 2000, Collections.emptyList());
      OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
          Collections.emptyList(), () -> { });
      return unknown;
    }));
    assertEquals(1, opens.get());
    verify(unknown).abort(any());
  }

  @Test
  void nestedConnectAndRetryUseTheOriginalDeadline() throws Exception {
    final Connection blue = mockConnection();
    final Connection green = mockConnection();
    final AtomicReference<Long> firstDeadline = new AtomicReference<>();
    when(dialect.getHostId(green)).thenReturn(Pair.create("instance-2", "green"));
    final AtomicReference<BlueGreenStatus> status = new AtomicReference<>();
    when(storage.get(BlueGreenStatus.class, "1")).thenAnswer(invocation -> status.get());
    final Connection result = plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
      final Long deadline = plugin.getConnectDeadlineNano();
      assertNotNull(deadline);
      if (firstDeadline.compareAndSet(null, deadline)) {
        tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
        status.set(new BlueGreenStatus("1", BlueGreenPhase.POST));
        OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
            Collections.emptyList(), () -> { });
        return blue;
      }
      assertEquals(firstDeadline.get(), deadline);
      return plugin.forceConnect("jdbc:postgresql:", host, plugin.props, false, () -> {
        assertEquals(firstDeadline.get(), plugin.getConnectDeadlineNano());
        return green;
      });
    });
    assertSame(green, result);
    assertNull(plugin.getConnectDeadlineNano());
  }

  @Test
  void failedRetirementOfOverlappingPoolLeaseStopsTheRetry() throws Exception {
    final Connection blue = mockConnection();
    final AtomicInteger opens = new AtomicInteger();
    when(service.isPooledConnection()).thenReturn(true);
    doThrow(new SQLException("abort failed")).when(blue).abort(any());
    final SQLException failure = assertThrows(SQLException.class, () ->
        plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
          opens.incrementAndGet();
          tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
          return blue;
        }));
    assertEquals("08006", failure.getSQLState());
    assertNull(plugin.getConnectDeadlineNano());
    assertEquals(1, opens.get());
    verify(service).evictConnection(blue);
    verify(blue, never()).close();
  }

  @Test
  void unpublishedSourceMemberFinishingDuringSwitchoverIsRetried() throws Exception {
    final Connection blue = mockConnection();
    final Connection green = mockConnection();
    final HostSpec target = new HostSpecBuilder(host.getHostAvailabilityStrategy())
        .copyFrom(host).hostId("green-id").build();
    when(dialect.getHostId(blue)).thenReturn(Pair.create("missing-blue-member", "blue"));
    when(dialect.getHostId(green)).thenReturn(Pair.create("green-id", "green"));
    final AtomicInteger opens = new AtomicInteger();

    assertSame(green, plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
      if (opens.incrementAndGet() == 1) {
        tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(target));
        publishPost(false);
        return blue;
      }
      return green;
    }));
    assertEquals(2, opens.get());
    verify(blue).abort(any());
  }

  @Test
  void unidentifiedIdleConnectionIsAbortedAtExpiryWithoutTopologyOrAnotherJdbcCall() throws Exception {
    final Connection unknown = mockConnection();
    final CountDownLatch retired = new CountDownLatch(1);
    when(dialect.getHostId(unknown)).thenReturn(null);
    doAnswer(invocation -> {
      retired.countDown();
      return null;
    }).when(unknown).abort(any());
    plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> unknown);

    tracker.startBlueGreenGrace("1", 20, Collections.emptyList());

    assertTrue(retired.await(5, TimeUnit.SECONDS));
    verify(unknown, times(1)).abort(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unmappedAliasKeepsItsRegularConnectDuringPublishedSwitchover(final boolean force) throws Exception {
    final HostSpec alias = new HostSpecBuilder(host.getHostAvailabilityStrategy()).host("orders.internal").build();
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
        Collections.emptyList(), () -> { });
    plugin.props.setProperty("bgConnectTimeoutMs", "30");
    final Connection aliasConnection = mockConnection();
    assertSame(aliasConnection, force
        ? plugin.forceConnect("jdbc:postgresql:", alias, plugin.props, false, () -> aliasConnection)
        : plugin.connect("jdbc:postgresql:", alias, plugin.props, false, () -> aliasConnection));
  }

  @Test
  void promotionWithKnownTargetRetriesAnUnlistedBlueAndAnUnidentifiedConnection() throws Exception {
    final Connection unlisted = mockConnection();
    final Connection unknown = mockConnection();
    final Connection green = mockConnection();
    when(dialect.getHostId(unlisted)).thenReturn(Pair.create("unlisted-blue", "blue"));
    when(dialect.getHostId(unknown)).thenReturn(null);
    when(dialect.getHostId(green)).thenReturn(Pair.create("green-id", "green"));
    final HostSpec target = new HostSpecBuilder(host.getHostAvailabilityStrategy())
        .copyFrom(host).hostId("green-id").build();
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(target));
    publishPost(true);
    final Iterator<Connection> attempts = Arrays.asList(unlisted, unknown, green).iterator();

    assertSame(green, plugin.connect("jdbc:postgresql:", host, plugin.props, false, attempts::next));
    verify(unlisted).abort(any());
    verify(unknown).abort(any());
    verify(green, never()).abort(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void promotionIdentifiesTheConnectedRdsInstanceWithoutTheDeploymentView(final boolean postgres) throws Exception {
    final BlueGreenDialect rds = postgres ? new RdsPgDialect() : new RdsMysqlDialect();
    when(service.getDialect()).thenReturn((Dialect) rds);
    final Connection blue = mockConnection();
    final Connection green = mockConnection();
    final Statement statement = mock(Statement.class);
    final ResultSet rows = mock(ResultSet.class);
    when(blue.createStatement()).thenReturn(statement);
    when(green.createStatement()).thenReturn(statement);
    final String sql = postgres ? "SELECT rds_tools.dbi_resource_id()" : "SELECT @@server_uuid";
    when(statement.executeQuery(sql)).thenReturn(rows);
    when(rows.next()).thenReturn(true);
    when(rows.getString(1)).thenReturn("instance-1", "green-id");
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    publishPost(true);
    final Iterator<Connection> attempts = Arrays.asList(blue, green).iterator();

    assertSame(green, plugin.connect("jdbc:postgresql:", host, plugin.props, false, attempts::next));
    verify(blue).abort(any());
    verify(statement, times(2)).executeQuery(sql);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timeoutRetriesKnownBlueWithoutRequiringTheReplacementToMatchTheTargetList(final boolean force)
      throws Exception {
    final Connection stale = mockConnection();
    final Connection replacement = mockConnection();
    when(dialect.getHostId(replacement)).thenReturn(Pair.create("replacement-id", "replacement"));
    final HostSpec target = new HostSpecBuilder(host.getHostAvailabilityStrategy())
        .copyFrom(host).hostId("green-id").build();
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(target));
    final BlueGreenStatus timedOut = new BlueGreenStatus("1", BlueGreenPhase.COMPLETED);
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.BLOCK_KNOWN_SOURCE,
        Collections.emptyList(),
        () -> when(storage.get(BlueGreenStatus.class, "1")).thenReturn(timedOut));
    OpenedConnectionTracker.blueGreenMonitoringReset("1");
    final Iterator<Connection> attempts = Arrays.asList(stale, replacement).iterator();

    final Connection actual = force ? plugin.forceConnect("jdbc:postgresql:", host, plugin.props, false, attempts::next)
        : plugin.connect("jdbc:postgresql:", host, plugin.props, false, attempts::next);
    assertSame(replacement, actual);
    verify(stale).abort(any());
    verify(replacement, never()).abort(any());
  }

  @Test
  void confirmedPromotionRejectsOldPhysicalSourceUntilRollback() throws Exception {
    final Connection stale = mockConnection();
    final Connection promoted = mockConnection();
    when(dialect.getHostId(promoted)).thenReturn(Pair.create("green-id", "green"));
    final HostSpec oldTarget = new HostSpecBuilder(host.getHostAvailabilityStrategy())
        .copyFrom(host).hostId("original-green-id").build();
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(oldTarget));
    publishPost(true);
    // The replacement writer after a monitor reset can have a different physical ID.
    OpenedConnectionTracker.blueGreenMonitoringReset("1");
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
        Collections.singletonList(host.getHostId()), () -> { });
    final AtomicInteger opens = new AtomicInteger();
    assertSame(promoted, plugin.connect("jdbc:postgresql:", host, plugin.props, false,
        () -> opens.incrementAndGet() == 1 ? stale : promoted));
    verify(stale).abort(any());
    assertEquals(2, opens.get());

    final BlueGreenStatus rolledBack = new BlueGreenStatus("1", BlueGreenPhase.CREATED);
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.BLOCK_KNOWN_SOURCE,
        Collections.emptyList(), () -> { });
    OpenedConnectionTracker.blueGreenMonitoringReset("1");
    OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
        Collections.singletonList(host.getHostId()),
        () -> when(storage.get(BlueGreenStatus.class, "1")).thenReturn(rolledBack));
    final Connection originalSource = mockConnection();
    assertSame(originalSource, plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> originalSource));
    verify(originalSource, never()).abort(any());
  }

  private void publishPost(final boolean promotedWithStableIds) {
    final BlueGreenRoutingUpdate update =
        promotedWithStableIds ? BlueGreenRoutingUpdate.PROMOTED : BlueGreenRoutingUpdate.ROUTING_ONLY;
    OpenedConnectionTracker.publishBlueGreenRouting("1", update, Collections.emptyList(),
        () -> when(storage.get(BlueGreenStatus.class, "1")).thenReturn(new BlueGreenStatus("1", BlueGreenPhase.POST)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void ordinaryJdbcExecutionDoesNotWaitForTheTrackerLock(final boolean enableGrace) throws Exception {
    final BlueGreenConnectionPlugin underTest = enableGrace ? plugin : new BlueGreenConnectionPlugin(
        services, new Properties(), (container, props, bgdId, clusterId) -> mock(BlueGreenStatusProvider.class));
    when(storage.get(BlueGreenStatus.class, "1")).thenReturn(null);
    final Field trackerLock = OpenedConnectionTracker.class.getDeclaredField("lock");
    trackerLock.setAccessible(true);
    final ResourceLock lock = (ResourceLock) trackerLock.get(null);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try (ResourceLock ignored = lock.obtain()) {
      assertEquals("executed", executor.submit(() -> underTest.execute(String.class, SQLException.class,
          connection, "Statement.execute", () -> "executed", null)).get(2, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void conflictingPhysicalIdsFollowPublishedRoutingAfterPromotion() throws Exception {
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host), Collections.singletonList(host));
    publishPost(true);
    final Connection replacement = mockConnection();
    assertSame(replacement, plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> replacement));
    verify(replacement, never()).abort(any());
  }

  @Test
  void blockedPublicationIsIsolatedAndFailureReleasesWaiters() throws Exception {
    tracker.startBlueGreenGrace("1", 5000, Collections.singletonList(host));
    final CountDownLatch storing = new CountDownLatch(1);
    final CountDownLatch failStorage = new CountDownLatch(1);
    final ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      final Future<?> publisher = executor.submit(() -> assertThrows(IllegalStateException.class,
          () -> OpenedConnectionTracker.publishBlueGreenRouting("1", BlueGreenRoutingUpdate.ROUTING_ONLY,
              Collections.emptyList(), () -> {
                storing.countDown();
                try {
                  assertTrue(failStorage.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                  throw new AssertionError(ex);
                }
                throw new IllegalStateException("storage unavailable");
              })));
      assertTrue(storing.await(3, TimeUnit.SECONDS));
      final Future<SQLException> waiter = executor.submit(() -> assertThrows(SQLException.class,
          () -> OpenedConnectionTracker.awaitBlueGreenRouting("1", System.nanoTime() + TimeUnit.MINUTES.toNanos(1))));
      assertEquals(0L, executor.submit(() -> OpenedConnectionTracker.awaitBlueGreenRouting(
          "other", System.nanoTime()).getRoutingVersion()).get(2, TimeUnit.SECONDS).longValue());
      failStorage.countDown();
      assertEquals("08001", waiter.get(2, TimeUnit.SECONDS).getSQLState());
      publisher.get(2, TimeUnit.SECONDS);
    } finally {
      failStorage.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void newConnectWaitsForRulesWhenGraceHasStartedButStatusIsUnpublished() {
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    plugin.props.setProperty("bgConnectTimeoutMs", "10");
    assertThrows(SQLTimeoutException.class, () -> plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> {
      throw new AssertionError("Connection opened with unpublished routing");
    }));
  }

  @Test
  void initialConnectionIsTrackedBeforeMonitoringStarts() throws Exception {
    final Connection initial = mockConnection();
    final BlueGreenConnectionPlugin newPlugin = new BlueGreenConnectionPlugin(services, plugin.props,
        (container, props, bgdId, clusterId) -> {
          tracker.scheduleInvalidation(Collections.singletonList(host), 2000, bgdId);
          return mock(BlueGreenStatusProvider.class);
        });
    newPlugin.connect("jdbc:postgresql:", host, new Properties(), true, () -> initial);
    when(service.getCurrentConnection()).thenReturn(initial);

    assertEquals("executed", newPlugin.execute(
        String.class, SQLException.class, initial, "Connection.commit", () -> "executed", null));
  }

  @Test
  void initialConnectionCanUseDirectInstanceIdBeforeTopologyIsAvailable() throws Exception {
    final Connection initial = mockConnection();
    when(service.getAllHosts()).thenReturn(Collections.emptyList());
    when(dialect.getHostId(initial)).thenReturn(Pair.create("instance-1", "blue"));
    final Properties pluginProps = new Properties();
    pluginProps.setProperty("bgDropBlueConnectionsGraceMs", "2000");
    final BlueGreenConnectionPlugin newPlugin = new BlueGreenConnectionPlugin(services, pluginProps,
        (container, props, bgdId, clusterId) -> {
          tracker.startBlueGreenGrace(bgdId, 2000, Collections.singletonList(host));
          return mock(BlueGreenStatusProvider.class);
        });
    newPlugin.connect("jdbc:postgresql:", host, new Properties(), true, () -> initial);
    when(service.getCurrentConnection()).thenReturn(initial);

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(initial, "1"));
    assertEquals("executed", newPlugin.execute(
        String.class, SQLException.class, initial, "Connection.commit", () -> "executed", null));
  }

  @Test
  void identityQueryPreservesAnIdleManualCommitConnection() throws Exception {
    final Connection manual = mockConnection();
    final PgTargetDriverDialect targetDialect = mock(PgTargetDriverDialect.class);
    when(service.getTargetDriverDialect()).thenReturn(targetDialect);
    when(manual.getAutoCommit()).thenReturn(false);
    when(targetDialect.isInTransaction(manual)).thenReturn(false);

    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> manual);
    final InOrder order = inOrder(manual, dialect);
    order.verify(manual).setAutoCommit(true);
    order.verify(dialect).getHostId(manual);
    order.verify(manual).setAutoCommit(false);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(manual, "1"));
  }

  @Test
  void identityQueryDoesNotChangeAnActiveOrUnknownManualTransaction() throws Exception {
    final PgTargetDriverDialect targetDialect = mock(PgTargetDriverDialect.class);
    when(service.getTargetDriverDialect()).thenReturn(targetDialect);
    final Connection active = mockConnection();
    final Connection unknown = mockConnection();
    when(active.getAutoCommit()).thenReturn(false);
    when(unknown.getAutoCommit()).thenReturn(false);
    when(targetDialect.isInTransaction(active)).thenReturn(true);
    when(targetDialect.isInTransaction(unknown)).thenReturn(null);

    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> active);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> unknown);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
    verify(active, never()).setAutoCommit(anyBoolean());
    verify(unknown, never()).setAutoCommit(anyBoolean());
    verify(dialect, never()).getHostId(active);
    verify(dialect, never()).getHostId(unknown);
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(active, "1"));
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(unknown, "1"));
  }

  @Test
  void identityQueryDoesNotRunWhileAnXaTransactionIsActive() throws Exception {
    final Connection xaConnection = mockConnection();
    when(service.isXaTransactionActive()).thenReturn(true);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> xaConnection);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    verify(dialect, never()).getHostId(xaConnection);
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(xaConnection, "1"));
  }

  @Test
  void identityQueryDoesNotRunInAnExplicitTransactionWithAutoCommitEnabled() throws Exception {
    final Connection active = mockConnection();
    final PgTargetDriverDialect targetDialect = mock(PgTargetDriverDialect.class);
    when(service.getTargetDriverDialect()).thenReturn(targetDialect);
    when(targetDialect.isInTransaction(active)).thenReturn(true);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> active);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    verify(dialect, never()).getHostId(active);
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(active, "1"));
  }

  @Test
  void failedAutoCommitRestorationRetiresTheConnectionAndFailsConnect() throws Exception {
    final Connection manual = mockConnection();
    final PgTargetDriverDialect targetDialect = mock(PgTargetDriverDialect.class);
    when(service.getTargetDriverDialect()).thenReturn(targetDialect);
    when(manual.getAutoCommit()).thenReturn(false);
    when(targetDialect.isInTransaction(manual)).thenReturn(false);
    doThrow(new SQLException("restore failed")).when(manual).setAutoCommit(false);

    assertThrows(SQLException.class,
        () -> plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> manual));
    verify(manual).abort(any());
    verify(service).evictConnection(manual);
  }

  @Test
  void failedAutoCommitChangeRetiresTheConnectionWithoutRunningTheIdentityQuery() throws Exception {
    final Connection manual = mockConnection();
    final PgTargetDriverDialect targetDialect = mock(PgTargetDriverDialect.class);
    when(service.getTargetDriverDialect()).thenReturn(targetDialect);
    when(manual.getAutoCommit()).thenReturn(false);
    when(targetDialect.isInTransaction(manual)).thenReturn(false);
    doThrow(new SQLException("change failed")).when(manual).setAutoCommit(true);

    assertThrows(SQLException.class,
        () -> plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> manual));
    verify(dialect, never()).getHostId(manual);
    verify(manual).abort(any());
    verify(service).evictConnection(manual);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"0"})
  void zeroGraceUsesLegacyTrackingAndSkipsGraceEvenWhenAnotherConnectionHasEnabledIt(final String grace)
      throws Exception {
    final HostSpec instanceHost = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue.abcdefghijkl.us-east-1.rds.amazonaws.com").build();
    final Connection immediate = mockConnection();
    final Properties immediateProps = new Properties();
    if (grace != null) {
      immediateProps.setProperty("bgDropBlueConnectionsGraceMs", grace);
    }
    final BlueGreenConnectionPlugin immediatePlugin = new BlueGreenConnectionPlugin(services, immediateProps,
        (container, props, bgdId, clusterId) -> mock(BlueGreenStatusProvider.class));
    assertFalse(immediatePlugin.getSubscribedMethods().contains("CallableStatement.executeBatch"));
    assertTrue(plugin.getSubscribedMethods().contains("CallableStatement.executeBatch"));
    immediatePlugin.connect("jdbc:postgresql:", instanceHost, new Properties(), false, () -> immediate);

    verify(service, never()).identifyConnection(immediate, instanceHost);
    tracker.startBlueGreenGrace("1", 5000, Collections.singletonList(instanceHost));
    assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(immediate, "1"));
    when(service.getCurrentConnection()).thenReturn(connection);
    assertEquals("held", immediatePlugin.execute(String.class, SQLException.class, connection, "Connection.commit",
        () -> "executed", null));
    verify(dialect, never()).getHostId(immediate);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void connectPollUsesTheLegacyIntervalUnlessThereIsASharedDeadline(final boolean shared) {
    final BlueGreenConnectionPlugin routingPlugin = mock(BlueGreenConnectionPlugin.class);
    final long start = 1000L;
    final long sharedEnd = start + TimeUnit.MILLISECONDS.toNanos(5);
    when(routingPlugin.getConnectDeadlineNano()).thenReturn(shared ? sharedEnd : null);
    final AtomicInteger polls = new AtomicInteger();
    final SuspendConnectRouting routing = new SuspendConnectRouting(null, BlueGreenRole.SOURCE, "1") {
      private long now = start;

      @Override
      protected long getNanoTime() {
        return this.now;
      }

      @Override
      protected void delay(long delayMs, BlueGreenStatus status, StorageService storageService, String bgdId) {
        assertFalse(shared);
        assertEquals(100, delayMs);
        this.now += TimeUnit.MILLISECONDS.toNanos(delayMs);
        polls.incrementAndGet();
      }

      @Override
      protected void delayUntil(long endNano, BlueGreenStatus status, StorageService storageService, String bgdId) {
        assertTrue(shared);
        assertEquals(sharedEnd, endNano);
        this.now = endNano;
        polls.incrementAndGet();
      }
    };
    final Properties props = new Properties();
    props.setProperty("bgConnectTimeoutMs", "0");
    assertThrows(SQLTimeoutException.class, () ->
        routing.apply(routingPlugin, host, props, false, false, () -> connection, storage, service));
    assertEquals(1, polls.get());
  }

  @Test
  void monitoringForceConnectionsAreNotTracked() throws Exception {
    final Connection monitor = mockConnection();
    final Properties monitorProps = new Properties();
    monitorProps.setProperty(BlueGreenConnectionPlugin.BG_SKIP_ROUTING_IN_FORCE_CONNECT, "true");
    plugin.forceConnect("jdbc:postgresql:", host, monitorProps, false, () -> monitor);
    when(service.getCurrentConnection()).thenReturn(monitor);
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");

    assertEquals("held", execute("Connection.commit", () -> "unexpected"));
  }

  @Test
  void forceConnectionIsTrackedWithoutAuroraPlugin() throws Exception {
    final Connection forced = mockConnection();
    plugin.forceConnect("jdbc:postgresql:", host, new Properties(), false, () -> forced);
    when(service.getCurrentConnection()).thenReturn(forced);
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");

    assertEquals("executed", execute("Connection.commit", () -> "executed"));
  }

  @Test
  void clusterEndpointIsTrackedUnderIdentifiedInstance() throws Exception {
    final HostSpec cluster = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("example.cluster-xyz.us-east-1.rds.amazonaws.com").build();
    final Connection clusterConnection = mockConnection();
    plugin.connect("jdbc:postgresql:", cluster, new Properties(), false, () -> clusterConnection);
    when(service.getCurrentConnection()).thenReturn(clusterConnection);
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");

    assertEquals("executed", execute("Connection.commit", () -> "executed"));
    verify(dialect).getHostId(clusterConnection);
    verify(service, atLeastOnce()).setRoutedHostSpec(host);
  }

  @Test
  void ipConnectionUsesIdentifiedInstanceWithoutChangingHostRoles() throws Exception {
    final HostSpec ip = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("192.0.2.42").build();
    final Connection ipConnection = mockConnection();
    plugin.connect("jdbc:postgresql:", ip, new Properties(), false, () -> ipConnection);
    when(service.getCurrentConnection()).thenReturn(ipConnection);
    when(service.getCurrentHostSpec()).thenReturn(ip);
    final BlueGreenStatus status = storage.get(BlueGreenStatus.class, "1");
    assertNull(status.getRole(ip));
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    assertEquals("executed", execute("Connection.commit", () -> "executed"));
    assertNull(status.getRole(ip));
    verify(dialect).getHostId(ipConnection);
    verify(service, never()).identifyConnection(ipConnection, ip);
  }

  @Test
  void identifiedGreenInstanceIsExcludedEvenWhenItsHostNameMatchesBlue() throws Exception {
    final HostSpec greenInstance = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host(host.getHost()).hostId("green-instance").build();
    final Connection green = mockConnection();
    when(dialect.getHostId(eq(green))).thenReturn(Pair.create("green-instance", "green"));
    when(service.getAllHosts()).thenReturn(Arrays.asList(host, greenInstance));
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> green);
    final CountDownLatch blueAborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      blueAborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.startBlueGreenGrace("1", 150, Collections.singletonList(host), Collections.singletonList(greenInstance));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(connection, "1"));
    assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(green, "1"));
    assertTrue(blueAborted.await(3, TimeUnit.SECONDS));
    verify(green, never()).abort(any());
  }

  @Test
  void connectionsFromAnotherDeploymentAreNotCapturedWhenInstanceIdsMatch() throws Exception {
    final Properties otherProps = new Properties();
    otherProps.setProperty("bgdId", "other-deployment");
    otherProps.setProperty("bgDropBlueConnectionsGraceMs", "2000");
    final BlueGreenConnectionPlugin otherPlugin = new BlueGreenConnectionPlugin(services, otherProps,
        (container, props, bgdId, clusterId) -> mock(BlueGreenStatusProvider.class));
    final Connection otherConnection = mockConnection();
    otherPlugin.connect("jdbc:postgresql:", host, otherProps, false, () -> otherConnection);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(connection, "1"));
    assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(otherConnection, "1"));
  }

  @Test
  void immediateCleanupDoesNotAbortAnotherDeploymentWithTheSameInstanceId() throws Exception {
    final Properties otherProps = new Properties();
    otherProps.setProperty("bgdId", "other-deployment");
    otherProps.setProperty("bgDropBlueConnectionsGraceMs", "2000");
    final BlueGreenConnectionPlugin otherPlugin = new BlueGreenConnectionPlugin(services, otherProps,
        (container, props, bgdId, clusterId) -> mock(BlueGreenStatusProvider.class));
    final Connection otherConnection = mockConnection();
    otherPlugin.connect("jdbc:postgresql:", host, otherProps, false, () -> otherConnection);
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.invalidateAllConnections(host, "1");

    assertTrue(aborted.await(3, TimeUnit.SECONDS));
    verify(otherConnection, never()).abort(any());
  }

  @Test
  void connectionIsRetiredWhenInstanceIdentificationFails() throws Exception {
    final Connection unidentified = mockConnection();
    when(dialect.getHostId(eq(unidentified))).thenThrow(new SQLException("unavailable"));
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> unidentified);
    when(service.getCurrentConnection()).thenReturn(unidentified);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(unidentified, "1"));
    assertEquals("committed", execute("Connection.commit", () -> "committed"));
  }

  @Test
  void unidentifiableConnectionIsCapturedWithoutRepeatingTheIdentityQuery() throws Exception {
    final Connection unidentified = mockConnection();
    when(dialect.getHostId(eq(unidentified))).thenReturn(null);
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> unidentified);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(unidentified, "1"));
    verify(dialect, times(1)).getHostId(unidentified);
  }

  @Test
  void identifiedEndpointWithoutAnInstanceIdIsCaptured() throws Exception {
    final Connection unidentified = mockConnection();
    when(dialect.getHostId(eq(unidentified))).thenReturn(Pair.create(null, "blue"));
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> unidentified);
    tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));

    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(unidentified, "1"));
  }

  @Test
  void auroraInvalidationWaitsForBlueGreenGrace() throws Exception {
    final OpenedConnectionTracker auroraTracker = new OpenedConnectionTracker(service);
    auroraTracker.populateOpenedConnectionQueue(host, connection);
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.scheduleInvalidation(Collections.singletonList(host), 1000, "1");
    auroraTracker.invalidateAllConnections(host);

    assertFalse(aborted.await(250, TimeUnit.MILLISECONDS));
    assertTrue(aborted.await(5, TimeUnit.SECONDS));
    verify(connection, times(1)).abort(any());
  }

  @Test
  void concurrentAuroraInvalidationDoesNotAbortTwice() throws Exception {
    final OpenedConnectionTracker auroraTracker = new OpenedConnectionTracker(service);
    auroraTracker.populateOpenedConnectionQueue(host, connection);
    final CountDownLatch abortStarted = new CountDownLatch(1);
    final CountDownLatch finishAbort = new CountDownLatch(1);
    doAnswer(invocation -> {
      abortStarted.countDown();
      assertTrue(finishAbort.await(5, TimeUnit.SECONDS));
      return null;
    }).when(connection).abort(any());
    try {
      tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");
      assertTrue(abortStarted.await(5, TimeUnit.SECONDS));
      auroraTracker.invalidateAllConnections(host);
      Thread.sleep(200);
      finishAbort.countDown();
      Thread.sleep(250);
      verify(connection, times(1)).abort(any());
    } finally {
      finishAbort.countDown();
    }
  }

  @Test
  void returnedPooledConnectionIsExcludedFromScheduledAbort() throws Exception {
    when(service.isPooledConnection()).thenReturn(true);
    final Connection pooled = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> pooled);
    when(service.getCurrentConnection()).thenReturn(pooled);
    when(service.isPooledConnection()).thenReturn(null);
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    final Connection marker = mockConnection();
    final CountDownLatch expired = new CountDownLatch(1);
    doAnswer(invocation -> {
      expired.countDown();
      return null;
    }).when(marker).abort(any());
    tracker.populateOpenedConnectionQueue(host, marker);
    tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");
    execute("Connection.close", () -> "closed");
    final Connection replacement = mockConnection();
    plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> replacement);
    assertTrue(expired.await(5, TimeUnit.SECONDS));

    verify(pooled, times(1)).abort(any());
    verify(replacement, never()).abort(any());
  }

  @Test
  void expiryCanAbortAnUnpooledConnectionWhileCloseIsInProgress() throws Exception {
    assertEquals("held", execute("Statement.execute", () -> "unexpected"));
    final CountDownLatch closeStarted = new CountDownLatch(1);
    final CountDownLatch finishClose = new CountDownLatch(1);
    final CountDownLatch expired = new CountDownLatch(1);
    final Connection marker = mockConnection();
    doAnswer(invocation -> {
      expired.countDown();
      return null;
    }).when(marker).abort(any());
    tracker.populateOpenedConnectionQueue(host, marker);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<String> close = executor.submit(() -> execute("Connection.close", () -> {
        closeStarted.countDown();
        try {
          assertTrue(finishClose.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new SQLException(ex);
        }
        return "closed";
      }));
      assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
      tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");
      verify(connection, timeout(3000)).abort(any());
      finishClose.countDown();
      assertEquals("closed", close.get(5, TimeUnit.SECONDS));
      assertTrue(expired.await(5, TimeUnit.SECONDS));
    } finally {
      finishClose.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void failedPoolReturnRemainsEligibleForCleanupAcrossTheCutoff() throws Exception {
    when(service.isPooledConnection()).thenReturn(true);
    final Connection pooled = mockConnection();
    plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> pooled);
    when(service.getCurrentConnection()).thenReturn(pooled);
    final SQLException closeFailure = new SQLException("pool return failed");
    assertSame(closeFailure, assertThrows(SQLException.class, () -> execute("Connection.close", () -> {
      tracker.startBlueGreenGrace("1", 50, Collections.singletonList(host));
      throw closeFailure;
    })));
    verify(pooled, timeout(3000)).abort(any());
  }

  @Test
  void capturedPoolReturnFailsPromptlyWhenWorkerIsBlockedInAbort() throws Exception {
    when(service.isPooledConnection()).thenReturn(true);
    final Connection pooled = mockConnection();
    final CountDownLatch abortStarted = new CountDownLatch(1);
    final CountDownLatch finishAbort = new CountDownLatch(1);
    doAnswer(invocation -> {
      abortStarted.countDown();
      assertTrue(finishAbort.await(5, TimeUnit.SECONDS));
      return null;
    }).when(pooled).abort(any());
    plugin.connect("jdbc:postgresql:", host, plugin.props, false, () -> pooled);
    when(service.getCurrentConnection()).thenReturn(pooled);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      tracker.startBlueGreenGrace("1", 10, Collections.singletonList(host));
      assertTrue(abortStarted.await(3, TimeUnit.SECONDS));
      assertEquals("08006", executor.submit(() -> assertThrows(SQLException.class,
          () -> execute("Connection.close", () -> {
            throw new AssertionError("Recycled a lease while abort was still running");
          }))).get(2, TimeUnit.SECONDS).getSQLState());
    } finally {
      finishAbort.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void explicitAbortCanInterruptCloseOnTheSameConnection() throws Exception {
    final CountDownLatch closing = new CountDownLatch(1);
    final CountDownLatch aborted = new CountDownLatch(1);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<String> close = executor.submit(() -> execute("Connection.close", () -> {
        closing.countDown();
        try {
          assertTrue(aborted.await(3, TimeUnit.SECONDS));
        } catch (InterruptedException ex) {
          throw new SQLException(ex);
        }
        return "closed";
      }));
      assertTrue(closing.await(3, TimeUnit.SECONDS));
      assertEquals("aborted", execute("Connection.abort", () -> {
        aborted.countDown();
        return "aborted";
      }));
      assertEquals("closed", close.get(3, TimeUnit.SECONDS));
    } finally {
      aborted.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void expirationCanAbortWhileApplicationHoldsConnectionMonitor() throws Exception {
    final CountDownLatch monitorHeld = new CountDownLatch(1);
    final CountDownLatch releaseMonitor = new CountDownLatch(1);
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<?> held = executor.submit(() -> {
        synchronized (connection) {
          monitorHeld.countDown();
          try {
            releaseMonitor.await();
          } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
          }
        }
      });
      assertTrue(monitorHeld.await(5, TimeUnit.SECONDS));
      tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");
      assertTrue(aborted.await(5, TimeUnit.SECONDS));
      releaseMonitor.countDown();
      held.get(5, TimeUnit.SECONDS);
    } finally {
      releaseMonitor.countDown();
      executor.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"wrapper", "reader", "writer"})
  void hikariReturnedConnectionDoesNotAbortTheNextBorrower(final String returnPath) throws Exception {
    final Connection physical = mockConnection();
    final Connection newPhysical = mockConnection();
    final DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(physical, newPhysical);
    when(physical.isValid(anyInt())).thenReturn(true);
    when(newPhysical.isValid(anyInt())).thenReturn(true);
    when(physical.getAutoCommit()).thenReturn(true);
    when(newPhysical.getAutoCommit()).thenReturn(true);
    final HikariConfig config = new HikariConfig();
    config.setDataSource(source);
    config.setMaximumPoolSize(1);
    config.setMinimumIdle(0);
    config.setInitializationFailTimeout(-1);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      final Connection borrowed = pool.getConnection();
      when(service.evictConnection(borrowed)).thenAnswer(invocation -> {
        pool.evictConnection(borrowed);
        return true;
      });
      when(service.isPooledConnection()).thenReturn(true);
      when(service.getCurrentConnection()).thenReturn(borrowed);
      plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> borrowed);
      when(service.isPooledConnection()).thenReturn(null);
      assertEquals("held", execute("Statement.execute", () -> "unexpected"));
      tracker.startBlueGreenGrace("1", 2000, Collections.singletonList(host));
      if ("wrapper".equals(returnPath)) {
        execute("Connection.close", () -> {
          borrowed.close();
          return "closed";
        });
      } else {
        final ReadWriteSplittingPlugin rw = new ReadWriteSplittingPlugin(service, new Properties());
        when(service.getCurrentConnection()).thenReturn(connection);
        if ("reader".equals(returnPath)) {
          rw.bindReader(borrowed, host);
        } else {
          rw.bindWriter(borrowed, host);
        }
        // Plugin cleanup order can release BG before read/write splitting returns its cached lease.
        plugin.releaseResources();
        rw.releaseResources();
      }
      try (Connection replacement = pool.getConnection()) {
        assertTrue(OpenedConnectionTracker.awaitBlueGreenCleanup(borrowed, "1", 3000));
        assertFalse(replacement.isClosed());
        verify(physical, times(1)).abort(any());
        verify(newPhysical, never()).abort(any());
        verify(source, times(2)).getConnection();
      }
    }
  }

  @Test
  void hikariAbortedConnectionIsEvictedBeforeReuse() throws Exception {
    final Connection physical = mockConnection();
    final Connection newPhysical = mockConnection();
    final DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(physical, newPhysical);
    when(physical.isValid(anyInt())).thenReturn(true);
    when(newPhysical.isValid(anyInt())).thenReturn(true);
    when(physical.getAutoCommit()).thenReturn(true);
    when(newPhysical.getAutoCommit()).thenReturn(true);
    final HikariConfig config = new HikariConfig();
    config.setDataSource(source);
    config.setMaximumPoolSize(1);
    config.setMinimumIdle(0);
    config.setInitializationFailTimeout(-1);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      final Connection borrowed = pool.getConnection();
      final CountDownLatch evicted = new CountDownLatch(1);
      when(service.evictConnection(borrowed)).thenAnswer(invocation -> {
        pool.evictConnection(borrowed);
        evicted.countDown();
        return true;
      });
      when(service.getCurrentConnection()).thenReturn(borrowed);
      plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> borrowed);
      when(service.isPooledConnection()).thenReturn(null);
      tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");

      assertTrue(evicted.await(5, TimeUnit.SECONDS));
      try (Connection replacement = pool.getConnection()) {
        assertFalse(replacement.isClosed());
        verify(source, times(2)).getConnection();
      }
    }
  }

  @Test
  void c3p0ReturnedConnectionDoesNotAbortTheNextBorrower() throws Exception {
    final Connection physical = mockConnection();
    final Connection newPhysical = mockConnection();
    final AtomicBoolean physicallyAborted = new AtomicBoolean();
    final DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(physical, newPhysical);
    when(physical.isValid(anyInt())).thenAnswer(invocation -> !physicallyAborted.get());
    when(physical.isClosed()).thenAnswer(invocation -> physicallyAborted.get());
    when(physical.getAutoCommit()).thenAnswer(invocation -> {
      if (physicallyAborted.get()) {
        throw new SQLException("closed", "08003");
      }
      return true;
    });
    when(newPhysical.isValid(anyInt())).thenReturn(true);
    when(newPhysical.getAutoCommit()).thenReturn(true);
    doAnswer(invocation -> {
      physicallyAborted.set(true);
      return null;
    }).when(physical).abort(any());
    final Map<String, Object> config = new HashMap<>();
    config.put("minPoolSize", 0);
    config.put("initialPoolSize", 0);
    config.put("maxPoolSize", 1);
    config.put("acquireRetryAttempts", 1);
    config.put("checkoutTimeout", 3000);
    final DataSource pool = DataSources.pooledDataSource(source, config);
    try {
      final Connection borrowed = pool.getConnection();
      when(service.isPooledConnection()).thenReturn(true);
      when(service.getCurrentConnection()).thenReturn(borrowed);
      plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> borrowed);
      when(service.isPooledConnection()).thenReturn(null);
      assertEquals("held", execute("Statement.execute", () -> "unexpected"));
      final Connection marker = mockConnection();
      final CountDownLatch expired = new CountDownLatch(1);
      doAnswer(invocation -> {
        expired.countDown();
        return null;
      }).when(marker).abort(any());
      tracker.populateOpenedConnectionQueue(host, marker);
      tracker.scheduleInvalidation(Collections.singletonList(host), 2000, "1");
      execute("Connection.close", () -> {
        borrowed.close();
        return "closed";
      });
      try (Connection replacement = pool.getConnection()) {
        assertTrue(expired.await(5, TimeUnit.SECONDS));
        assertFalse(replacement.isClosed());
        verify(physical, times(1)).abort(any());
        verify(newPhysical, never()).abort(any());
        verify(source, times(2)).getConnection();
      }
    } finally {
      DataSources.destroy(pool);
    }
  }

  @Test
  void c3p0AbortedConnectionIsNotReused() throws Exception {
    final Connection physical = mockConnection();
    final Connection newPhysical = mockConnection();
    final DataSource source = mock(DataSource.class);
    final AtomicBoolean physicallyAborted = new AtomicBoolean(false);
    when(source.getConnection()).thenReturn(physical, newPhysical);
    when(physical.isValid(anyInt())).thenAnswer(invocation -> !physicallyAborted.get());
    when(physical.isClosed()).thenAnswer(invocation -> physicallyAborted.get());
    when(newPhysical.isValid(anyInt())).thenReturn(true);
    when(physical.getAutoCommit()).thenAnswer(invocation -> {
      if (physicallyAborted.get()) {
        throw new SQLException("closed", "08003");
      }
      return true;
    });
    when(newPhysical.getAutoCommit()).thenReturn(true);
    doAnswer(invocation -> {
      physicallyAborted.set(true);
      return null;
    }).when(physical).abort(any());
    final CountDownLatch physicalClosed = new CountDownLatch(1);
    doAnswer(invocation -> {
      physicalClosed.countDown();
      return null;
    }).when(physical).close();
    final Map<String, Object> config = new HashMap<>();
    config.put("minPoolSize", 0);
    config.put("initialPoolSize", 0);
    config.put("maxPoolSize", 1);
    config.put("acquireIncrement", 1);
    config.put("acquireRetryAttempts", 1);
    config.put("checkoutTimeout", 3000);
    final DataSource pool = DataSources.pooledDataSource(source, config);
    try {
      final Connection borrowed = pool.getConnection();
      when(service.getCurrentConnection()).thenReturn(borrowed);
      plugin.connect("jdbc:postgresql:", host, new Properties(), false, () -> borrowed);
      tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");

      assertTrue(physicalClosed.await(5, TimeUnit.SECONDS));
      borrowed.close();
      try (Connection replacement = pool.getConnection()) {
        assertFalse(replacement.isClosed());
        verify(source, times(2)).getConnection();
      }
    } finally {
      DataSources.destroy(pool);
    }
  }

  @Test
  void graceExpiresAndRequestsAbort() throws Exception {
    final CountDownLatch aborted = new CountDownLatch(1);
    doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(any());
    tracker.scheduleInvalidation(Collections.singletonList(host), 100, "1");
    assertTrue(aborted.await(5, TimeUnit.SECONDS));
    assertEquals("held", execute("Connection.commit", () -> "unexpected"));
  }

  @Test
  void immediateBlueGreenCleanupEvictsTheOwningPoolConnection() throws Exception {
    final CountDownLatch evicted = new CountDownLatch(1);
    when(service.evictConnection(connection)).thenAnswer(invocation -> {
      evicted.countDown();
      return true;
    });
    final TelemetryFactory telemetry = mock(TelemetryFactory.class);
    final PluginService monitorService = mock(PluginService.class);
    when(monitorService.getTelemetryFactory()).thenReturn(telemetry);
    final OpenedConnectionTracker actualMonitorTracker = OpenedConnectionTracker.forBlueGreen(monitorService);

    actualMonitorTracker.invalidateAllConnections(host);
    assertTrue(evicted.await(5, TimeUnit.SECONDS));
    verify(connection, times(1)).abort(any());
    verify(service, times(1)).evictConnection(connection);
  }

  private String execute(final String method, final JdbcCallable<String, SQLException> action) throws SQLException {
    return plugin.execute(String.class, SQLException.class, connection, method, action, null);
  }

  private static Connection mockConnection() {
    return mock(Connection.class, invocation -> {
      if ("getAutoCommit".equals(invocation.getMethod().getName())) {
        return true;
      }
      return RETURNS_DEFAULTS.answer(invocation);
    });
  }

  private static final class HoldRouting extends BaseExecuteRouting {
    HoldRouting() {
      super(null, BlueGreenRole.SOURCE);
    }

    @Override
    public <T, E extends Exception> Optional<T> apply(
        final ConnectionPlugin plugin, final Class<T> resultClass, final Class<E> exceptionClass,
        final Object methodInvokeOn, final String methodName, final JdbcCallable<T, E> jdbcMethodFunc,
        final Object[] jdbcMethodArgs, final StorageService storageService,
        final PluginService pluginService, final Properties props) {
      return Optional.of(resultClass.cast("held"));
    }
  }
}
