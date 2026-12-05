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

package software.amazon.jdbc.plugin.limitless;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.HighestWeightHostSelector;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.WeightedRandomHostSelector;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.FullServicesContainerImpl;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.monitoring.MonitorService;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.storage.StorageServiceImpl;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

@SuppressWarnings("resource")
class LimitlessRouterServiceImplTest {

  private static final String CLUSTER_ID = "someClusterId";
  @Mock private EventPublisher mockEventPublisher;
  @Mock private MonitorService mockMonitorService;
  @Mock private ConnectionProvider mockConnectionProvider;
  @Mock private TelemetryFactory mockTelemetryFactory;
  @Mock private PluginService mockPluginService;
  @Mock private HostListProvider mockHostListProvider;
  @Mock private LimitlessQueryHelper mockQueryHelper;
  @Mock JdbcCallable<Connection, SQLException> mockConnectFuncLambda;
  @Mock private Connection mockConnection;
  private static final HostSpec hostSpec = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
      .host("some-instance").role(HostRole.WRITER).build();
  private static Properties props;
  private FullServicesContainer servicesContainer;
  private StorageService storageService;
  private AutoCloseable closeable;

  @BeforeEach
  public void init() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
    props = new Properties();
    when(mockConnectFuncLambda.call()).thenReturn(mockConnection);
    when(mockPluginService.getHostListProvider()).thenReturn(mockHostListProvider);
    when(mockPluginService.getProperties()).thenReturn(props);
    when(mockHostListProvider.getClusterId()).thenReturn(CLUSTER_ID);

    this.storageService = new StorageServiceImpl(mockEventPublisher);
    servicesContainer = new FullServicesContainerImpl(
        this.storageService, mockMonitorService, mockEventPublisher, mockConnectionProvider, mockTelemetryFactory);
    servicesContainer.setPluginService(mockPluginService);
  }

  @AfterEach
  public void cleanup() throws Exception {
    closeable.close();
    this.storageService.clearAll();
  }

  @Test
  void testEstablishConnection_GivenGetEmptyRouterListAndWaitForRouterInfo_ThenThrow() throws SQLException {
    when(mockQueryHelper.queryForLimitlessRouters(any(Connection.class), anyInt())).thenReturn(Collections.emptyList());

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    assertThrows(SQLException.class, () -> limitlessRouterService.establishConnection(inputContext));
  }

  @Test
  void testEstablishConnection_GivenGetEmptyRouterListAndNoWaitForRouterInfo_ThenCallConnectFunc() throws SQLException {
    props.setProperty(LimitlessConnectionPlugin.WAIT_FOR_ROUTER_INFO.name, "false");
    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    verify(mockConnectFuncLambda, times(1)).call();
  }

  @Test
  void testEstablishConnection_GivenHostSpecInRouterCache_ThenCallConnectFunc() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-1").role(HostRole.WRITER).weight(-100)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-2").role(HostRole.WRITER).weight(0)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-3").role(HostRole.WRITER).weight(100)
            .build());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        routerList.get(1),
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    verify(mockConnectFuncLambda, times(1)).call();
  }

  @Test
  void testEstablishConnection_GivenFetchRouterListAndHostSpecInRouterList_ThenCallConnectFunc()
      throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-1").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-2").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-3").role(HostRole.WRITER)
            .build());

    when(mockQueryHelper.queryForLimitlessRouters(any(Connection.class), anyInt())).thenReturn(routerList);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        routerList.get(1),
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockQueryHelper, times(1))
        .queryForLimitlessRouters(inputContext.getConnection(), inputContext.getHostSpec().getPort());
    verify(mockConnectFuncLambda, times(1)).call();
  }

  @Test
  void testEstablishConnection_GivenRouterCache_ThenSelectsHost() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-1").role(HostRole.WRITER).weight(-100)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-2").role(HostRole.WRITER).weight(0)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-3").role(HostRole.WRITER).weight(100)
            .build());
    final HostSpec selectedRouter = routerList.get(2);
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);

    when(mockPluginService.getHostSpecByStrategy(any(), any(), any())).thenReturn(selectedRouter);
    when(mockPluginService.connect(any(), any(), any())).thenReturn(mockConnection);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, WeightedRandomHostSelector.STRATEGY_WEIGHTED_RANDOM);
    verify(mockPluginService, times(1)).connect(selectedRouter, inputContext.getProps(), null);
    verify(mockConnectFuncLambda, times(0)).call();
  }

  @Test
  void testEstablishConnection_GivenFetchRouterList_ThenSelectsHost() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-1").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-2").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-3").role(HostRole.WRITER)
            .build());
    final HostSpec selectedRouter = routerList.get(2);
    when(mockQueryHelper.queryForLimitlessRouters(any(Connection.class), anyInt())).thenReturn(routerList);
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any())).thenReturn(selectedRouter);
    when(mockPluginService.connect(any(), any(), any())).thenReturn(mockConnection);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockQueryHelper, times(1))
        .queryForLimitlessRouters(inputContext.getConnection(), inputContext.getHostSpec().getPort());
    verify(mockConnectFuncLambda, times(1)).call();
    verify(mockPluginService, times(1)).connect(eq(selectedRouter), eq(inputContext.getProps()), eq(null));
  }

  @Test
  void testEstablishConnection_GivenHostSpecInRouterCacheAndCallConnectFuncThrows_ThenRetry() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-1").role(HostRole.WRITER).weight(-100)
            .availability(HostAvailability.AVAILABLE).build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-2").role(HostRole.WRITER).weight(0)
            .availability(HostAvailability.AVAILABLE).build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-3").role(HostRole.WRITER).weight(100)
            .availability(HostAvailability.AVAILABLE).build());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);
    final HostSpec selectedRouter = routerList.get(2);
    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        routerList.get(1),
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    when(mockConnectFuncLambda.call()).thenThrow(new SQLException());
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any())).thenReturn(selectedRouter);
    when(mockPluginService.connect(any(), any(), any())).thenReturn(mockConnection);

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, HighestWeightHostSelector.STRATEGY_HIGHEST_WEIGHT);
    verify(mockPluginService, times(1)).connect(selectedRouter, inputContext.getProps(), null);
    verify(mockConnectFuncLambda, times(1)).call();
  }

  @Disabled
  @Test
  void testEstablishConnection_GivenSelectsHostThrows_ThenRetry() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-1").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-2").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-3").role(HostRole.WRITER)
            .build());
    final HostSpec selectedRouter = routerList.get(2);
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    this.storageService.set(CLUSTER_ID, routers);
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any()))
        .thenThrow(new SQLException())
        .thenReturn(selectedRouter);
    when(mockPluginService.connect(any(), any(), any())).thenReturn(mockConnection);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockPluginService, times(2)).getHostSpecByStrategy(any(), any(), any());
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, WeightedRandomHostSelector.STRATEGY_WEIGHTED_RANDOM);
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, HighestWeightHostSelector.STRATEGY_HIGHEST_WEIGHT);
    verify(mockPluginService, times(1)).connect(selectedRouter, inputContext.getProps(), null);
  }

  @Test
  void testEstablishConnection_GivenSelectsHostNull_ThenRetry() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-1").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-2").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-3").role(HostRole.WRITER)
            .build());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);
    final HostSpec selectedRouter = routerList.get(2);
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any())).thenReturn(null, selectedRouter);
    when(mockPluginService.connect(any(), any(), any())).thenReturn(mockConnection);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockPluginService, times(2)).getHostSpecByStrategy(any(), any(), any());
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, WeightedRandomHostSelector.STRATEGY_WEIGHTED_RANDOM);
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, HighestWeightHostSelector.STRATEGY_HIGHEST_WEIGHT);
    verify(mockPluginService, times(1)).connect(selectedRouter, inputContext.getProps(), null);
  }

  @Test
  void testEstablishConnection_GivenPluginServiceConnectThrows_ThenRetry() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-1").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-2").role(HostRole.WRITER)
            .build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("some-instance-3").role(HostRole.WRITER)
            .build());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);
    final HostSpec selectedRouter = routerList.get(1);
    final HostSpec selectedRouterForRetry = routerList.get(2);
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any()))
        .thenReturn(selectedRouter, selectedRouterForRetry);
    when(mockPluginService.connect(any(), any(), any()))
        .thenThrow(new SQLException())
        .thenReturn(mockConnection);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    limitlessRouterService.establishConnection(inputContext);

    assertEquals(mockConnection, inputContext.getConnection());
    assertEquals(routers, this.storageService.get(LimitlessRouters.class, CLUSTER_ID));
    verify(mockPluginService, times(2)).getHostSpecByStrategy(any(), any(), any());
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, WeightedRandomHostSelector.STRATEGY_WEIGHTED_RANDOM);
    verify(mockPluginService, times(1))
        .getHostSpecByStrategy(routerList, HostRole.WRITER, HighestWeightHostSelector.STRATEGY_HIGHEST_WEIGHT);
    verify(mockPluginService, times(2)).connect(any(), any(), any());
    verify(mockPluginService).connect(selectedRouter, inputContext.getProps(), null);
    verify(mockPluginService).connect(selectedRouterForRetry, inputContext.getProps(), null);
  }

  @Test
  void testEstablishConnection_GivenRetryAndMaxRetriesExceeded_thenThrowSqlException() throws SQLException {
    final List<HostSpec> routerList = Arrays.asList(
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-1").role(HostRole.WRITER).weight(-100)
            .availability(HostAvailability.AVAILABLE).build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-2").role(HostRole.WRITER).weight(0)
            .availability(HostAvailability.AVAILABLE).build(),
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("instance-3").role(HostRole.WRITER).weight(100)
            .availability(HostAvailability.AVAILABLE).build());
    final LimitlessRouters routers = new LimitlessRouters(routerList);
    final LimitlessRouterService limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);
    this.storageService.set(CLUSTER_ID, routers);

    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        routerList.get(0),
        props,
        null,
        mockConnectFuncLambda,
        null,
        null
    );

    final SQLException connectCause = new SQLException("connect failed");
    when(mockConnectFuncLambda.call()).thenThrow(connectCause);
    when(mockPluginService.getHostSpecByStrategy(any(), any(), any())).thenReturn(routerList.get(0));
    when(mockPluginService.connect(any(), any(), any())).thenThrow(connectCause);

    final SQLException exception = assertThrows(
        SQLException.class, () -> limitlessRouterService.establishConnection(inputContext));

    assertEquals("08001", exception.getSQLState());
    assertSame(connectCause, exception.getCause());
    verify(mockPluginService, times(LimitlessConnectionPlugin.MAX_RETRIES.getInteger(props)))
        .connect(any(), any(), any());
    verify(mockPluginService, times(LimitlessConnectionPlugin.MAX_RETRIES.getInteger(props)))
        .getHostSpecByStrategy(any(), any(), any());
  }

  @Test
  void testSynchronouslyGetRoutersRetryExhaustionPreservesLastCause() throws SQLException {
    LimitlessConnectionPlugin.GET_ROUTER_MAX_RETRIES.set(props, "0");
    LimitlessConnectionPlugin.GET_ROUTER_RETRY_INTERVAL_MILLIS.set(props, "0");
    final SQLException fetchCause = new SQLException("router fetch failed");
    when(mockQueryHelper.queryForLimitlessRouters(any(Connection.class), anyInt()))
        .thenThrow(fetchCause);
    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        mockConnection,
        mockConnectFuncLambda,
        null,
        null);
    final LimitlessRouterServiceImpl limitlessRouterService = new LimitlessRouterServiceImpl(
        this.servicesContainer, mockQueryHelper, props);

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> limitlessRouterService.synchronouslyGetLimitlessRoutersWithRetry(inputContext));

    assertEquals("08001", exception.getSQLState());
    assertSame(fetchCause, exception.getCause());
  }

  @Test
  void testSynchronouslyGetRoutersInterruptedUsesInterruptedSqlState() {
    final LimitlessConnectionContext inputContext = new LimitlessConnectionContext(
        hostSpec,
        props,
        mockConnection,
        mockConnectFuncLambda,
        null,
        null);
    final LimitlessRouterServiceImpl limitlessRouterService =
        new LimitlessRouterServiceImpl(this.servicesContainer, mockQueryHelper, props) {
          @Override
          protected void synchronouslyGetLimitlessRouters(final LimitlessConnectionContext context) {
            // Leave the router list empty so the retry delay observes the interrupted thread.
          }
        };

    Thread.currentThread().interrupt();
    try {
      final SQLException exception = assertThrows(
          SQLException.class,
          () -> limitlessRouterService.synchronouslyGetLimitlessRoutersWithRetry(inputContext));

      assertEquals("70100", exception.getSQLState());
      assertTrue(exception.getCause() instanceof InterruptedException);
    } finally {
      Thread.interrupted();
    }
  }
}
