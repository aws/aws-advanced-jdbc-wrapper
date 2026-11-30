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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.RdsMysqlDialect;
import software.amazon.jdbc.dialect.RdsPgDialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.util.ConnectionUrlParser;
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

  @ParameterizedTest
  @CsvSource({"SOURCE,6d5cc64c-6935-4437-8621-cd0cc7787601", "TARGET,6d5cc64c-6935-4437-8621-cd0cc7787601",
      "SOURCE,db-ABCDEFGHIJKLMNOP", "TARGET,db-ABCDEFGHIJKLMNOP"})
  void identifiesOnlyTheReportingEnvironment(final BlueGreenRole role, final String databaseId) throws SQLException {
    final Dialect dialect = databaseId.startsWith("db-") ? mock(RdsPgDialect.class) : mock(RdsMysqlDialect.class);
    when(mockPluginService.getDialect()).thenReturn(dialect);
    when(((BlueGreenDialect) dialect).isBlueGreenStatusAvailable(mockConnection)).thenReturn(true);
    when(((BlueGreenDialect) dialect).getBlueGreenStatusWithIdentityQuery()).thenReturn("SELECT with_identity");
    final String endpoint = "orders.abcdef123456.us-east-2.rds.amazonaws.com";
    final HostSpec urlHost = ConnectionUrlParser.parseHostPortPair(endpoint,
        () -> new HostSpecBuilder(new SimpleHostAvailabilityStrategy()));
    final Properties props = new Properties();
    props.setProperty("bgDropBlueConnectionsGraceMs", "10000");
    final BlueGreenStatusMonitor monitor = new BlueGreenStatusMonitor(
        role, "rds", urlHost, mockServicesContainer, props, Collections.emptyMap(), null);
    monitor.connection.set(mockConnection);
    monitor.connectionHostSpecCorrect.set(true);
    monitor.hostListProvider = mock(HostListProvider.class);
    monitor.startTopology = Collections.singletonList(urlHost);

    final ResultSet rows = mock(ResultSet.class);
    when(mockStatement.executeQuery()).thenReturn(rows);
    when(rows.next()).thenReturn(true, true, false);
    when(rows.getString("version")).thenReturn("1.0");
    when(rows.getString("endpoint")).thenReturn(endpoint, "orders-green.abcdef123456.us-east-2.rds.amazonaws.com");
    when(rows.getString("role")).thenReturn("BLUE_GREEN_DEPLOYMENT_SOURCE", "BLUE_GREEN_DEPLOYMENT_TARGET");
    when(rows.getString("status")).thenReturn("AVAILABLE");
    when(rows.getString("local_instance_id")).thenReturn(
        role == BlueGreenRole.SOURCE ? databaseId : null, role == BlueGreenRole.TARGET ? databaseId : null);
    monitor.collectStatus();

    final BlueGreenInterimStatus status = monitor.getInterimStatus();
    assertEquals("orders", status.startTopology.get(0).getHostId());
    assertEquals(1, status.getConnectionHosts().size());
    assertEquals(databaseId, status.getConnectionHosts().get(0).getHostId());
    assertEquals(Collections.singletonList(databaseId), status.availableInstanceIds);
    final OpenedConnectionTracker tracker = OpenedConnectionTracker.forBlueGreen(mockPluginService);
    final HostSpec tracked = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .copyFrom(urlHost).hostId(databaseId).build();
    try {
      tracker.populateOpenedConnectionQueue(tracked, mockConnection, false, "rds");
      final HostSpec otherSource = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
          .host("blue").hostId("distinct-source-id").build();
      tracker.startBlueGreenGrace("rds", 10000,
          role == BlueGreenRole.SOURCE ? status.getConnectionHosts() : Collections.singletonList(otherSource),
          role == BlueGreenRole.TARGET ? status.getConnectionHosts() : Collections.emptyList());
      assertEquals(role == BlueGreenRole.SOURCE, OpenedConnectionTracker.isBlueGreenCaptured(mockConnection, "rds"));
      assertEquals(role == BlueGreenRole.SOURCE ? endpoint : "orders-green.abcdef123456.us-east-2.rds.amazonaws.com",
          status.getConnectionHosts().get(0).getHost());
    } finally {
      OpenedConnectionTracker.releaseResources();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void missingIdentitySupportOrConflictingRoleRowsNeverCertifyGreen(final boolean unsupported) throws SQLException {
    final RdsMysqlDialect dialect = mock(RdsMysqlDialect.class);
    when(mockPluginService.getDialect()).thenReturn(dialect);
    when(dialect.isBlueGreenStatusAvailable(mockConnection)).thenReturn(true);
    when(dialect.getBlueGreenStatusWithIdentityQuery()).thenReturn("SELECT with_identity");
    when(dialect.getBlueGreenStatusQuery()).thenReturn("SELECT status_only");
    if (unsupported) {
      when(mockConnection.prepareStatement("SELECT with_identity")).thenThrow(new SQLException("unsupported"));
    }
    final Properties props = new Properties();
    props.setProperty("bgDropBlueConnectionsGraceMs", "1000");
    final BlueGreenStatusMonitor monitor = new BlueGreenStatusMonitor(
        BlueGreenRole.TARGET, "rds", productionHostSpec, mockServicesContainer, props, Collections.emptyMap(), null);
    monitor.connection.set(mockConnection);
    monitor.connectionHostSpecCorrect.set(true);
    monitor.hostListProvider = mock(HostListProvider.class);
    final ResultSet rows = mock(ResultSet.class);
    when(mockStatement.executeQuery()).thenReturn(rows);
    when(rows.next()).thenReturn(true, true, false);
    when(rows.getString("version")).thenReturn("1.0");
    when(rows.getString("endpoint")).thenReturn("orders.abcdef123456.us-east-2.rds.amazonaws.com",
        "orders-green.abcdef123456.us-east-2.rds.amazonaws.com");
    when(rows.getString("role")).thenReturn("BLUE_GREEN_DEPLOYMENT_SOURCE", "BLUE_GREEN_DEPLOYMENT_TARGET");
    when(rows.getString("status")).thenReturn("AVAILABLE");
    when(rows.getString("local_instance_id")).thenReturn("duplicated-id");
    monitor.collectStatus();
    final BlueGreenInterimStatus status = monitor.getInterimStatus();
    assertEquals(BlueGreenPhase.CREATED, status.blueGreenPhase);
    assertTrue(status.getConnectionHosts().isEmpty());
    assertNull(status.availableInstanceIds);
  }

  @Test
  void recoveryUsesAvailableRowsFromTheLatestSuccessfulPoll() throws SQLException {
    final RdsPgDialect dialect = mock(RdsPgDialect.class);
    when(mockPluginService.getDialect()).thenReturn(dialect);
    when(dialect.isBlueGreenStatusAvailable(mockConnection)).thenReturn(true);
    when(dialect.getBlueGreenStatusWithIdentityQuery()).thenReturn("SELECT with_identity");
    final Properties props = new Properties();
    props.setProperty("bgDropBlueConnectionsGraceMs", "200");
    final BlueGreenStatusMonitor monitor = new BlueGreenStatusMonitor(
        BlueGreenRole.SOURCE, "rds", productionHostSpec, mockServicesContainer, props, Collections.emptyMap(), null);
    monitor.connection.set(mockConnection);
    monitor.connectionHostSpecCorrect.set(true);
    monitor.hostListProvider = mock(HostListProvider.class);

    final ResultSet rows = mock(ResultSet.class);
    when(mockStatement.executeQuery()).thenReturn(rows);
    when(rows.next()).thenReturn(true, true, false, true, true, false);
    when(rows.getString("version")).thenReturn("1.0");
    final String writer = "orders.abcdef123456.us-east-2.rds.amazonaws.com";
    final String reader = "orders-reader.abcdef123456.us-east-2.rds.amazonaws.com";
    when(rows.getString("endpoint")).thenReturn(writer, reader, writer, reader);
    when(rows.getString("role")).thenReturn("BLUE_GREEN_DEPLOYMENT_SOURCE");
    when(rows.getString("status")).thenReturn("AVAILABLE", "AVAILABLE", "AVAILABLE", "SWITCHOVER_IN_PROGRESS");
    when(rows.getString("local_instance_id")).thenReturn("db-writer", null, null, "db-reader");
    monitor.collectStatus();
    assertEquals(Collections.singletonList("db-writer"), monitor.getInterimStatus().availableInstanceIds);

    monitor.collectStatus();
    final BlueGreenInterimStatus current = monitor.getInterimStatus();
    assertEquals(1, current.getConnectionHosts().size());
    assertEquals(Collections.emptyList(), current.availableInstanceIds);

    monitor.connection.set(null);
    monitor.collectStatus();
    assertNull(monitor.getInterimStatus().availableInstanceIds);
  }

  /** A monitor connected to the application's endpoint, which has not chosen its cluster yet. */
  private BlueGreenStatusMonitor newMonitor() {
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
}
