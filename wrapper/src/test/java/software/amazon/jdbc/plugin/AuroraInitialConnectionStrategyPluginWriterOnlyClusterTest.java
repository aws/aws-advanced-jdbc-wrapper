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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;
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
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.ImportantEventService;
import software.amazon.jdbc.util.SqlState;

class AuroraInitialConnectionStrategyPluginWriterOnlyClusterTest {

  private static final String READER_ENDPOINT =
      "mycluster.cluster-ro-abcdefghijkl.eu-central-1.rds.amazonaws.com";
  private static final String WRITER_ENDPOINT =
      "mycluster.cluster-abcdefghijkl.eu-central-1.rds.amazonaws.com";
  private static final String WRITER_INSTANCE =
      "mycluster-0.abcdefghijkl.eu-central-1.rds.amazonaws.com";
  private static final String READER_INSTANCE =
      "mycluster-1.abcdefghijkl.eu-central-1.rds.amazonaws.com";

  @Mock private FullServicesContainer servicesContainer;
  @Mock private PluginService pluginService;
  @Mock private ImportantEventService importantEventService;
  @Mock private Dialect dialect;
  @Mock private Connection connection;
  @Mock private HostListProvider hostListProvider;

  private AutoCloseable closeable;
  private AuroraInitialConnectionStrategyPlugin plugin;

  private static HostSpec host(final String name, final HostRole role) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host(name).port(5432).role(role).build();
  }

  @BeforeEach
  void setUp() throws SQLException {
    this.closeable = MockitoAnnotations.openMocks(this);
    when(this.servicesContainer.getPluginService()).thenReturn(this.pluginService);
    when(this.servicesContainer.getImportantEventService()).thenReturn(this.importantEventService);
    when(this.pluginService.getDialect()).thenReturn(this.dialect);
    when(this.pluginService.getHostListProvider()).thenReturn(this.hostListProvider);
    when(this.dialect.filterAvailableHosts(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
    when(this.pluginService.acceptsStrategy(any(), anyString())).thenReturn(true);
    when(this.pluginService.getHostSpecByStrategy(any(), any(), anyString())).thenThrow(new SQLException("no host"));

    final Properties props = new Properties();
    props.setProperty("openConnectionRetryTimeoutMs", "100");
    props.setProperty("openConnectionRetryIntervalMs", "5");
    this.plugin = new AuroraInitialConnectionStrategyPlugin(this.servicesContainer, props);
  }

  @AfterEach
  void tearDown() throws Exception {
    this.closeable.close();
  }

  private Connection connectThroughReaderEndpoint(final HostSpec readerEndpoint) throws SQLException {
    return this.plugin.connect(
        "jdbc:aws-wrapper:postgresql:", readerEndpoint, new Properties(), true, () -> this.connection);
  }

  private void hostList(final HostSpec... hosts) {
    when(this.pluginService.getAllHosts()).thenReturn(Arrays.asList(hosts));
    when(this.pluginService.getHosts()).thenReturn(Arrays.asList(hosts));
  }

  @Test
  void test_expiredTopologyCache_writerAcceptedThroughReaderEndpoint() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(readerEndpoint);
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    final Connection result = this.connectThroughReaderEndpoint(readerEndpoint);

    assertSame(this.connection, result);
    verify(this.pluginService).setRoutedHostSpec(readerEndpoint);
  }

  @Test
  void test_writerOnlyTopology_writerAcceptedThroughReaderEndpoint() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(host(WRITER_INSTANCE, HostRole.WRITER));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertSame(this.connection, this.connectThroughReaderEndpoint(readerEndpoint));
  }

  @Test
  void test_topologyWithReaderInstance_writerRejectedThroughReaderEndpoint() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    final SQLException ex = assertThrows(SQLException.class, () -> this.connectThroughReaderEndpoint(readerEndpoint));

    assertEquals(SqlState.TIMEOUT_EXPIRED.getState(), ex.getSQLState());
    verify(this.pluginService, never()).setRoutedHostSpec(any());
  }

  @Test
  void test_topologyWithReaderInstanceAndPlaceholder_writerRejectedThroughReaderEndpoint() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(readerEndpoint, host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertThrows(SQLException.class, () -> this.connectThroughReaderEndpoint(readerEndpoint));
    verify(this.pluginService, never()).setRoutedHostSpec(any());
  }

  @Test
  void test_readerConnection_acceptedThroughReaderEndpoint() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.READER);

    assertSame(this.connection, this.connectThroughReaderEndpoint(readerEndpoint));
    verify(this.pluginService).setRoutedHostSpec(readerEndpoint);
  }

  @Test
  void test_hasReaders_emptyListHasNoReaders() {
    assertFalse(this.plugin.hasReaders(Collections.emptyList(), host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_writerOnlyHasNoReaders() {
    assertFalse(this.plugin.hasReaders(
        Collections.singletonList(host(WRITER_INSTANCE, HostRole.WRITER)), host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_readerInstanceIsAReader() {
    assertTrue(this.plugin.hasReaders(
        Arrays.asList(host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER)),
        host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_originalEndpointIsNotAReader() {
    assertFalse(this.plugin.hasReaders(
        Collections.singletonList(host(READER_ENDPOINT, HostRole.READER)), host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_originalEndpointComparisonIgnoresCase() {
    assertFalse(this.plugin.hasReaders(
        Collections.singletonList(host(READER_ENDPOINT.toUpperCase(), HostRole.READER)),
        host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_originalEndpointAmongReaderInstancesStillFindsTheReader() {
    assertTrue(this.plugin.hasReaders(
        Arrays.asList(host(READER_ENDPOINT, HostRole.READER), host(READER_INSTANCE, HostRole.READER)),
        host(READER_ENDPOINT, HostRole.READER)));
  }

  @Test
  void test_hasReaders_customDomainInstanceDifferentFromOriginalIsAReader() {
    assertTrue(this.plugin.hasReaders(
        Collections.singletonList(host("db-1.internal.example.com", HostRole.READER)),
        host("db-reader.internal.example.com", HostRole.READER)));
  }

  @Test
  void test_hasReaders_withoutPlaceholderEveryReaderCounts() {
    assertTrue(this.plugin.hasReaders(Collections.singletonList(host(READER_ENDPOINT, HostRole.READER))));
    assertFalse(this.plugin.hasReaders(Collections.singletonList(host(WRITER_INSTANCE, HostRole.WRITER))));
  }

  @Test
  void test_placeholderOnly_liveTopologyHasReaders_writerRejected() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(readerEndpoint);
    when(this.hostListProvider.getCurrentTopology(any(), any())).thenReturn(
        Arrays.asList(host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER)));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    final SQLException ex = assertThrows(SQLException.class, () -> this.connectThroughReaderEndpoint(readerEndpoint));

    assertEquals(SqlState.TIMEOUT_EXPIRED.getState(), ex.getSQLState());
    verify(this.pluginService, never()).setRoutedHostSpec(any());
  }

  @Test
  void test_placeholderOnly_liveTopologyHasOnlyWriter_writerAccepted() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(readerEndpoint);
    when(this.hostListProvider.getCurrentTopology(any(), any()))
        .thenReturn(Collections.singletonList(host(WRITER_INSTANCE, HostRole.WRITER)));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertSame(this.connection, this.connectThroughReaderEndpoint(readerEndpoint));
  }

  @Test
  void test_placeholderOnly_liveTopologyUnavailable_writerAccepted() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(readerEndpoint);
    when(this.hostListProvider.getCurrentTopology(any(), any())).thenThrow(new SQLException("query failed"));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertSame(this.connection, this.connectThroughReaderEndpoint(readerEndpoint));
  }

  @Test
  void test_topologyWithInstances_liveTopologyIsNotQueried() throws SQLException {
    final HostSpec readerEndpoint = host(READER_ENDPOINT, HostRole.READER);
    this.hostList(host(WRITER_INSTANCE, HostRole.WRITER), host(READER_INSTANCE, HostRole.READER));
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertThrows(SQLException.class, () -> this.connectThroughReaderEndpoint(readerEndpoint));
    verify(this.hostListProvider, never()).getCurrentTopology(any(), any());
  }

  @Test
  void test_instanceUrl_readerInStaleTopologyIsStillAReader() throws SQLException {
    final Properties props = new Properties();
    props.setProperty("verifyOpenedConnectionType", "reader");
    props.setProperty("openConnectionRetryTimeoutMs", "100");
    props.setProperty("openConnectionRetryIntervalMs", "5");
    final AuroraInitialConnectionStrategyPlugin instancePlugin =
        new AuroraInitialConnectionStrategyPlugin(this.servicesContainer, props);
    final HostSpec instance = host(READER_INSTANCE, HostRole.READER);
    this.hostList(host(WRITER_INSTANCE, HostRole.WRITER), instance);
    when(this.pluginService.getHostRole(this.connection)).thenReturn(HostRole.WRITER);

    assertThrows(
        SQLException.class,
        () -> instancePlugin.connect("jdbc:aws-wrapper:postgresql:", instance, props, true, () -> this.connection));
    verify(this.pluginService, never()).setRoutedHostSpec(any());
  }
}
