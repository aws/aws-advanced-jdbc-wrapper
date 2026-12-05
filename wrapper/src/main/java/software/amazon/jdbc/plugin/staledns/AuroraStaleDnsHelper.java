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

package software.amazon.jdbc.plugin.staledns;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.NodeChangeOptions;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

public class AuroraStaleDnsHelper {

  private static final Logger LOGGER = Logger.getLogger(AuroraStaleDnsHelper.class.getName());

  public static final AwsWrapperProperty SKIP_INACTIVE_WRITER_CLUSTER_CHECK =
      new AwsWrapperProperty(
          "skipInactiveWriterClusterEndpointCheck", "false",
          "Allows to avoid connection check for inactive cluster writer endpoint.");

  private final PluginService pluginService;
  private final TelemetryFactory telemetryFactory;
  private final @Nullable TelemetryCounter staleDNSDetectedCounter;

  private final RdsUtils rdsUtils = new RdsUtils();

  private @Nullable HostSpec writerHostSpec = null;

  static {
    PropertyDefinition.registerPluginProperties(AuroraStaleDnsHelper.class);
  }

  public AuroraStaleDnsHelper(final PluginService pluginService) {
    this.pluginService = pluginService;
    this.telemetryFactory = pluginService.getTelemetryFactory();
    this.staleDNSDetectedCounter = this.telemetryFactory.createCounter("staleDNS.stale.detected");
  }

  public @Nullable Connection getVerifiedConnection(
      final boolean isInitialConnection,
      final HostListProviderService hostListProviderService,
      final HostSpec hostSpec,
      final Properties props,
      final JdbcCallable<Connection, SQLException> connectFunc) throws SQLException {

    final RdsUrlType type = this.rdsUtils.identifyRdsType(hostSpec.getHost());

    if (type != RdsUrlType.RDS_WRITER_CLUSTER
        && type != RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER) {
      // It's not a writer cluster endpoint. Continue with a normal workflow.
      return connectFunc.call();
    }

    if (type == RdsUrlType.RDS_WRITER_CLUSTER) {
      final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
      if (writer != null && this.rdsUtils.isRdsInstance(writer.getHost())) {
        if (isInitialConnection
            && SKIP_INACTIVE_WRITER_CLUSTER_CHECK.getBoolean(props)
            && !this.rdsUtils.isSameRegion(writer.getHost(), hostSpec.getHost())) {
          // The cluster writer endpoint belongs to a different region than the current writer region.
          // It means that the cluster is Aurora Global Database and cluster writer endpoint is in secondary region.
          // In this case the cluster writer endpoint is in inactive state and doesn't represent the current writer
          // so any connection check should be skipped.
          // Continue with a normal workflow.
          return connectFunc.call();
        }
      } else {
        // No writer is available. It could be the case with the first connection when topology isn't yet available.
        // Continue with a normal workflow.
        return connectFunc.call();
      }
    }

    final Connection conn = connectFunc.call();

    final boolean isConnectedToReader = this.pluginService.getHostRole(conn) == HostRole.READER;
    if (isConnectedToReader) {
      // This is if-statement is only reached if the connection url is a writer cluster endpoint.
      // If the new connection resolves to a reader instance, this means the topology is outdated.
      // Force refresh to update the topology.
      this.pluginService.forceRefreshHostList();
    } else {
      this.pluginService.refreshHostList();
    }

    // Uncomment this line when debugging
    //LOGGER.finest(() -> LogUtils.logTopology(this.pluginService.getAllHosts()));

    if (this.writerHostSpec == null) {
      final HostSpec writerCandidate = Utils.getWriter(this.pluginService.getAllHosts());
      if (writerCandidate != null && this.rdsUtils.isRdsClusterDns(writerCandidate.getHost())) {
        // Topology has not resolved to instance-level DNS yet — stale DNS detection
        // cannot be performed (no instance IP to compare against).
        if (isConnectedToReader) {
          // Stale DNS: cluster writer endpoint resolved to a reader node.
          // Close the bad connection and throw so the connection pool retries.
          try {
            conn.close();
          } catch (final SQLException ex) {
            // ignore
          }
          LOGGER.finest(() -> Messages.get("AuroraStaleDnsHelper.staleDnsDetected",
                  new Object[]{writerCandidate}));

          // The caller will handle this result and retry or fail.
          return null;
        }
        // Connected to a writer — the connection is valid, topology just lagging.
        return conn;
      }
      this.writerHostSpec = writerCandidate;
    }

    LOGGER.finest(() -> Messages.get("AuroraStaleDnsHelper.writerHostSpec",
        new Object[]{this.writerHostSpec}));

    final HostSpec writerHost = this.writerHostSpec;
    if (writerHost == null) {
      return conn;
    }

    if (isConnectedToReader) {
      // Reconnect to writer host if current connection is reader.

      LOGGER.fine(() -> Messages.get("AuroraStaleDnsHelper.staleDnsDetected",
          new Object[]{writerHost}));
      if (this.staleDNSDetectedCounter != null) {
        staleDNSDetectedCounter.inc();
      }

      final List<HostSpec> allowedHosts = this.pluginService.getHosts();
      if (!Utils.containsHostAndPort(allowedHosts, writerHost.getHostAndPort())) {
        throw SqlExceptionFactory.create(SqlState.CONNECTION_UNABLE_TO_CONNECT,
            Messages.get("AuroraStaleDnsHelper.currentWriterNotAllowed",
                new Object[] {
                    writerHost.getHostAndPort(),
                    LogUtils.logTopology(allowedHosts, "")})
        );
      }

      // The host recorded for the stale connection must not be reused for the writer connection.
      this.pluginService.setRoutedHostSpec(null);
      final Connection writerConn = this.pluginService.connect(writerHost, props);
      if (isInitialConnection) {
        this.pluginService.setRoutedHostSpec(writerHost);
        hostListProviderService.setInitialConnectionHostSpec(writerHost);
      }

      if (conn != null) {
        try {
          conn.close();
        } catch (final SQLException ex) {
          // ignore
        }
        return writerConn;
      }
    }

    return conn;
  }

  public void notifyNodeListChanged(final Map<String, EnumSet<NodeChangeOptions>> changes) {
    final HostSpec writerHost = this.writerHostSpec;
    if (writerHost == null) {
      return;
    }

    for (final Map.Entry<String, EnumSet<NodeChangeOptions>> entry : changes.entrySet()) {
      LOGGER.finest(() -> String.format("[%s]: %s", entry.getKey(), entry.getValue()));
      if (entry.getKey().equals(writerHost.getUrl())
          && entry.getValue().contains(NodeChangeOptions.PROMOTED_TO_READER)) {
        LOGGER.finest(() -> Messages.get("AuroraStaleDnsHelper.reset"));
        this.writerHostSpec = null;
        return;
      }
    }
  }
}
