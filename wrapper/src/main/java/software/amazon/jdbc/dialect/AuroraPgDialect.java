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

package software.amazon.jdbc.dialect;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.hostlistprovider.AuroraTopologyUtils;
import software.amazon.jdbc.hostlistprovider.RdsHostListProvider;
import software.amazon.jdbc.hostlistprovider.TopologyUtils;
import software.amazon.jdbc.util.DriverInfo;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StringUtils;

public class AuroraPgDialect extends PgDialect implements TopologyDialect, AuroraLimitlessDialect, BlueGreenDialect {

  protected static final String AURORA_UTILS_EXIST_QUERY =
      "SELECT (setting OPERATOR(pg_catalog.~~) '%aurora_stat_utils%') AS aurora_stat_utils "
          + "FROM pg_catalog.pg_settings "
          + "WHERE name OPERATOR(pg_catalog.=) 'rds.extensions'";
  protected static final String TOPOLOGY_EXISTS_QUERY = "SELECT 1 FROM pg_catalog.aurora_replica_status() LIMIT 1";
  protected static final String TOPOLOGY_QUERY =
      "SELECT SERVER_ID, CASE WHEN SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, "
          + "CPU, COALESCE(REPLICA_LAG_IN_MSEC, 0), LAST_UPDATE_TIMESTAMP "
          + "FROM pg_catalog.aurora_replica_status() "
          // filter out instances that haven't been updated in the last 5 minutes
          + "WHERE EXTRACT("
          + "EPOCH FROM(pg_catalog.NOW() OPERATOR(pg_catalog.-) LAST_UPDATE_TIMESTAMP)) OPERATOR(pg_catalog.<=) 300 "
          + "OR SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' "
          + "OR LAST_UPDATE_TIMESTAMP IS NULL";

  protected static final String INSTANCE_ID_QUERY =
      "SELECT pg_catalog.aurora_db_instance_identifier(), pg_catalog.aurora_db_instance_identifier()";
  protected static final String WRITER_ID_QUERY =
      "SELECT SERVER_ID FROM pg_catalog.aurora_replica_status() "
          + "WHERE SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' "
          + "AND SERVER_ID OPERATOR(pg_catalog.=) pg_catalog.aurora_db_instance_identifier()";

  protected static final String LIMITLESS_ROUTER_ENDPOINT_QUERY =
      "select router_endpoint, load from pg_catalog.aurora_limitless_router_endpoints()";

  protected static final String BG_TOPOLOGY_EXISTS_QUERY =
      "SELECT 'pg_catalog.get_blue_green_fast_switchover_metadata'::pg_catalog.regproc";
  protected static final String BG_STATUS_QUERY =
      "SELECT * FROM "
          + "pg_catalog.get_blue_green_fast_switchover_metadata('aws_jdbc_driver-" + DriverInfo.DRIVER_VERSION + "')";

  private static final String OPTIONS_PROPERTY = "options";

  private static final Logger LOGGER = Logger.getLogger(AuroraPgDialect.class.getName());

  @Override
  public boolean isDialect(final Connection connection) {
    if (!super.isDialect(connection)) {
      return false;
    }

    boolean hasExtensions = false;
    try (Statement stmt = connection.createStatement();
         ResultSet rs = stmt.executeQuery(AURORA_UTILS_EXIST_QUERY)) {
      if (!rs.next()) {
        return false;
      }

      final boolean auroraUtils = rs.getBoolean("aurora_stat_utils");
      LOGGER.finest(() -> Messages.get("AuroraPgDialect.auroraUtils", new Object[] {auroraUtils}));
      if (auroraUtils) {
        hasExtensions = true;
      }
    } catch (SQLException ex) {
      return false;
    }

    if (!hasExtensions) {
      return false;
    }

    return dialectUtils.checkExistenceQueries(connection, TOPOLOGY_EXISTS_QUERY);
  }

  @Override
  public List<String> getDialectUpdateCandidates() {
    return Arrays.asList(DialectCodes.GLOBAL_AURORA_PG,
        DialectCodes.RDS_MULTI_AZ_PG_CLUSTER,
        DialectCodes.RDS_PG);
  }

  @Override
  public HostListProviderSupplier getHostListProviderSupplier() {
    return (properties, initialUrl, servicesContainer) -> {
      final TopologyUtils topologyUtils =
          new AuroraTopologyUtils(this, servicesContainer.getPluginService().getHostSpecBuilder());
      return new RdsHostListProvider(topologyUtils, properties, initialUrl, servicesContainer);
    };
  }

  @Override
  public String getTopologyQuery() {
    return TOPOLOGY_QUERY;
  }

  @Override
  public @Nullable Pair<@Nullable String, @Nullable String> getHostId(Connection connection) throws SQLException {
    return this.dialectUtils.getInstanceId(connection, INSTANCE_ID_QUERY);
  }

  @Override
  public String getWriterIdQuery() {
    return WRITER_ID_QUERY;
  }

  @Override
  public String getLimitlessRouterEndpointQuery() {
    return LIMITLESS_ROUTER_ENDPOINT_QUERY;
  }

  @Override
  public boolean isBlueGreenStatusAvailable(final Connection connection) {
    return dialectUtils.checkExistenceQueries(connection, BG_TOPOLOGY_EXISTS_QUERY);
  }

  @Override
  public String getBlueGreenStatusQuery() {
    return BG_STATUS_QUERY;
  }

  @Override
  public void prepareConnectProperties(
      final @NonNull Properties connectProperties,
      final @NonNull String protocol,
      final @NonNull HostSpec hostSpec) {
    final @Nullable String pluginCodes =
        connectProperties.getProperty(ConnectionPluginManager.EFFECTIVE_PLUGIN_CODES_PROPERTY);
    connectProperties.remove(ConnectionPluginManager.EFFECTIVE_PLUGIN_CODES_PROPERTY);
    if (!this.dialectUtils.isConnectionMetadataEnabled(connectProperties, hostSpec)) {
      return;
    }
    final String driverInfoOption = String.format(
        "-c aurora.connection_str=_d:aws_jdbc_wrapper,_v:%s,_p:%s",
        DriverInfo.DRIVER_VERSION,
        pluginCodes);
    connectProperties.setProperty("options",
        connectProperties.getProperty("options") == null
            ? driverInfoOption
            : connectProperties.getProperty("options") + " " + driverInfoOption);
  }

  @Override
  public void prepareConnectProperties(
      final @NonNull Properties connectProperties,
      final @NonNull String protocol,
      final @NonNull HostSpec hostSpec,
      final boolean propertiesInUrl) {

    this.prepareConnectProperties(connectProperties, protocol, hostSpec);
    if (propertiesInUrl) {
      final String options = connectProperties.getProperty(OPTIONS_PROPERTY);
      if (options != null) {
        // pgjdbc URL-decodes query values, so encode the value to make the server receive it unchanged.
        connectProperties.setProperty(OPTIONS_PROPERTY, StringUtils.encode(options));
      }
    }
  }

  @Override
  public boolean isTopologyQueryUnsupported(final SQLException error) {
    // The server has no aurora_replica_status(), or it is a cluster group router, which rejects the query.
    return SqlState.UNDEFINED_FUNCTION.matches(error)
        || SqlState.FEATURE_NOT_SUPPORTED.matches(error);
  }
}
