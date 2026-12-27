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
import java.util.List;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.exceptions.MultiAzDbClusterPgExceptionHandler;
import software.amazon.jdbc.hostlistprovider.MultiAzTopologyUtils;
import software.amazon.jdbc.hostlistprovider.RdsHostListProvider;
import software.amazon.jdbc.hostlistprovider.TopologyUtils;
import software.amazon.jdbc.util.DriverInfo;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlState;

public class MultiAzClusterPgDialect extends PgDialect implements MultiAzClusterDialect {

  protected static final String IS_RDS_CLUSTER_QUERY =
      "SELECT multi_az_db_cluster_source_dbi_resource_id FROM rds_tools.multi_az_db_cluster_source_dbi_resource_id()";
  protected static final String TOPOLOGY_QUERY =
      "SELECT id, endpoint, port FROM rds_tools.show_topology('aws_jdbc_driver-" + DriverInfo.DRIVER_VERSION + "')";

  // This query returns both instanceId and instanceName.
  // For example: "db-WQFQKBTL2LQUPIEFIFBGENS4ZQ", "test-multiaz-instance-1"
  protected static final String INSTANCE_ID_QUERY =
      "SELECT id, SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint))"
      + " FROM rds_tools.show_topology()"
      + " WHERE id OPERATOR(pg_catalog.=) rds_tools.dbi_resource_id()";
  // For reader instances, this query should return a writer instance ID.
  // For a writer instance, this query should return no data.
  protected static final String WRITER_ID_QUERY =
      "SELECT multi_az_db_cluster_source_dbi_resource_id FROM rds_tools.multi_az_db_cluster_source_dbi_resource_id()"
          + " WHERE multi_az_db_cluster_source_dbi_resource_id OPERATOR(pg_catalog.!=)"
          + " (SELECT dbi_resource_id FROM rds_tools.dbi_resource_id())";
  protected static final String WRITER_ID_QUERY_COLUMN_NAME = "multi_az_db_cluster_source_dbi_resource_id";

  private static MultiAzDbClusterPgExceptionHandler exceptionHandler;

  @Override
  public boolean isDialect(final Connection connection) {
    try (Statement stmt = connection.createStatement();
         ResultSet rs = stmt.executeQuery(IS_RDS_CLUSTER_QUERY)) {
      return rs.next() && rs.getString(1) != null;
    } catch (final SQLException ex) {
      return false;
    }
  }

  @Override
  public @Nullable List</* dialect code */ String> getDialectUpdateCandidates() {
    return null;
  }

  @Override
  public ExceptionHandler getExceptionHandler() {
    if (exceptionHandler == null) {
      exceptionHandler = new MultiAzDbClusterPgExceptionHandler();
    }
    return exceptionHandler;
  }

  @Override
  public HostListProviderSupplier getHostListProviderSupplier() {
    return (properties, initialUrl, servicesContainer) -> {
      final PluginService pluginService = servicesContainer.getPluginService();
      final TopologyUtils topologyUtils = new MultiAzTopologyUtils(this, pluginService.getHostSpecBuilder());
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
  public String getWriterIdColumnName() {
    return WRITER_ID_QUERY_COLUMN_NAME;
  }

  @Override
  public boolean isTopologyQueryUnsupported(final SQLException error) {
    // The server has no rds_tools schema, the schema has no show_topology(), or the server does not support the query.
    return SqlState.INVALID_SCHEMA_NAME.matches(error)
        || SqlState.UNDEFINED_FUNCTION.matches(error)
        || SqlState.FEATURE_NOT_SUPPORTED.matches(error);
  }
}
