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
import java.util.EnumSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.exceptions.MySQLExceptionHandler;
import software.amazon.jdbc.hostlistprovider.ConnectionStringHostListProvider;
import software.amazon.jdbc.plugin.failover.FailoverRestriction;
import software.amazon.jdbc.util.DriverInfo;
import software.amazon.jdbc.util.Pair;

public class MysqlDialect implements Dialect {

  protected static final String VERSION_QUERY = "SHOW VARIABLES LIKE 'version_comment'";
  protected static final String HOST_ID_EXPRESSION = "CONCAT(@@hostname, ':', @@port)";
  protected static final String HOST_ALIAS_QUERY = "SELECT " + HOST_ID_EXPRESSION + " AS host_alias";
  // For regular MySQL connections, the host value in a HostSpec comes from the connection string.
  // Use host_id to match a connection to a HostSpec.
  protected static final String HOST_ID_QUERY =
      "SELECT @@hostname AS host, " + HOST_ID_EXPRESSION + " AS host_id";
  protected static final String IS_READER_QUERY = "SELECT @@read_only";
  // The server sends this code with SQLState 42000, which also covers syntax and access errors.
  protected static final int ER_NOT_SUPPORTED_YET = 1235;

  private static MySQLExceptionHandler mySQLExceptionHandler;
  private static final EnumSet<FailoverRestriction> NO_FAILOVER_RESTRICTIONS =
      EnumSet.noneOf(FailoverRestriction.class);
  private static final List<String> dialectUpdateCandidates = Arrays.asList(
      DialectCodes.GLOBAL_AURORA_MYSQL,
      DialectCodes.AURORA_MYSQL,
      DialectCodes.RDS_MULTI_AZ_MYSQL_CLUSTER,
      DialectCodes.RDS_MYSQL
  );

  protected final DialectUtils dialectUtils = new DialectUtils();

  @Override
  public boolean isDialect(final Connection connection) {
    try (Statement stmt = connection.createStatement();
         ResultSet rs = stmt.executeQuery(VERSION_QUERY)) {
      while (rs.next()) {
        final String columnValue = rs.getString(2);
        if (columnValue != null && columnValue.toLowerCase().contains("mysql")) {
          return true;
        }
      }
    } catch (final SQLException ex) {
      return false;
    }

    return false;
  }

  @Override
  public int getDefaultPort() {
    return 3306;
  }

  @Override
  public @Nullable List<String> getDialectUpdateCandidates() {
    return dialectUpdateCandidates;
  }

  @Override
  public ExceptionHandler getExceptionHandler() {
    if (mySQLExceptionHandler == null) {
      mySQLExceptionHandler = new MySQLExceptionHandler();
    }
    return mySQLExceptionHandler;
  }

  public HostListProviderSupplier getHostListProviderSupplier() {
    return (properties, initialUrl, servicesContainer) ->
        new ConnectionStringHostListProvider(
            properties, initialUrl, servicesContainer.getHostListProviderService());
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
    final String connectionAttributes = String.format(
        "_d:aws_jdbc_wrapper,_v:%s,_p:%s",
        DriverInfo.DRIVER_VERSION,
        pluginCodes);
    connectProperties.setProperty("connectionAttributes",
        connectProperties.getProperty("connectionAttributes") == null
            ? connectionAttributes
            : connectProperties.getProperty("connectionAttributes") + "," + connectionAttributes);
  }

  @Override
  public EnumSet<FailoverRestriction> getFailoverRestrictions() {
    return NO_FAILOVER_RESTRICTIONS;
  }

  @Override
  public String getServerVersionQuery() {
    return VERSION_QUERY;
  }

  @Override
  public HostRole getHostRole(Connection conn) throws SQLException {
    return this.dialectUtils.getHostRole(conn, IS_READER_QUERY);
  }

  @Override
  public @Nullable Pair<@Nullable String, @Nullable String> getHostId(Connection connection) throws SQLException {
    return this.dialectUtils.getInstanceId(connection, HOST_ID_QUERY);
  }

  @Override
  public String getHostAliasQuery() {
    return HOST_ALIAS_QUERY;
  }
}
