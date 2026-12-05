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

package software.amazon.jdbc.targetdriverdialect;

import com.mysql.cj.exceptions.CJException;
import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.jdbc.MysqlDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import javax.sql.CommonDataSource;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

public class MysqlConnectorJDriverHelper {

  private static final Logger LOGGER =
      Logger.getLogger(MysqlConnectorJDriverHelper.class.getName());

  // MysqlDataSource#setDatabaseName/#setUser/#setPassword are declared with @NonNull parameters in
  // the driver stubs, but they accept null (meaning "no value configured"). The wrapper properties
  // may legitimately be null here, so the possibly-null arguments are safe.
  @SuppressWarnings("argument")
  public void prepareDataSource(
      final @NonNull DataSource dataSource,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props) throws SQLException {

    if (!(dataSource instanceof MysqlDataSource)) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, Messages.get(
          "TargetDriverDialectManager.unexpectedClass",
          new Object[] {
              "com.mysql.cj.jdbc.MysqlDataSource, com.mysql.cj.jdbc.MysqlConnectionPoolDataSource",
              dataSource.getClass().getName()}));
    }

    final MysqlDataSource baseDataSource = (MysqlDataSource) dataSource;

    baseDataSource.setDatabaseName(PropertyDefinition.DATABASE.getString(props));
    baseDataSource.setUser(PropertyDefinition.USER.getString(props));
    baseDataSource.setPassword(PropertyDefinition.PASSWORD.getString(props));
    baseDataSource.setServerName(hostSpec.getHost());

    if (hostSpec.isPortSpecified()) {
      baseDataSource.setPortNumber(hostSpec.getPort());
    }

    Integer loginTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.LOGIN_TIMEOUT);
    if (loginTimeout != null) {
      baseDataSource.setLoginTimeout((int) TimeUnit.MILLISECONDS.toSeconds(loginTimeout));
    }

    // keep unknown properties (the ones that don't belong to AWS Wrapper Driver)
    // and try to apply them to data source
    PropertyDefinition.removeAllExcept(props,
        PropertyDefinition.USER.name,
        PropertyDefinition.PASSWORD.name,
        PropertyDefinition.TCP_KEEP_ALIVE.name,
        PropertyDefinition.SOCKET_TIMEOUT.name,
        PropertyDefinition.CONNECT_TIMEOUT.name);

    PropertyUtils.applyProperties(dataSource, props);
  }

  /**
   * Applies the AWS Wrapper TCP keep-alive and timeout properties to a MySQL Connector/J data source
   * (including {@code MysqlXADataSource}). Connector/J expresses connect/socket timeouts in
   * milliseconds, the same unit as the corresponding wrapper properties, so the values are passed
   * through unchanged. Non-Connector/J data sources are left untouched.
   *
   * @param dataSource the target data source to configure.
   * @param props      the connection properties.
   * @throws SQLException if a setting cannot be applied to the data source.
   */
  public void prepareTargetDataSource(
      final @NonNull CommonDataSource dataSource, final @NonNull Properties props) throws SQLException {

    if (!(dataSource instanceof MysqlDataSource)) {
      return;
    }
    final MysqlDataSource mysqlDataSource = (MysqlDataSource) dataSource;

    final Boolean tcpKeepAlive = PropertyUtils.getBooleanPropertyValue(props, PropertyDefinition.TCP_KEEP_ALIVE);
    if (tcpKeepAlive != null) {
      mysqlDataSource.setTcpKeepAlive(tcpKeepAlive);
    }

    final Integer loginTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.LOGIN_TIMEOUT);
    if (loginTimeout != null) {
      mysqlDataSource.setLoginTimeout((int) TimeUnit.MILLISECONDS.toSeconds(loginTimeout));
    }

    final Integer connectTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.CONNECT_TIMEOUT);
    if (connectTimeout != null) {
      mysqlDataSource.setConnectTimeout(connectTimeout);
    }

    final Integer socketTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.SOCKET_TIMEOUT);
    if (socketTimeout != null) {
      mysqlDataSource.setSocketTimeout(socketTimeout);
    }
  }

  public boolean isDriverRegistered() throws SQLException {
    return Collections.list(DriverManager.getDrivers())
        .stream()
        .filter(x -> x instanceof com.mysql.cj.jdbc.Driver)
        .map(x -> true)
        .findAny()
        .orElse(false);
  }

  public void registerDriver() throws SQLException {
    try {
      DriverManager.registerDriver(new com.mysql.cj.jdbc.Driver());
    } catch (SQLException e) {
      throw SqlExceptionFactory.create(
          SqlState.GENERAL_ERROR, Messages.get("MysqlConnectorJDriverHelper.canNotRegister"), e);
    }
  }

  // CJException#getSQLState may return null and no SQL state is available for non-CJExceptions, so
  // this method can legitimately return null. Callers guard the result (e.g. StringUtils.isNullOrEmpty),
  // and the return type is kept non-null here to match the TargetDriverDialect.getSQLState contract,
  // which stays non-null in this pilot scope to avoid cascading findings into the exception handlers.
  @SuppressWarnings("return")
  public String getSQLState(final Throwable throwable) {
    return throwable instanceof CJException ? ((CJException) throwable).getSQLState() : null;
  }

  /**
   * Reads the transaction status Connector/J recorded from the last server packet, held as the
   * {@code SERVER_STATUS_IN_TRANS} flag on the session's {@code ServerSession}. No round trip is
   * made. Returns {@code null} if the status cannot be reached, in which case the caller keeps
   * using its own tracking.
   *
   * @param connection the target driver connection to inspect.
   * @return what Connector/J reports, or {@code null} if it cannot be reached.
   */
  public @Nullable Boolean isInTransaction(final @NonNull Connection connection) {
    try {
      // A closed connection reports nothing. ConnectionImpl keeps the status flags from the last
      // query after close (COM_QUIT does not clear them), and its isWrapperFor does not reject a
      // closed connection. A pooled connection handed back to its pool (HikariCP, c3p0) is closed
      // from the caller's view too, and must not report the state of whoever uses the physical
      // connection next. isClosed is answered from the session's own flag, without a round trip.
      if (connection.isClosed() || !connection.isWrapperFor(JdbcConnection.class)) {
        return null;
      }
      return connection.unwrap(JdbcConnection.class)
          .getSession().getServerSession().inTransactionOnServer();
    } catch (final SQLException e) {
      return null;
    } catch (final RuntimeException e) {
      // The session reaches its ServerSession through the protocol, which a concurrent forceClose
      // releases, so the chain can fail outside the JDBC contract once the connection is torn down.
      return null;
    }
  }
}
