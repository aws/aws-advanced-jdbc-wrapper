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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;
import java.util.logging.Logger;
import javax.sql.CommonDataSource;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.TransactionState;
import org.postgresql.ds.common.BaseDataSource;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

public class PgDriverHelper {

  private static final Logger LOGGER =
      Logger.getLogger(PgDriverHelper.class.getName());

  private static final String DS_CLASS_NAME =
      org.postgresql.ds.PGSimpleDataSource.class.getName();

  private static final String DS_POOLED_CLASS_NAME =
      org.postgresql.ds.PGConnectionPoolDataSource.class.getName();

  public void prepareDataSource(
      final @NonNull DataSource dataSource,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props) throws SQLException {

    if (!(dataSource instanceof BaseDataSource)) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, Messages.get(
          "TargetDriverDialectManager.unexpectedClass",
          new Object[] {DS_CLASS_NAME + ", " + DS_POOLED_CLASS_NAME, dataSource.getClass().getName() }));
    }

    final BaseDataSource baseDataSource = (BaseDataSource) dataSource;

    baseDataSource.setDatabaseName(PropertyDefinition.DATABASE.getString(props));
    baseDataSource.setUser(PropertyDefinition.USER.getString(props));
    baseDataSource.setPassword(PropertyDefinition.PASSWORD.getString(props));
    baseDataSource.setServerNames(new String[] { hostSpec.getHost() });

    if (hostSpec.isPortSpecified()) {
      baseDataSource.setPortNumbers(new int[] { hostSpec.getPort() });
    }

    applyKeepAliveAndTimeouts(baseDataSource, props);

    // keep unknown properties (the ones that don't belong to AWS Wrapper Driver)
    // and try to apply them to data source
    PropertyDefinition.removeAll(props);

    PropertyUtils.applyProperties(dataSource, props);
  }

  /**
   * Applies the AWS Wrapper TCP keep-alive and timeout properties to a PostgreSQL data source
   * (including {@code PGXADataSource}, which is a {@link BaseDataSource} but not a
   * {@link DataSource}). Non-PostgreSQL data sources are left untouched.
   *
   * @param dataSource the target data source to configure.
   * @param props      the connection properties.
   */
  public void prepareTargetDataSource(
      final @NonNull CommonDataSource dataSource, final @NonNull Properties props) {
    if (!(dataSource instanceof BaseDataSource)) {
      return;
    }
    applyKeepAliveAndTimeouts((BaseDataSource) dataSource, props);
  }

  private void applyKeepAliveAndTimeouts(final BaseDataSource baseDataSource, final Properties props) {
    final Boolean tcpKeepAlive = PropertyUtils.getBooleanPropertyValue(props, PropertyDefinition.TCP_KEEP_ALIVE);
    if (tcpKeepAlive != null) {
      baseDataSource.setTcpKeepAlive(tcpKeepAlive);
    }

    final Integer loginTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.LOGIN_TIMEOUT);
    if (loginTimeout != null) {
      baseDataSource.setLoginTimeout(
          TimeoutConverter.millisToSeconds(
              TimeoutConverter.PGJDBC, PropertyDefinition.LOGIN_TIMEOUT.name, loginTimeout));
    }

    // The wrapper properties are in milliseconds; the PostgreSQL JDBC driver (pgjdbc) accepts whole seconds.
    final Integer connectTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.CONNECT_TIMEOUT);
    if (connectTimeout != null) {
      baseDataSource.setConnectTimeout(
          TimeoutConverter.millisToSeconds(
              TimeoutConverter.PGJDBC, PropertyDefinition.CONNECT_TIMEOUT.name, connectTimeout));
    }

    final Integer socketTimeout = PropertyUtils.getIntegerPropertyValue(props, PropertyDefinition.SOCKET_TIMEOUT);
    if (socketTimeout != null) {
      baseDataSource.setSocketTimeout(
          TimeoutConverter.millisToSeconds(
              TimeoutConverter.PGJDBC, PropertyDefinition.SOCKET_TIMEOUT.name, socketTimeout));
    }
  }

  public boolean isDriverRegistered() throws SQLException {
    return org.postgresql.Driver.isRegistered();
  }

  public void registerDriver() throws SQLException {
    org.postgresql.Driver.register();
  }

  /**
   * Reads the transaction state pgjdbc recorded from the last message the server sent, held on the
   * connection's query executor. No round trip is made. Returns {@code null} if the state cannot be
   * reached, in which case the caller keeps using its own tracking.
   *
   * @param connection the target driver connection to inspect.
   * @return what pgjdbc reports, or {@code null} if it cannot be reached.
   */
  public @Nullable Boolean isInTransaction(final @NonNull Connection connection) {
    try {
      // A closed connection reports nothing: its recorded state is the one left over from the last
      // query on it. A pooled connection handed back to its pool (HikariCP, c3p0) is closed from the
      // caller's view too, and must not report the state of whoever uses the physical connection
      // next. isClosed is answered from the query executor's own flag, without a round trip.
      if (connection.isClosed() || !connection.isWrapperFor(BaseConnection.class)) {
        return null;
      }
      // TransactionState.FAILED counts as in-transaction: the session still holds an aborted
      // transaction block that only a COMMIT or ROLLBACK leaves.
      return connection.unwrap(BaseConnection.class).getTransactionState() != TransactionState.IDLE;
    } catch (final SQLException e) {
      return null;
    }
  }
}
