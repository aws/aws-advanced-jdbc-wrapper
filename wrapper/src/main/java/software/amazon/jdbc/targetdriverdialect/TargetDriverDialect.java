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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Executor;
import javax.sql.CommonDataSource;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.states.AuthorizationSessionState;

public interface TargetDriverDialect {

  boolean isDialect(java.sql.Driver driver);

  boolean isDialect(final String dataSourceClass);

  ConnectInfo prepareConnectInfo(final @NonNull String protocol,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props) throws SQLException;

  void prepareDataSource(
      final @NonNull DataSource dataSource,
      final @NonNull String protocol,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props) throws SQLException;

  /**
   * Applies AWS Wrapper connection settings that a target data source can only receive through
   * driver-specific bean setters (for example connect/socket timeouts, whose unit differs per
   * driver), and returns the connection URL to apply to that data source.
   *
   * <p>This is used by the XA datasource path, which configures a target driver
   * {@link javax.sql.XADataSource} directly instead of going through
   * {@link #prepareConnectInfo(String, HostSpec, Properties)}. Because that path hands the target
   * only its own (non-wrapper) properties, wrapper properties such as {@code socketTimeout} would
   * otherwise be dropped. Dialects whose target data source cannot express a setting as a bean
   * property may instead add it to the returned URL.
   *
   * <p>The default implementation applies nothing and returns {@code url} unchanged.
   *
   * @param dataSource the target driver data source being configured.
   * @param url        the target driver URL, with AWS Wrapper parameters already removed.
   * @param props      the effective connection properties, including AWS Wrapper properties.
   * @return the URL to apply to the target data source.
   * @throws SQLException if a setting cannot be applied to the target data source.
   */
  default String prepareTargetDataSource(
      final @NonNull CommonDataSource dataSource,
      final @NonNull String url,
      final @NonNull Properties props) throws SQLException {
    return url;
  }

  boolean isDriverRegistered() throws SQLException;

  void registerDriver() throws SQLException;

  /**
   * Attempts to communicate to a database node in order to measure network latency.
   * Some database protocols may not support the simplest "ping" packet. In this case,
   * it's recommended to execute a simple connection validation, or the simplest SQL
   * query like "SELECT 1".
   *
   * @param connection The database connection to a node to ping.
   * @return True, if operation is succeeded. False, otherwise.
   */
  boolean ping(final @NonNull Connection connection);

  /**
   * Attempts to communicate with a database node within the requested timeout. Dialects that do
   * not support a configurable ping timeout retain their existing {@link #ping(Connection)}
   * behavior.
   *
   * @param connection the database connection to a node to ping.
   * @param timeoutSec timeout in seconds; zero means no timeout.
   * @return {@code true} if the operation succeeds; {@code false} otherwise.
   */
  default boolean ping(final @NonNull Connection connection, final int timeoutSec) {
    return this.ping(connection);
  }

  Set<String> getAllowedOnConnectionMethodNames();

  String getSQLState(final Throwable throwable);

  Set<String> getNetworkBoundMethodNames(final @Nullable Properties properties);

  void abortConnection(final @NonNull Connection connectionToAbort, final @NonNull Executor abortExecutor)
      throws SQLException;

  @Nullable String getSQLQueryString(PreparedStatement ps);

  /**
   * Returns the SQL text of a prepared statement for detecting session-state changes. Unlike
   * {@link #getSQLQueryString(PreparedStatement)}, whose result is used in cache keys and may wrap
   * the SQL in driver-specific formatting, the returned text starts with the statement itself.
   * Returns {@code null} if the SQL text cannot be determined.
   *
   * @param ps the prepared statement from which to obtain SQL text
   * @return the SQL text, or {@code null} if it cannot be determined
   */
  default @Nullable String getSQLStatementText(final PreparedStatement ps) {
    return this.getSQLQueryString(ps);
  }

  /**
   * Whether this dialect can acquire database session state that affects authorization and object
   * resolution.
   *
   * @return {@code true} if the dialect supports authorization session state; {@code false}
   *     otherwise
   */
  default boolean supportsAuthorizationSessionState() {
    return false;
  }

  /**
   * Returns whether the target driver considers the session to be inside a transaction, or
   * {@code null} when the driver cannot say, either because it exposes no transaction state or
   * because the connection is closed. A {@code null} result leaves the caller on its own tracking.
   *
   * <p>An implementation must answer from state the driver already holds, and must not issue a
   * query. This is consulted on every call that inspects transaction state, including on
   * connections that are already broken, where a round trip would block until the socket timeout.
   *
   * @param connection the target driver connection to inspect.
   * @return what the driver reports, or {@code null} if the driver cannot say.
   */
  default @Nullable Boolean isInTransaction(final @NonNull Connection connection) {
    return null;
  }

  /**
   * Reads the current authorization-affecting state from the database session.
   *
   * @param connection the database connection whose session state is read
   * @return the current authorization session state, or an empty optional if unavailable
   * @throws SQLException if the session state cannot be read
   */
  default Optional<AuthorizationSessionState> readAuthorizationSessionState(
      final @NonNull Connection connection) throws SQLException {
    return Optional.empty();
  }

  enum AuthorizationStateImpact {
    /** The SQL neither changes nor reads session state that is excluded from the cache key. */
    NONE,
    /** The SQL can change session state that is represented in the cache key. */
    TRACKED,
    /** The SQL can change session state that cannot be represented in the cache key. */
    UNTRACKED,
    /**
     * The SQL does not change session state, but its result depends on session state that is not
     * represented in the cache key.
     */
    UNCACHEABLE
  }

  /**
   * Returns how the SQL can affect or depend on authorization session state.
   *
   * @param sql the SQL text to classify, or {@code null} if unavailable
   * @return the SQL statement's impact on authorization session state
   */
  default AuthorizationStateImpact getAuthorizationStateImpact(final @Nullable String sql) {
    return AuthorizationStateImpact.NONE;
  }

  void registerDataType(final @NonNull Connection connection,  final @NonNull String typeName,
      final @NonNull String className)
      throws SQLException;

  void setEncryptedParameter(final @NonNull PreparedStatement ps, int paramIndex, byte[] encrypted)
      throws SQLException;

  byte @Nullable [] getEncryptedBytes(final @NonNull ResultSet rs, Object columnRef) throws SQLException;

  /**
   * Returns the name of the table column that a result set column reads, ignoring any column alias.
   *
   * <p>For a column that is not a direct reference to a table column, such as an expression, some
   * drivers return {@code null} or an empty string and others return the column label. Callers must
   * also check that {@link ResultSetMetaData#getTableName(int)} is not empty before treating the
   * result as a table column.
   *
   * @param metaData the result set metadata
   * @param column   the column index, starting at 1
   * @return the base column name; see above for columns that are not table columns
   * @throws SQLException if the metadata cannot be read
   */
  @Nullable String getBaseColumnName(final @NonNull ResultSetMetaData metaData, int column)
      throws SQLException;

  /**
   * Allows each target driver dialect to perform last-minute adjustments to the wrapper's
   * internal state after the initial connection is established. This includes transferring
   * driver-specific connection properties (e.g. PostgreSQL's {@code currentSchema}) into
   * the wrapper's session state so they are preserved across connection switches
   * (failover, read-write splitting, initial connection strategy, etc.).
   *
   * <p>Each dialect implementation should inspect the provided properties for driver-specific
   * settings that affect session state and register them with the appropriate services
   * (e.g. {@link software.amazon.jdbc.states.SessionStateService}).
   *
   * <p>This method is called once after the initial connection is established in
   * {@code ConnectionWrapper.init()}.
   *
   * @param pluginService the plugin service providing access to session state and other services
   * @param props         the connection properties that may contain driver-specific settings
   * @throws SQLException if an error occurs while updating internal state
   */
  void updateInternalState(
      final @NonNull PluginService pluginService,
      final @NonNull Properties props) throws SQLException;

  /**
   * Removes properties that restrict which database node the target driver is willing to accept a
   * connection to, and returns the names of the properties that were removed.
   *
   * <p>Some target drivers can be told to reject a node that does not match a role, for example
   * PostgreSQL's {@code targetServerType}, which makes the driver verify the server is writable and
   * fail the connection otherwise. Such a setting is meaningful for an application connection, where
   * the driver performs its own host selection, but not for the wrapper's internal monitoring
   * connections: those are opened against one specific node that the wrapper has already chosen, and
   * frequently against a reader or a replica on purpose. Inheriting the restriction there makes those
   * connections fail, silently disabling the monitor that depends on them.
   *
   * <p>Implementations must only remove properties that constrain <em>node selection</em>. Properties
   * affecting authentication, encryption, timeouts, or session state must be left untouched so a
   * monitoring connection keeps behaving like an application connection in every other respect.
   *
   * <p>The default implementation removes nothing and returns an empty set, so a target driver with
   * no such property, and any implementation outside this library, needs no change.
   *
   * @param props the properties to adjust in place; typically a copy made for a monitoring connection.
   * @return the names of the removed properties, empty if none applied.
   */
  default Set<String> removeHostSelectionProperties(final @NonNull Properties props) {
    return Collections.emptySet();
  }
}
