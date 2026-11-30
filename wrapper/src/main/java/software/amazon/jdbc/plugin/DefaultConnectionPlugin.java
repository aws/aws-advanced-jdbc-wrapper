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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionInfo;
import software.amazon.jdbc.ConnectionPlugin;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.ConnectionProviderManager;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.NodeChangeOptions;
import software.amazon.jdbc.OldConnectionSuggestedAction;
import software.amazon.jdbc.PluginManagerService;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PooledConnectionProvider;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPlugin;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPools;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlMethodAnalyzer;
import software.amazon.jdbc.util.SqlMethodAnalyzer.SqlStatementAnalysis;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

/**
 * This connection plugin will always be the last plugin in the connection plugin chain, and will
 * invoke the JDBC method passed down the chain.
 */
public final class DefaultConnectionPlugin implements ConnectionPlugin {

  private static final Logger LOGGER =  Logger.getLogger(DefaultConnectionPlugin.class.getName());
  private static final Set<String> subscribedMethods = Collections.unmodifiableSet(new HashSet<>(
      Collections.singletonList("*")));
  private final SqlMethodAnalyzer sqlMethodAnalyzer;

  private final @NonNull ConnectionProvider defaultConnProvider;

  private final FullServicesContainer servicesContainer;
  private final ConnectionProviderManager connProviderManager;
  private final PluginService pluginService;
  private final PluginManagerService pluginManagerService;

  public DefaultConnectionPlugin(
      final FullServicesContainer servicesContainer,
      final ConnectionProvider defaultConnProvider,
      final @Nullable ConnectionProvider effectiveConnProvider,
      final PluginManagerService pluginManagerService) {
    this(servicesContainer, defaultConnProvider, effectiveConnProvider, pluginManagerService, false);
  }

  public DefaultConnectionPlugin(
      final FullServicesContainer servicesContainer,
      final ConnectionProvider defaultConnProvider,
      final @Nullable ConnectionProvider effectiveConnProvider,
      final PluginManagerService pluginManagerService,
      final boolean blueGreenGraceEnabled) {
    this(servicesContainer, defaultConnProvider, pluginManagerService,
        new ConnectionProviderManager(defaultConnProvider, effectiveConnProvider), blueGreenGraceEnabled);
  }

  public DefaultConnectionPlugin(
      final FullServicesContainer servicesContainer,
      final ConnectionProvider defaultConnProvider,
      final PluginManagerService pluginManagerService,
      final ConnectionProviderManager connProviderManager) {
    this(servicesContainer, defaultConnProvider, pluginManagerService, connProviderManager, false);
  }

  private DefaultConnectionPlugin(
      final FullServicesContainer servicesContainer,
      final ConnectionProvider defaultConnProvider,
      final PluginManagerService pluginManagerService,
      final ConnectionProviderManager connProviderManager,
      final boolean blueGreenGraceEnabled) {
    this.sqlMethodAnalyzer = new SqlMethodAnalyzer(blueGreenGraceEnabled);
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    if (this.pluginService == null) {
      throw new IllegalArgumentException("pluginService");
    }
    if (pluginManagerService == null) {
      throw new IllegalArgumentException("pluginManagerService");
    }
    if (defaultConnProvider == null) {
      throw new IllegalArgumentException("connectionProvider");
    }

    this.pluginManagerService = pluginManagerService;
    this.defaultConnProvider = defaultConnProvider;
    this.connProviderManager = connProviderManager;
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return subscribedMethods;
  }

  @Override
  public <T, E extends Exception> T execute(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final Object methodInvokeOn,
      final String methodName,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object[] jdbcMethodArgs)
      throws E {

    LOGGER.finest(
        () -> Messages.get("DefaultConnectionPlugin.executingMethod", new Object[] {methodName}));
    this.servicesContainer.getImportantEventService().registerMethodCall(methodName);

    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        this.pluginService.getTargetName(), TelemetryTraceLevel.NESTED);

    final Connection connBeforeCall = this.pluginService.getCurrentConnection();

    // When the target driver reports the transaction state of the current connection,
    // PluginService#isInTransaction answers from the driver, and inferring transaction boundaries
    // from the SQL would be work whose result is never read. Only a SET AUTOCOMMIT statement still
    // has to be recognized, so that the driver's own view of autocommit is kept in step with it,
    // and the SQL is analyzed only when it might be one. Otherwise, the SQL is analyzed and the
    // boundaries are tracked as the fallback the service relies on. The driver's answer for a
    // connection does not change while it stays open, so it is checked once, before the call.
    final TargetDriverDialect dialect = this.pluginService.getTargetDriverDialect();
    final boolean driverReportsTransactionState = connBeforeCall != null
        && dialect.isInTransaction(connBeforeCall) != null;

    final SqlStatementAnalysis sqlAnalysis;
    final boolean doesSwitchAutoCommitFalseTrue;
    if (driverReportsTransactionState) {
      sqlAnalysis = sqlMethodAnalyzer.mayBeStatementSettingAutoCommit(methodName, jdbcMethodArgs)
          ? sqlMethodAnalyzer.analyze(jdbcMethodArgs)
          : SqlMethodAnalyzer.NO_STATEMENT;
      doesSwitchAutoCommitFalseTrue = false;
    } else {
      sqlAnalysis = sqlMethodAnalyzer.analyze(jdbcMethodArgs);
      // Check previous autocommit value before calling jdbcMethodFunc.
      doesSwitchAutoCommitFalseTrue = sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(
          connBeforeCall, methodName, jdbcMethodArgs, sqlAnalysis);
    }

    T result;
    try {
      result = jdbcMethodFunc.call();
    } finally {
      if (telemetryContext != null) {
        telemetryContext.closeContext();
      }
    }

    final Connection currentConn = this.pluginService.getCurrentConnection();
    if (methodInvokeOn instanceof Connection && methodInvokeOn != currentConn) {
      // The call operates on a connection that is no longer the current one, so it must not update
      // the transaction/autocommit state tracked for the current connection.
      //
      // Only a Connection is compared here. A Statement or ResultSet is not asked which connection
      // it is bound to: the answer would come from the target driver, which reports the physical
      // connection even when the wrapper holds a pooled or logical handle for the same session (for
      // example a ResultSet from Array#getResultSet), so equally-valid objects looked stale. Those
      // objects are covered earlier instead - WrapperUtils rejects a stale object before the pipeline
      // runs for every method declared with JdbcMethod.checkBoundedConnection, which includes every
      // method the analysis below reacts to (execute/executeQuery/executeUpdate/executeBatch).
      return result;
    }

    if (driverReportsTransactionState) {
      // Record what the driver reports after the call. The driver stops reporting once the
      // connection is broken, which is exactly when failover asks whether a transaction was open,
      // and PluginService#isInTransaction then falls back to this recorded state: the state as of
      // the last call that completed. The flag is read from memory, so this costs no round trip.
      final Boolean driverState = dialect.isInTransaction(currentConn);
      if (driverState != null) {
        this.pluginManagerService.setInTransaction(driverState);
      }
    } else if (sqlMethodAnalyzer.doesOpenTransaction(currentConn, methodName, jdbcMethodArgs, sqlAnalysis)) {
      this.pluginManagerService.setInTransaction(true);
    } else if (
        sqlMethodAnalyzer.doesCloseTransaction(currentConn, methodName, jdbcMethodArgs, sqlAnalysis)
            // According to the JDBC spec, transactions are committed if autocommit is switched from false to true.
            || doesSwitchAutoCommitFalseTrue) {
      this.pluginManagerService.setInTransaction(false);
    }

    if (sqlMethodAnalyzer.isStatementSettingAutoCommit(methodName, sqlAnalysis)) {
      final Boolean autocommit = sqlAnalysis.getAutoCommitValue();
      if (autocommit != null) {
        try {
          currentConn.setAutoCommit(autocommit);
        } catch (final SQLException e) {
          // do nothing
        }
      }
    }

    return result;
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {

    ConnectionProvider connProvider = this.connProviderManager.getConnectionProvider(driverProtocol, hostSpec, props);

    // It's guaranteed that this plugin is always the last in plugin chain so connectFunc can be
    // ignored.
    return connectInternal(driverProtocol, hostSpec, props, connProvider, isInitialConnection);
  }

  private Connection connectInternal(
      String driverProtocol,
      HostSpec hostSpec,
      Properties props,
      ConnectionProvider connProvider,
      final boolean isInitialConnection)
      throws SQLException {

    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        connProvider.getTargetName(), TelemetryTraceLevel.NESTED);

    ConnectionInfo connectionInfo;
    try {
      final JdbcCallable<ConnectionInfo, SQLException> open = () -> connProvider.connect(
          driverProtocol, this.pluginService.getDialect(), this.pluginService.getTargetDriverDialect(),
          hostSpec, props);
      if (connProvider instanceof PooledConnectionProvider) {
        final BlueGreenConnectionPlugin bg = this.pluginService.getPlugin(BlueGreenConnectionPlugin.class);
        connectionInfo = BlueGreenConnectionPools.borrow(bg == null ? null : bg.getConnectionPools(), open);
      } else {
        connectionInfo = open.call();
      }
    } finally {
      if (telemetryContext != null) {
        telemetryContext.closeContext();
      }
    }

    this.pluginManagerService.setIsPooledConnection(connectionInfo.isPooled());
    this.connProviderManager.initConnection(connectionInfo.getConnection(), driverProtocol, hostSpec, props);

    if (connectionInfo.getConnection() != null) {
      this.pluginService.setAvailability(hostSpec, HostAvailability.AVAILABLE);
    }
    if (isInitialConnection) {
      this.pluginService.updateDialect(connectionInfo.getConnection());
    }

    return connectionInfo.getConnection();
  }

  @Override
  public Connection forceConnect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> forceConnectFunc)
      throws SQLException {

    // It's guaranteed that this plugin is always the last in plugin chain so forceConnectFunc can be
    // ignored.
    return connectInternal(driverProtocol, hostSpec, props, this.defaultConnProvider, isInitialConnection);
  }

  @Override
  public boolean acceptsStrategy(@Nullable HostRole role, String strategy) {
    if (HostRole.UNKNOWN.equals(role)) {
      // A null role means "any role" and is supported; UNKNOWN is not a valid selection filter.
      return false;
    }

    return this.connProviderManager.acceptsStrategy(role, strategy);
  }

  @Override
  public @Nullable HostSpec getHostSpecByStrategy(@Nullable HostRole role, String strategy)
      throws SQLException {
    List<HostSpec> hosts = this.pluginService.getHosts();

    return this.getHostSpecByStrategy(hosts, role, strategy);
  }

  @Override
  public @Nullable HostSpec getHostSpecByStrategy(
      final List<HostSpec> hosts, final @Nullable HostRole role, final String strategy)
      throws SQLException {
    if (HostRole.UNKNOWN.equals(role)) {
      // A null role means "any role" and is supported; UNKNOWN is not a valid selection filter.
      return null;
    }

    if (hosts.isEmpty()) {
      return null;
    }

    return this.connProviderManager.getHostSpecByStrategy(hosts, role, strategy, this.pluginService.getProperties());
  }

  @Override
  public void initHostProvider(
      final String driverProtocol,
      final String initialUrl,
      final Properties props,
      final HostListProviderService hostListProviderService,
      final JdbcCallable<Void, SQLException> initHostProviderFunc)
      throws SQLException {

    // do nothing
    // It's guaranteed that this plugin is always the last in plugin chain so initHostProviderFunc
    // can be omitted.
  }

  @Override
  public OldConnectionSuggestedAction notifyConnectionChanged(
      final EnumSet<NodeChangeOptions> changes) {
    return OldConnectionSuggestedAction.NO_OPINION;
  }

  @Override
  public void notifyNodeListChanged(final Map<String, EnumSet<NodeChangeOptions>> changes) {
    // do nothing
  }

  @Override
  public @Nullable List<Pair<String, Object>> getSnapshotState() {
    return null;
  }
}
