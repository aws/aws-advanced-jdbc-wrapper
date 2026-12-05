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

package software.amazon.jdbc.wrapper;

import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executor;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.PluginManagerService;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.exceptions.UnclosedConnectionException;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LazyCleaner;
import software.amazon.jdbc.util.LazyCleanerImpl;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.WrapperUtils;

public class ConnectionWrapper implements Connection, CanReleaseResources {

  private static final Logger LOGGER = Logger.getLogger(ConnectionWrapper.class.getName());

  protected final ConnectionPluginManager pluginManager;
  protected final PluginService pluginService;
  protected final HostListProviderService hostListProviderService;
  protected final PluginManagerService pluginManagerService;
  protected final String targetDriverProtocol;
  protected final String originalUrl;
  protected @Nullable ConfigurationProfile configurationProfile;
  protected @Nullable Throwable openConnectionStacktrace;
  protected FullServicesContainer servicesContainer;
  private LazyCleaner.Cleanable cleanable;

  // When true, prepared statements are created with rebind recording enabled so a read/write
  // splitting plugin can reroute a re-executed read statement to another connection (query-level
  // load balancing). Read from connection properties to avoid any overhead in the default config.
  protected boolean rebindPreparedStatements;

  // Checker Framework: the constructor wires up collaborators (LazyCleaner, init())
  // using a partially-initialized 'this'. This is safe here because those collaborators
  // only store the reference for later use and do not dereference fields during
  // construction. Suppressing avoids threading @UnderInitialization through many types.
  @SuppressWarnings({"method.invocation", "argument"})
  public ConnectionWrapper(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull String url,
      final @NonNull String targetDriverProtocol,
      final @Nullable ConfigurationProfile configurationProfile)
      throws SQLException {

    this.servicesContainer = servicesContainer;
    this.pluginManager = servicesContainer.getConnectionPluginManager();
    this.pluginService = servicesContainer.getPluginService();
    this.hostListProviderService = servicesContainer.getHostListProviderService();
    this.pluginManagerService = servicesContainer.getPluginManagerService();
    this.originalUrl = url;
    this.targetDriverProtocol = targetDriverProtocol;
    this.configurationProfile = configurationProfile;
    init(props);

    final boolean logUnclosedConnections = PropertyDefinition.LOG_UNCLOSED_CONNECTIONS.getBoolean(props);
    if (logUnclosedConnections) {
      this.openConnectionStacktrace = new UnclosedConnectionException();
    }

    // PluginService (this.pluginService) contains a connection object and should be
    // tracked and monitored more precisely. That's why LazyCleaner.Cleanable is used instead of
    // simple calling this.pluginService.releaseResources().
    // Both PluginService and ConnectionPluginManager is cleaned by LazyCleaner.Cleanable.
    this.cleanable = LazyCleanerImpl.getInstance().register(this, new CleanupAction(
        this.openConnectionStacktrace, logUnclosedConnections, this.pluginService, this.pluginManager));
  }

  // For testing purposes only
  // Checker Framework: calls init() on a partially-initialized 'this' (safe — see note
  // on the primary constructor above).
  @SuppressWarnings("method.invocation")
  protected ConnectionWrapper(
      final @NonNull Properties props,
      final @NonNull String url,
      final @NonNull String protocol,
      final @NonNull ConnectionPluginManager connectionPluginManager,
      final @NonNull PluginService pluginService,
      final @NonNull HostListProviderService hostListProviderService,
      final @NonNull PluginManagerService pluginManagerService)
      throws SQLException {
    this.originalUrl = url;
    this.targetDriverProtocol = protocol;
    this.pluginManager = connectionPluginManager;
    this.pluginService = pluginService;
    this.hostListProviderService = hostListProviderService;
    this.pluginManagerService = pluginManagerService;

    init(props);
  }

  public FullServicesContainer getServicesContainer() {
    return this.servicesContainer;
  }

  protected void init(final Properties props) throws SQLException {
    // Enable prepared-statement rebinding only when query-level load balancing is on and rebinding
    // is not opted out (property names referenced by string to avoid coupling to the plugin).
    this.rebindPreparedStatements =
        "true".equalsIgnoreCase(props.getProperty("queryLevelLoadBalancing", "false"))
            && "true".equalsIgnoreCase(
                props.getProperty("allowStatementRecreationOnConnectionSwitch", "true"));

    if (this.pluginService.getCurrentConnection() == null) {
      final Connection conn =
          this.pluginManager.connect(
              this.targetDriverProtocol,
              this.pluginService.getInitialConnectionHostSpec(),
              props,
              true,
              null);

      if (conn == null) {
        throw SqlExceptionFactory.create(
            SqlState.CONNECTION_NOT_OPEN, Messages.get("ConnectionWrapper.connectionNotOpen"));
      }

      final HostSpec routedHostSpec = this.pluginService.getRoutedHostSpec();
      final HostSpec connectedHostSpec = routedHostSpec != null
          ? routedHostSpec
          : this.pluginService.getInitialConnectionHostSpec();
      this.pluginService.setCurrentConnection(conn, connectedHostSpec);
      this.pluginService.setRoutedHostSpec(null);
      this.pluginService.refreshHostList();

      this.pluginService.getTargetDriverDialect()
          .updateInternalState(this.pluginService, props);
    }
  }

  public void releaseResources() {
    // Clean PluginService (this.pluginService) and ConnectionPluginManager (this.pluginManager)
    try {
      this.cleanable.clean();
    } catch (Throwable e) {
      // Ignore cleanup exceptions
    }
  }

  @Override
  public void abort(final Executor executor) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ABORT)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ABORT,
          () -> {
            this.pluginService.getCurrentConnection().abort(executor);
            this.pluginManagerService.setInTransaction(false);
            this.pluginService.getSessionStateService().reset();
          },
          executor);
    } else {
      this.pluginService.getCurrentConnection().abort(executor);
      this.pluginManagerService.setInTransaction(false);
      this.pluginService.getSessionStateService().reset();
    }
  }

  // Checker Framework: type-argument inference crashes on this generic varargs
  // runWithPlugins(...) call (an upstream CF limitation, not a code defect). Suppress the
  // crash so the rest of the method is still analyzed.
  @Override
  @SuppressWarnings("type.argument.inference.crashed")
  public void clearWarnings() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_CLEARWARNINGS)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_CLEARWARNINGS,
          () -> this.pluginService.getCurrentConnection().clearWarnings());
    } else {
      this.pluginService.getCurrentConnection().clearWarnings();
    }
  }

  // Checker Framework: type-argument inference crashes on this generic varargs
  // runWithPlugins(...) call (an upstream CF limitation, not a code defect).
  @Override
  @SuppressWarnings("type.argument.inference.crashed")
  public void close() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_CLOSE)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_CLOSE,
          () -> {
            this.pluginService.getSessionStateService().begin();
            try {
              this.pluginService.getSessionStateService().applyPristineSessionState(
                  this.pluginService.getCurrentConnection());
              this.pluginService.getCurrentConnection().close();
            } finally {
              this.pluginService.getSessionStateService().complete();
              this.pluginService.getSessionStateService().reset();
            }
            this.openConnectionStacktrace = null;
            this.pluginManagerService.setInTransaction(false);
          });
    } else {
      this.pluginService.getSessionStateService().begin();
      try {
        this.pluginService.getSessionStateService().applyPristineSessionState(
            this.pluginService.getCurrentConnection());
        this.pluginService.getCurrentConnection().close();
      } finally {
        this.pluginService.getSessionStateService().complete();
        this.pluginService.getSessionStateService().reset();
      }
      this.openConnectionStacktrace = null;
      this.pluginManagerService.setInTransaction(false);
    }
    this.releaseResources();
  }

  @Override
  public void commit() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_COMMIT)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_COMMIT,
          () -> {
            this.pluginService.getCurrentConnection().commit();
            this.pluginManagerService.setInTransaction(false);

            // After commit, autoCommit setting restores to the latest value set by user,
            // and it is already tracked by session state service.
            // No additional handling of autoCommit is required.
          });
    } else {
      this.pluginService.getCurrentConnection().commit();
      this.pluginManagerService.setInTransaction(false);

      // After commit, autoCommit setting restores to the latest value set by user,
      // and it is already tracked by session state service.
      // No additional handling of autoCommit is required.
    }
  }

  @Override
  public Array createArrayOf(final String typeName, final Object[] elements) throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Array.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATEARRAYOF,
        () -> this.pluginService.getCurrentConnection().createArrayOf(typeName, elements),
        typeName,
        elements);
  }

  @Override
  public Blob createBlob() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Blob.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATEBLOB,
        () -> this.pluginService.getCurrentConnection().createBlob());
  }

  @Override
  public Clob createClob() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Clob.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATECLOB,
        () -> this.pluginService.getCurrentConnection().createClob());
  }

  @Override
  public NClob createNClob() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        NClob.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATENCLOB,
        () -> this.pluginService.getCurrentConnection().createNClob());
  }

  @Override
  public SQLXML createSQLXML() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_CREATESQLXML)) {
      return WrapperUtils.executeWithPlugins(
          SQLXML.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_CREATESQLXML,
          () -> this.pluginService.getCurrentConnection().createSQLXML());
    } else {
      return this.pluginService.getCurrentConnection().createSQLXML();
    }
  }

  @Override
  public Statement createStatement() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Statement.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATESTATEMENT,
        () -> this.pluginService.getCurrentConnection().createStatement());
  }

  @Override
  public Statement createStatement(final int resultSetType, final int resultSetConcurrency)
      throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Statement.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATESTATEMENT,
        () ->
            this.pluginService
                .getCurrentConnection()
                .createStatement(resultSetType, resultSetConcurrency),
        resultSetType,
        resultSetConcurrency);
  }

  @Override
  public Statement createStatement(
      final int resultSetType, final int resultSetConcurrency, final int resultSetHoldability) throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Statement.class,
        SQLException.class,
         this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATESTATEMENT,
        () -> this.pluginService
            .getCurrentConnection()
            .createStatement(resultSetType, resultSetConcurrency, resultSetHoldability),
        resultSetType,
        resultSetConcurrency,
        resultSetHoldability);
  }

  @Override
  public Struct createStruct(final String typeName, final Object[] attributes) throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Struct.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_CREATESTRUCT,
        () -> this.pluginService.getCurrentConnection().createStruct(typeName, attributes),
        typeName,
        attributes);
  }

  @Override
  public void setReadOnly(final boolean readOnly) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETREADONLY)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETREADONLY,
          () -> {
            this.pluginService.getSessionStateService().setupPristineReadOnly();
            this.pluginService.getCurrentConnection().setReadOnly(readOnly);
            this.pluginService.getSessionStateService().setReadOnly(readOnly);
          },
          readOnly);
    } else {
      this.pluginService.getSessionStateService().setupPristineReadOnly();
      this.pluginService.getCurrentConnection().setReadOnly(readOnly);
      this.pluginService.getSessionStateService().setReadOnly(readOnly);
    }
  }

  @Override
  public String getCatalog() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETCATALOG)) {
      return WrapperUtils.executeWithPlugins(
          String.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETCATALOG,
          () -> {
            final String catalog = this.pluginService.getCurrentConnection().getCatalog();
            this.pluginService.getSessionStateService().setupPristineCatalog(catalog);
            return catalog;
          });
    } else {
      final String catalog = this.pluginService.getCurrentConnection().getCatalog();
      this.pluginService.getSessionStateService().setupPristineCatalog(catalog);
      return catalog;
    }
  }

  @Override
  public String getClientInfo(final String name) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETCLIENTINFO)) {
      return WrapperUtils.executeWithPlugins(
          String.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETCLIENTINFO,
          () -> this.pluginService.getCurrentConnection().getClientInfo(name),
          name);
    } else {
      return this.pluginService.getCurrentConnection().getClientInfo(name);
    }
  }

  @Override
  public Properties getClientInfo() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETCLIENTINFO)) {
      return WrapperUtils.executeWithPlugins(
          Properties.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETCLIENTINFO,
          () -> this.pluginService.getCurrentConnection().getClientInfo());
    } else {
      return this.pluginService.getCurrentConnection().getClientInfo();
    }
  }

  @Override
  public int getHoldability() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETHOLDABILITY)) {
      return WrapperUtils.executeWithPlugins(
          int.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETHOLDABILITY,
          () -> {
            final int holdability = this.pluginService.getCurrentConnection().getHoldability();
            this.pluginService.getSessionStateService().setupPristineHoldability(holdability);
            return holdability;
          });
    } else {
      final int holdability = this.pluginService.getCurrentConnection().getHoldability();
      this.pluginService.getSessionStateService().setupPristineHoldability(holdability);
      return holdability;
    }
  }

  @Override
  public DatabaseMetaData getMetaData() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        DatabaseMetaData.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_GETMETADATA,
        () -> this.pluginService.getCurrentConnection().getMetaData());
  }

  @Override
  public int getNetworkTimeout() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETNETWORKTIMEOUT)) {
      return WrapperUtils.executeWithPlugins(
          int.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETNETWORKTIMEOUT,
          () -> {
            final int milliseconds = this.pluginService.getCurrentConnection().getNetworkTimeout();
            this.pluginService.getSessionStateService().setupPristineNetworkTimeout(milliseconds);
            return milliseconds;
          });
    } else {
      final int milliseconds = this.pluginService.getCurrentConnection().getNetworkTimeout();
      this.pluginService.getSessionStateService().setupPristineNetworkTimeout(milliseconds);
      return milliseconds;
    }
  }

  @Override
  public String getSchema() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETSCHEMA)) {
      return WrapperUtils.executeWithPlugins(
          String.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETSCHEMA,
          () -> {
            final String schema = this.pluginService.getCurrentConnection().getSchema();
            this.pluginService.getSessionStateService().setupPristineSchema(schema);
            return schema;
          });
    } else {
      final String schema = this.pluginService.getCurrentConnection().getSchema();
      this.pluginService.getSessionStateService().setupPristineSchema(schema);
      return schema;
    }
  }

  @Override
  public int getTransactionIsolation() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETTRANSACTIONISOLATION)) {
      // noinspection MagicConstant
      return WrapperUtils.executeWithPlugins(
          int.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETTRANSACTIONISOLATION,
          () -> {
            final int level = this.pluginService.getCurrentConnection().getTransactionIsolation();
            this.pluginService.getSessionStateService().setupPristineTransactionIsolation(level);
            return level;
          });
    } else {
      final int level = this.pluginService.getCurrentConnection().getTransactionIsolation();
      this.pluginService.getSessionStateService().setupPristineTransactionIsolation(level);
      return level;
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public Map<String, Class<?>> getTypeMap() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETTYPEMAP)) {
      // noinspection unchecked
      return WrapperUtils.executeWithPlugins(
          Map.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETTYPEMAP,
          () -> {
            final Map<String, Class<?>> map = this.pluginService.getCurrentConnection().getTypeMap();
            this.pluginService.getSessionStateService().setupPristineTypeMap(map);
            return map;
          });
    } else {
      final Map<String, Class<?>> map = this.pluginService.getCurrentConnection().getTypeMap();
      this.pluginService.getSessionStateService().setupPristineTypeMap(map);
      return map;
    }
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETWARNINGS)) {
      return WrapperUtils.executeWithPlugins(
          SQLWarning.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETWARNINGS,
          () -> this.pluginService.getCurrentConnection().getWarnings());
    } else {
      return this.pluginService.getCurrentConnection().getWarnings();
    }
  }

  @Override
  public boolean isClosed() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ISCLOSED)) {
      return WrapperUtils.executeWithPlugins(
          boolean.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ISCLOSED,
          () -> this.pluginService.getCurrentConnection().isClosed());
    } else {
      return this.pluginService.getCurrentConnection().isClosed();
    }
  }

  @Override
  public boolean isReadOnly() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ISREADONLY)) {
      return WrapperUtils.executeWithPlugins(
          boolean.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ISREADONLY,
          () -> {
            final boolean isReadOnly = this.pluginService.getCurrentConnection().isReadOnly();
            this.pluginService.getSessionStateService().setupPristineReadOnly(isReadOnly);
            return isReadOnly;
          });
    } else {
      final boolean isReadOnly = this.pluginService.getCurrentConnection().isReadOnly();
      this.pluginService.getSessionStateService().setupPristineReadOnly(isReadOnly);
      return isReadOnly;
    }
  }

  @Override
  public boolean isValid(final int timeout) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ISVALID)) {
      return WrapperUtils.executeWithPlugins(
          boolean.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ISVALID,
          () -> this.pluginService.getCurrentConnection().isValid(timeout),
          timeout);
    } else {
      return this.pluginService.getCurrentConnection().isValid(timeout);
    }
  }

  @Override
  public String nativeSQL(final String sql) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_NATIVESQL)) {
      return WrapperUtils.executeWithPlugins(
          String.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_NATIVESQL,
          () -> this.pluginService.getCurrentConnection().nativeSQL(sql),
          sql);
    } else {
      return this.pluginService.getCurrentConnection().nativeSQL(sql);
    }
  }

  @Override
  public CallableStatement prepareCall(final String sql) throws SQLException {
    return withRebindCall(WrapperUtils.executeWithPlugins(
        CallableStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARECALL,
        () -> this.pluginService.getCurrentConnection().prepareCall(sql),
        sql),
        c -> c.prepareCall(sql));
  }

  @Override
  public CallableStatement prepareCall(final String sql, final int resultSetType, final int resultSetConcurrency)
      throws SQLException {
    return withRebindCall(WrapperUtils.executeWithPlugins(
        CallableStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARECALL,
        () ->
            this.pluginService
                .getCurrentConnection()
                .prepareCall(sql, resultSetType, resultSetConcurrency),
        sql,
        resultSetType,
        resultSetConcurrency),
        c -> c.prepareCall(sql, resultSetType, resultSetConcurrency));
  }

  @Override
  public CallableStatement prepareCall(
      final String sql, final int resultSetType, final int resultSetConcurrency, final int resultSetHoldability)
      throws SQLException {
    return withRebindCall(WrapperUtils.executeWithPlugins(
        CallableStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARECALL,
        () ->
            this.pluginService
                .getCurrentConnection()
                .prepareCall(sql, resultSetType, resultSetConcurrency, resultSetHoldability),
        sql,
        resultSetType,
        resultSetConcurrency,
        resultSetHoldability),
        c -> c.prepareCall(sql, resultSetType, resultSetConcurrency, resultSetHoldability));
  }

  // Enables rebind recording on a freshly-prepared statement when configured, so a read/write
  // splitting plugin can reroute a re-executed read statement to another connection. The repreparer
  // captures the SQL and creation arguments needed to re-create the statement on a routed connection.
  private PreparedStatement withRebind(
      final PreparedStatement ps, final PreparedStatementWrapper.Repreparer repreparer) {
    if (this.rebindPreparedStatements && ps instanceof PreparedStatementWrapper) {
      ((PreparedStatementWrapper) ps).enableRebind(repreparer);
    }
    return ps;
  }

  private CallableStatement withRebindCall(
      final CallableStatement cs, final PreparedStatementWrapper.Repreparer repreparer) {
    if (this.rebindPreparedStatements && cs instanceof CallableStatementWrapper) {
      ((CallableStatementWrapper) cs).enableRebind(repreparer);
    }
    return cs;
  }

  @Override
  public PreparedStatement prepareStatement(final String sql) throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () -> this.pluginService.getCurrentConnection().prepareStatement(sql),
        sql),
        c -> c.prepareStatement(sql));
  }

  @Override
  public PreparedStatement prepareStatement(final String sql, final int resultSetType, final int resultSetConcurrency)
      throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () ->
            this.pluginService
                .getCurrentConnection()
                .prepareStatement(sql, resultSetType, resultSetConcurrency),
        sql,
        resultSetType,
        resultSetConcurrency),
        c -> c.prepareStatement(sql, resultSetType, resultSetConcurrency));
  }

  @Override
  public PreparedStatement prepareStatement(
      final String sql, final int resultSetType, final int resultSetConcurrency, final int resultSetHoldability)
      throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () ->
            this.pluginService
                .getCurrentConnection()
                .prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability),
        sql,
        resultSetType,
        resultSetConcurrency,
        resultSetHoldability),
        c -> c.prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability));
  }

  @Override
  public PreparedStatement prepareStatement(final String sql, final int autoGeneratedKeys) throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () -> this.pluginService.getCurrentConnection().prepareStatement(sql, autoGeneratedKeys),
        sql,
        autoGeneratedKeys),
        c -> c.prepareStatement(sql, autoGeneratedKeys));
  }

  @Override
  public PreparedStatement prepareStatement(final String sql, final int[] columnIndexes) throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () -> this.pluginService.getCurrentConnection().prepareStatement(sql, columnIndexes),
        sql,
        columnIndexes),
        c -> c.prepareStatement(sql, columnIndexes));
  }

  @Override
  public PreparedStatement prepareStatement(final String sql, final String[] columnNames) throws SQLException {
    return withRebind(WrapperUtils.executeWithPlugins(
        PreparedStatement.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_PREPARESTATEMENT,
        () -> this.pluginService.getCurrentConnection().prepareStatement(sql, columnNames),
        sql,
        columnNames),
        c -> c.prepareStatement(sql, columnNames));
  }

  @Override
  public void releaseSavepoint(final Savepoint savepoint) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_RELEASESAVEPOINT)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_RELEASESAVEPOINT,
          () -> {
            if (savepoint instanceof SavepointWrapper) {
              this.pluginService.getCurrentConnection().releaseSavepoint(((SavepointWrapper) savepoint).savepoint);
            } else {
              this.pluginService.getCurrentConnection().releaseSavepoint(savepoint);
            }
          },
          savepoint);
    } else {
      if (savepoint instanceof SavepointWrapper) {
        this.pluginService.getCurrentConnection().releaseSavepoint(((SavepointWrapper) savepoint).savepoint);
      } else {
        this.pluginService.getCurrentConnection().releaseSavepoint(savepoint);
      }
    }
  }

  @Override
  public void rollback() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ROLLBACK)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ROLLBACK,
          () -> {
            this.pluginService.getCurrentConnection().rollback();
            this.pluginManagerService.setInTransaction(false);

            // After rollback, autoCommit setting restores to the latest value set by user,
            // and it is already tracked by session state service.
            // No additional handling of autoCommit is required.
          });
    } else {
      this.pluginService.getCurrentConnection().rollback();
      this.pluginManagerService.setInTransaction(false);

      // After rollback, autoCommit setting restores to the latest value set by user,
      // and it is already tracked by session state service.
      // No additional handling of autoCommit is required.
    }
  }

  @Override
  public void rollback(final Savepoint savepoint) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_ROLLBACK)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_ROLLBACK,
          () -> {
            if (savepoint instanceof SavepointWrapper) {
              this.pluginService.getCurrentConnection().rollback(((SavepointWrapper) savepoint).savepoint);
            } else {
              this.pluginService.getCurrentConnection().rollback(savepoint);
            }
            this.pluginManagerService.setInTransaction(false);
          },
          savepoint);
    } else {
      if (savepoint instanceof SavepointWrapper) {
        this.pluginService.getCurrentConnection().rollback(((SavepointWrapper) savepoint).savepoint);
      } else {
        this.pluginService.getCurrentConnection().rollback(savepoint);
      }
      this.pluginManagerService.setInTransaction(false);
    }
  }

  @Override
  public void setAutoCommit(final boolean autoCommit) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETAUTOCOMMIT)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETAUTOCOMMIT,
          () -> {
            this.pluginService.getSessionStateService().setupPristineAutoCommit();
            this.pluginService.getCurrentConnection().setAutoCommit(autoCommit);
            this.pluginService.getSessionStateService().setAutoCommit(autoCommit);
          },
          autoCommit);
    } else {
      this.pluginService.getSessionStateService().setupPristineAutoCommit();
      this.pluginService.getCurrentConnection().setAutoCommit(autoCommit);
      this.pluginService.getSessionStateService().setAutoCommit(autoCommit);
    }
  }

  @Override
  public boolean getAutoCommit() throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_GETAUTOCOMMIT)) {
      return WrapperUtils.executeWithPlugins(
          boolean.class,
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_GETAUTOCOMMIT,
          () -> {
            final boolean autoCommit = this.pluginService.getCurrentConnection().getAutoCommit();
            this.pluginService.getSessionStateService().setupPristineAutoCommit(autoCommit);
            return autoCommit;
          });
    } else {
      final boolean autoCommit = this.pluginService.getCurrentConnection().getAutoCommit();
      this.pluginService.getSessionStateService().setupPristineAutoCommit(autoCommit);
      return autoCommit;
    }
  }

  @Override
  public void setCatalog(final String catalog) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETCATALOG)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETCATALOG,
          () -> {
            this.pluginService.getSessionStateService().setupPristineCatalog();
            this.pluginService.getCurrentConnection().setCatalog(catalog);
            this.pluginService.getSessionStateService().setCatalog(catalog);
          },
          catalog);
    } else {
      this.pluginService.getSessionStateService().setupPristineCatalog();
      this.pluginService.getCurrentConnection().setCatalog(catalog);
      this.pluginService.getSessionStateService().setCatalog(catalog);
    }
  }

  @Override
  public void setClientInfo(final String name, final String value) throws SQLClientInfoException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETCLIENTINFO)) {
      WrapperUtils.runWithPlugins(
          SQLClientInfoException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETCLIENTINFO,
          () -> this.pluginService.getCurrentConnection().setClientInfo(name, value),
          name,
          value);
    } else {
      this.pluginService.getCurrentConnection().setClientInfo(name, value);
    }
  }

  @Override
  public void setClientInfo(final Properties properties) throws SQLClientInfoException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETCLIENTINFO)) {
      WrapperUtils.runWithPlugins(
          SQLClientInfoException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETCLIENTINFO,
          () -> this.pluginService.getCurrentConnection().setClientInfo(properties),
          properties);
    } else {
      this.pluginService.getCurrentConnection().setClientInfo(properties);
    }
  }

  @Override
  public void setHoldability(final int holdability) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETHOLDABILITY)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETHOLDABILITY,
          () -> {
            this.pluginService.getSessionStateService().setupPristineHoldability();
            this.pluginService.getCurrentConnection().setHoldability(holdability);
            this.pluginService.getSessionStateService().setHoldability(holdability);
          },
          holdability);
    } else {
      this.pluginService.getSessionStateService().setupPristineHoldability();
      this.pluginService.getCurrentConnection().setHoldability(holdability);
      this.pluginService.getSessionStateService().setHoldability(holdability);
    }
  }

  @Override
  public void setNetworkTimeout(final Executor executor, final int milliseconds) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETNETWORKTIMEOUT)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETNETWORKTIMEOUT,
          () -> {
            this.pluginService.getSessionStateService().setupPristineNetworkTimeout();
            this.pluginService.getCurrentConnection().setNetworkTimeout(executor, milliseconds);
            this.pluginService.getSessionStateService().setNetworkTimeout(milliseconds);
          },
          executor,
          milliseconds);
    } else {
      this.pluginService.getSessionStateService().setupPristineNetworkTimeout();
      this.pluginService.getCurrentConnection().setNetworkTimeout(executor, milliseconds);
      this.pluginService.getSessionStateService().setNetworkTimeout(milliseconds);
    }
  }

  @Override
  public Savepoint setSavepoint() throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Savepoint.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_SETSAVEPOINT,
        () -> this.pluginService.getCurrentConnection().setSavepoint());
  }

  @Override
  public Savepoint setSavepoint(final String name) throws SQLException {
    return WrapperUtils.executeWithPlugins(
        Savepoint.class,
        SQLException.class,
        this,
          this.pluginManager,
        this.pluginService.getCurrentConnection(),
        JdbcMethod.CONNECTION_SETSAVEPOINT,
        () -> this.pluginService.getCurrentConnection().setSavepoint(name),
        name);
  }

  @Override
  public void setSchema(final String schema) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETSCHEMA)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETSCHEMA,
          () -> {
            this.pluginService.getSessionStateService().setupPristineSchema();
            this.pluginService.getCurrentConnection().setSchema(schema);
            this.pluginService.getSessionStateService().setSchema(schema);
          },
          schema);
    } else {
      this.pluginService.getSessionStateService().setupPristineSchema();
      this.pluginService.getCurrentConnection().setSchema(schema);
      this.pluginService.getSessionStateService().setSchema(schema);
    }
  }

  @Override
  public void setTransactionIsolation(final int level) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETTRANSACTIONISOLATION)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETTRANSACTIONISOLATION,
          () -> {
            this.pluginService.getSessionStateService().setupPristineTransactionIsolation();
            this.pluginService.getCurrentConnection().setTransactionIsolation(level);
            this.pluginService.getSessionStateService().setTransactionIsolation(level);
          },
          level);
    } else {
      this.pluginService.getSessionStateService().setupPristineTransactionIsolation();
      this.pluginService.getCurrentConnection().setTransactionIsolation(level);
      this.pluginService.getSessionStateService().setTransactionIsolation(level);
    }
  }

  @Override
  public void setTypeMap(final Map<String, Class<?>> map) throws SQLException {
    if (this.pluginManager.mustUsePipeline(JdbcMethod.CONNECTION_SETTYPEMAP)) {
      WrapperUtils.runWithPlugins(
          SQLException.class,
          this,
          this.pluginManager,
          this.pluginService.getCurrentConnection(),
          JdbcMethod.CONNECTION_SETTYPEMAP,
          () -> {
            this.pluginService.getSessionStateService().setupPristineTypeMap();
            this.pluginService.getCurrentConnection().setTypeMap(map);
            this.pluginService.getSessionStateService().setTypeMap(map);
          },
          map);
    } else {
      this.pluginService.getSessionStateService().setupPristineTypeMap();
      this.pluginService.getCurrentConnection().setTypeMap(map);
      this.pluginService.getSessionStateService().setTypeMap(map);
    }
  }

  @Override
  public boolean isWrapperFor(final Class<?> iface) throws SQLException {
    boolean result = this.pluginService.getCurrentConnection().isWrapperFor(iface);
    if (result) {
      return true;
    }
    return this.pluginManager.isWrapperFor(iface);
  }

  @Override
  public <T> T unwrap(final Class<T> iface) throws SQLException {
    T result = this.pluginService.unwrap(iface);
    if (result != null) {
      return result;
    }
    return this.pluginService.getCurrentConnection().unwrap(iface);
  }

  public Connection getCurrentConnection() {
    return this.pluginService.getCurrentConnection();
  }

  @Override
  public String toString() {
    return super.toString() + " - " + this.pluginService.getCurrentConnection();
  }

  private static class CleanupAction implements LazyCleaner.CleaningAction {
    private final @Nullable Throwable openConnectionStacktrace;
    private final PluginService pluginService;
    private final ConnectionPluginManager pluginManager;
    private final String threadName;
    private final boolean logUnclosedConnections;
    private volatile boolean cleaned = false;

    CleanupAction(
        final @Nullable Throwable openConnectionStacktrace,
        final boolean logUnclosedConnections,
        final PluginService pluginService,
        final ConnectionPluginManager pluginManager) {

      this.openConnectionStacktrace = openConnectionStacktrace;
      this.logUnclosedConnections = logUnclosedConnections;
      this.pluginService = pluginService;
      this.pluginManager = pluginManager;
      this.threadName = Thread.currentThread().getName();
    }

    @Override
    public void onClean(boolean leak) {
      if (this.cleaned) {
        return;
      }
      this.cleaned = true;

      if (this.logUnclosedConnections && leak) {
        LOGGER.log(
            Level.WARNING,
            this.openConnectionStacktrace,
            () -> Messages.get("ConnectionWrapper.finalizingUnclosedConnection", new Object[] {this.threadName}));
      }

      try {
        if (this.pluginService instanceof CanReleaseResources) {
          ((CanReleaseResources) this.pluginService).releaseResources();
        }
      } catch (Exception e) {
        // Ignore exceptions during cleanup
      }

      try {
        this.pluginManager.releaseResources();
      } catch (Exception e) {
        // Ignore exceptions during cleanup
      }
    }
  }
}
