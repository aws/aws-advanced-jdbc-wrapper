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

package software.amazon.jdbc.plugin.failover;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.NodeChangeOptions;
import software.amazon.jdbc.PluginManagerService;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.plugin.staledns.AuroraStaleDnsHelper;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

/**
 * This plugin provides cluster-aware failover features. The plugin switches connections upon
 * detecting communication related exceptions and/or cluster topology changes.
 */
public class FailoverConnectionPlugin extends AbstractConnectionPlugin implements StateSnapshotProvider {

  private static final Logger LOGGER = Logger.getLogger(FailoverConnectionPlugin.class.getName());
  private static final String TELEMETRY_WRITER_FAILOVER = "failover to writer node";
  private static final String TELEMETRY_READER_FAILOVER = "failover to replica";

  private final Set<String> subscribedMethods;
  private final PluginService pluginService;
  private final FullServicesContainer servicesContainer;
  protected final Properties properties;
  protected boolean enableFailoverSetting;
  protected boolean enableConnectFailover;
  protected int failoverTimeoutMsSetting;
  protected int failoverClusterTopologyRefreshRateMsSetting;
  protected int failoverWriterReconnectIntervalMsSetting;
  protected int failoverReaderConnectTimeoutMsSetting;
  protected @Nullable FailoverMode failoverMode;
  private boolean telemetryFailoverAdditionalTopTraceSetting;

  private final AtomicBoolean closedExplicitly = new AtomicBoolean(false);
  protected @Nullable String closedReason = null;
  private final RdsUtils rdsHelper;
  protected @Nullable WriterFailoverHandler writerFailoverHandler = null;
  protected @Nullable ReaderFailoverHandler readerFailoverHandler = null;
  private @Nullable Throwable lastExceptionDealtWith = null;
  private PluginManagerService pluginManagerService;
  private boolean isInTransaction = false;
  private @Nullable RdsUrlType rdsUrlType = null;
  private HostListProviderService hostListProviderService;
  private final AuroraStaleDnsHelper staleDnsHelper;
  private Supplier<WriterFailoverHandler> writerFailoverHandlerSupplier;
  private Supplier<ReaderFailoverHandler> readerFailoverHandlerSupplier;

  public static final AwsWrapperProperty FAILOVER_CLUSTER_TOPOLOGY_REFRESH_RATE_MS =
      new AwsWrapperProperty(
          "failoverClusterTopologyRefreshRateMs",
          "2000",
          "Cluster topology refresh rate in millis during a writer failover process. "
              + "During the writer failover process, "
              + "cluster topology may be refreshed at a faster pace than normal to speed up "
              + "discovery of the newly promoted writer.").nonNegative();

  public static final AwsWrapperProperty FAILOVER_TIMEOUT_MS =
      new AwsWrapperProperty(
          "failoverTimeoutMs",
          "300000",
          "Maximum allowed time for the failover process.").nonNegative();

  public static final AwsWrapperProperty FAILOVER_WRITER_RECONNECT_INTERVAL_MS =
      new AwsWrapperProperty(
          "failoverWriterReconnectIntervalMs",
          "2000",
          "Interval of time to wait between attempts to reconnect to a failed writer during a "
              + "writer failover process.").nonNegative();

  public static final AwsWrapperProperty FAILOVER_READER_CONNECT_TIMEOUT_MS =
      new AwsWrapperProperty(
          "failoverReaderConnectTimeoutMs",
          "30000",
          "Reader connection attempt timeout during a reader failover process.").nonNegative();

  public static final AwsWrapperProperty ENABLE_CLUSTER_AWARE_FAILOVER =
      new AwsWrapperProperty(
          "enableClusterAwareFailover", "true",
          "Enable/disable cluster-aware failover logic");

  public static final AwsWrapperProperty ENABLE_CONNECT_FAILOVER =
      new AwsWrapperProperty(
          "enableConnectFailover", "false",
          "Enable/disable cluster-aware failover if the initial connection to the database fails due to a "
              + "network exception. Note that this may result in a connection to a different instance in the cluster "
              + "than was specified by the URL.");

  public static final AwsWrapperProperty FAILOVER_MODE =
      new AwsWrapperProperty(
          "failoverMode", null,
          "Set node role to follow during failover.");

  public static final AwsWrapperProperty TELEMETRY_FAILOVER_ADDITIONAL_TOP_TRACE =
      new AwsWrapperProperty(
          "telemetryFailoverAdditionalTopTrace", "false",
          "Post an additional top-level trace for failover process.");

  public static final AwsWrapperProperty SKIP_FAILOVER_ON_INTERRUPTED_THREAD =
      new AwsWrapperProperty(
          "skipFailoverOnInterruptedThread", "false",
          "Enable to skip failover if the current thread is interrupted.");

  private final @Nullable TelemetryCounter failoverWriterTriggeredCounter;
  private final @Nullable TelemetryCounter failoverWriterSuccessCounter;
  private final @Nullable TelemetryCounter failoverWriterFailedCounter;
  private final @Nullable TelemetryCounter failoverReaderTriggeredCounter;
  private final @Nullable TelemetryCounter failoverReaderSuccessCounter;
  private final @Nullable TelemetryCounter failoverReaderFailedCounter;

  private boolean skipFailoverOnInterruptedThread;

  static {
    PropertyDefinition.registerPluginProperties(FailoverConnectionPlugin.class);
  }

  public FailoverConnectionPlugin(final FullServicesContainer servicesContainer, final Properties properties) {
    this(servicesContainer, properties, new RdsUtils());
  }

  // initSettings() only reads/writes this plugin's own fields during construction; calling it on the
  // partially-initialized receiver is safe here.
  @SuppressWarnings("method.invocation")
  FailoverConnectionPlugin(
      final FullServicesContainer servicesContainer,
      final Properties properties,
      final RdsUtils rdsHelper) {
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.properties = properties;
    this.rdsHelper = rdsHelper;

    if (pluginService instanceof PluginManagerService) {
      this.pluginManagerService = (PluginManagerService) pluginService;
    }

    initSettings();

    this.staleDnsHelper = new AuroraStaleDnsHelper(this.pluginService);

    final HashSet<String> methods = new HashSet<>();
    if (this.enableFailoverSetting) {
      methods.add(JdbcMethod.CONNECTION_CLOSE.methodName);
      methods.add(JdbcMethod.CONNECTION_ABORT.methodName);

      /* Hikari need to clear warnings on a connection before returning it back to a pool. And a current
      connection might be closed since recent failover so failover plugin needs to handle it. */
      methods.add(JdbcMethod.CONNECTION_CLEARWARNINGS.methodName);

      /* Open Liberty calls getMoreResults on a PreparedStatement before returning it to its
      statement cache. If the statement is bound to a stale connection after failover, the
      failover plugin needs to handle it so the statement is not silently cached and reused. */
      methods.add(JdbcMethod.PREPAREDSTATEMENT_GETMORERESULTS.methodName);

      methods.add(JdbcMethod.INITHOSTPROVIDER.methodName);
      methods.add(JdbcMethod.CONNECT.methodName);
      methods.add(JdbcMethod.NOTIFYCONNECTIONCHANGED.methodName);
      methods.add(JdbcMethod.NOTIFYNODELISTCHANGED.methodName);
      methods.addAll(this.pluginService.getTargetDriverDialect().getNetworkBoundMethodNames(this.properties));
    }
    this.subscribedMethods = Collections.unmodifiableSet(methods);

    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    this.failoverWriterTriggeredCounter = telemetryFactory.createCounter("writerFailover.triggered.count");
    this.failoverWriterSuccessCounter = telemetryFactory.createCounter("writerFailover.completed.success.count");
    this.failoverWriterFailedCounter = telemetryFactory.createCounter("writerFailover.completed.failed.count");
    this.failoverReaderTriggeredCounter = telemetryFactory.createCounter("readerFailover.triggered.count");
    this.failoverReaderSuccessCounter = telemetryFactory.createCounter("readerFailover.completed.success.count");
    this.failoverReaderFailedCounter = telemetryFactory.createCounter("readerFailover.completed.failed.count");
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return subscribedMethods;
  }

  // The `return result` at the end is only reached when jdbcMethodFunc.call() succeeded; the exception
  // handlers (dealWithIllegalStateException/dealWithOriginalException) always throw. The checker cannot
  // see that guarantee, so the possibly-null `result` return is suppressed here. This mirrors
  // AbstractConnectionPlugin.execute, which returns jdbcMethodFunc.call() directly (also possibly null).
  @SuppressWarnings("return")
  @Override
  public <T, E extends Exception> T execute(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final Object methodInvokeOn,
      final String methodName,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object[] jdbcMethodArgs)
      throws E {

    try {
      if (this.enableFailoverSetting
          && !this.canDirectExecute(methodName)
          && !this.closedExplicitly.get()
          && this.pluginService.getCurrentConnection() != null
          && this.pluginService.getCurrentConnection().isClosed()) {
        this.pickNewConnection();
      }
    } catch (SQLException ex) {
      throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, ex);
    }

    boolean isCloseOrAbortMethod = JdbcMethod.CONNECTION_ABORT.methodName.equals(methodName)
        || JdbcMethod.CONNECTION_CLOSE.methodName.equals(methodName);

    if (!this.enableFailoverSetting || canDirectExecute(methodName)) {
      T result = jdbcMethodFunc.call();
      if (isCloseOrAbortMethod) {
        this.closedExplicitly.set(true);
      }

      return result;
    }

    try {
      if (this.pluginService.getCurrentConnection().isClosed() && !allowedOnClosedConnection(methodName)) {
        invalidInvocationOnClosedConnection();
      }
    } catch (final SQLException ex) {
      throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, ex);
    }

    T result = null;

    try {
      result = jdbcMethodFunc.call();
      if (isCloseOrAbortMethod) {
        this.closedExplicitly.set(true);
      }
    } catch (final IllegalStateException e) {
      dealWithIllegalStateException(e, exceptionClass);
    } catch (final Exception e) {
      this.dealWithOriginalException(e, null, exceptionClass);
    }

    return result;
  }

  @Override
  public void initHostProvider(
      final String driverProtocol,
      final String initialUrl,
      final Properties properties,
      final HostListProviderService hostListProviderService,
      final JdbcCallable<Void, SQLException> initHostProviderFunc)
      throws SQLException {
    initHostProvider(
        hostListProviderService,
        initHostProviderFunc,
        () ->
            new ClusterAwareReaderFailoverHandler(
                this.servicesContainer,
                this.properties,
                this.failoverTimeoutMsSetting,
                this.failoverReaderConnectTimeoutMsSetting,
                this.failoverMode == FailoverMode.STRICT_READER),
        () -> {
          // failoverWriter() always initializes readerFailoverHandler before invoking this supplier,
          // so this guard is unreachable on normal paths; it captures the field for null-safety.
          final ReaderFailoverHandler readerFailoverHandler = this.readerFailoverHandler;
          if (readerFailoverHandler == null) {
            throw new IllegalStateException(
                Messages.get("Failover.readerFailoverHandlerNotInitialized"));
          }
          return new ClusterAwareWriterFailoverHandler(
              this.servicesContainer,
              readerFailoverHandler,
              this.properties,
              this.failoverTimeoutMsSetting,
              this.failoverClusterTopologyRefreshRateMsSetting,
              this.failoverWriterReconnectIntervalMsSetting);
        });
  }

  void initHostProvider(
      final HostListProviderService hostListProviderService,
      final JdbcCallable<Void, SQLException> initHostProviderFunc,
      final Supplier<ReaderFailoverHandler> readerFailoverHandlerSupplier,
      final Supplier<WriterFailoverHandler> writerFailoverHandlerSupplier)
      throws SQLException {
    this.readerFailoverHandlerSupplier = readerFailoverHandlerSupplier;
    this.writerFailoverHandlerSupplier = writerFailoverHandlerSupplier;

    this.hostListProviderService = hostListProviderService;
    if (!this.enableFailoverSetting) {
      return;
    }

    initHostProviderFunc.call();
  }

  @Override
  public void notifyNodeListChanged(final Map<String, EnumSet<NodeChangeOptions>> changes) {

    if (!this.enableFailoverSetting) {
      return;
    }

    try {
      if (LOGGER.isLoggable(Level.FINEST)) {
        final StringBuilder sb = new StringBuilder("Changes:");
        for (final Map.Entry<String, EnumSet<NodeChangeOptions>> change : changes.entrySet()) {
          if (sb.length() > 0) {
            sb.append("\n");
          }
          sb.append(String.format("\tHost '%s': %s", change.getKey(), change.getValue()));
        }
        LOGGER.finest(sb.toString());
      }

      final HostSpec currentHost = this.pluginService.getCurrentHostSpec();
      final String url = currentHost.getUrl();
      if (isNodeStillValid(url, changes)) {
        return;
      }

      LOGGER.fine(() -> Messages.get("Failover.invalidNode", new Object[]{currentHost}));
    } finally {
      this.staleDnsHelper.notifyNodeListChanged(changes);
    }
  }

  private boolean isNodeStillValid(final String node, final Map<String, EnumSet<NodeChangeOptions>> changes) {
    if (changes.containsKey(node)) {
      final EnumSet<NodeChangeOptions> options = changes.get(node);
      return !options.contains(NodeChangeOptions.NODE_DELETED) && !options.contains(NodeChangeOptions.WENT_DOWN);
    }
    return true;
  }

  public boolean isFailoverEnabled() {
    return this.enableFailoverSetting
        && !RdsUrlType.RDS_PROXY.equals(this.rdsUrlType)
        && !RdsUrlType.RDS_PROXY_ENDPOINT.equals(this.rdsUrlType)
        && !Utils.isNullOrEmpty(this.pluginService.getAllHosts());
  }

  private void initSettings() {
    this.enableFailoverSetting = ENABLE_CLUSTER_AWARE_FAILOVER.getBoolean(this.properties);
    this.enableConnectFailover = ENABLE_CONNECT_FAILOVER.getBoolean(this.properties);
    this.failoverTimeoutMsSetting = FAILOVER_TIMEOUT_MS.getInteger(this.properties);
    this.failoverClusterTopologyRefreshRateMsSetting =
        FAILOVER_CLUSTER_TOPOLOGY_REFRESH_RATE_MS.getInteger(this.properties);
    this.failoverWriterReconnectIntervalMsSetting = FAILOVER_WRITER_RECONNECT_INTERVAL_MS.getInteger(this.properties);
    this.failoverReaderConnectTimeoutMsSetting = FAILOVER_READER_CONNECT_TIMEOUT_MS.getInteger(this.properties);
    this.telemetryFailoverAdditionalTopTraceSetting =
        TELEMETRY_FAILOVER_ADDITIONAL_TOP_TRACE.getBoolean(this.properties);
    this.skipFailoverOnInterruptedThread = SKIP_FAILOVER_ON_INTERRUPTED_THREAD.getBoolean(this.properties);
  }

  protected void initFailoverMode() {
    if (this.rdsUrlType == null) {
      this.failoverMode = FailoverMode.fromValue(FAILOVER_MODE.getString(this.properties));
      final HostSpec initialHostSpec = this.hostListProviderService.getInitialConnectionHostSpec();
      this.rdsUrlType = this.rdsHelper.identifyRdsType(initialHostSpec.getHost());

      if (this.failoverMode == null) {
        this.failoverMode = this.rdsUrlType == RdsUrlType.RDS_READER_CLUSTER
            ? FailoverMode.READER_OR_WRITER
            : FailoverMode.STRICT_WRITER;
      }

      LOGGER.finer(
          () -> Messages.get(
              "Failover.parameterValue",
              new Object[]{"failoverMode", this.failoverMode}));
    }
  }

  private void invalidInvocationOnClosedConnection() throws SQLException {
    if (!this.closedExplicitly.get()) {
      this.closedReason = null;
      pickNewConnection();

      // "The active SQL connection has changed. Please re-configure session state if required."
      LOGGER.info(Messages.get("Failover.connectionChangedError"));
      throw new FailoverSuccessSQLException();
    } else {
      String reason = Messages.get("Failover.noOperationsAfterConnectionClosed");
      if (this.closedReason != null) {
        reason += (" " + this.closedReason);
      }

      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, reason, SqlState.CONNECTION_NOT_OPEN.getState());
    }
  }

  protected void updateTopology(final boolean forceUpdate) throws SQLException {
    final Connection connection = this.pluginService.getCurrentConnection();
    if (!isFailoverEnabled() || connection == null || connection.isClosed()) {
      return;
    }
    if (forceUpdate) {
      this.pluginService.forceRefreshHostList();
    } else {
      this.pluginService.refreshHostList();
    }
  }

  /**
   * Checks if the given method is allowed on closed connections.
   *
   * @return true if the given method is allowed on closed connections
   */
  private boolean allowedOnClosedConnection(final String methodName) {
    TargetDriverDialect dialect = this.pluginService.getTargetDriverDialect();
    return dialect.getAllowedOnConnectionMethodNames().contains(methodName);
  }

  /**
   * Connects this dynamic failover connection proxy to the host pointed out by the given host
   * index.
   * <p></p>
   * The method assumes that current connection is not setup. If it's not true, a session state
   * transfer from the current connection to a new one may be necessary. This should be handled by callee.
   *
   * @param host The host.
   * @throws SQLException if an error occurs
   */
  private void connectTo(final HostSpec host) throws SQLException {
    try {
      this.pluginService.setCurrentConnection(createConnectionForHost(host), host);

      LOGGER.fine(
          () -> Messages.get(
              "Failover.establishedConnection",
              new Object[]{host}));
    } catch (final SQLException e) {
      if (this.pluginService.getCurrentConnection() != null) {
        final String msg = "Connection to "
            + (isWriter(host) ? "writer" : "reader")
            + " host '"
            + host.getUrl()
            + "' failed";
        LOGGER.warning(() -> String.format("%s: %s", msg, e.getMessage()));
      }
      throw e;
    }
  }

  /**
   * Checks if the given host index points to the primary host.
   *
   * @param hostSpec The current host.
   * @return true if so
   */
  private boolean isWriter(final HostSpec hostSpec) {
    return hostSpec.getRole() == HostRole.WRITER;
  }

  private void throwFailoverFailedException(final String message) throws SQLException {
    LOGGER.severe(message);
    throw new FailoverFailedSQLException(message);
  }

  private boolean shouldAttemptReaderConnection() {
    final List<HostSpec> topology = this.pluginService.getHosts();
    if (Utils.isNullOrEmpty(topology) || this.failoverMode == FailoverMode.STRICT_WRITER) {
      return false;
    }

    for (final HostSpec hostSpec : topology) {
      if (hostSpec.getRole() == HostRole.READER) {
        return true;
      }
    }
    return false;
  }

  private <E extends Exception> void dealWithOriginalException(
      final @Nullable Throwable originalException,
      final @Nullable Throwable wrapperException,
      final Class<E> exceptionClass) throws E {
    @Nullable Throwable exceptionToThrow = wrapperException;
    if (originalException != null) {
      LOGGER.finer(() -> Messages.get("Failover.detectedException", new Object[]{originalException.getMessage()}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.detectedException", new Object[]{originalException.getMessage()}));
      if (this.lastExceptionDealtWith != originalException
          && shouldExceptionTriggerConnectionSwitch(originalException)) {
        invalidateCurrentConnection();
        this.pluginService.setAvailability(
            this.pluginService.getCurrentHostSpec(), HostAvailability.NOT_AVAILABLE);
        try {
          pickNewConnection();
        } catch (final SQLException e) {
          throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, e);
        }
        this.lastExceptionDealtWith = originalException;
      }

      if (originalException instanceof Error) {
        throw (Error) originalException;
      }
      exceptionToThrow = originalException;
    }

    if (exceptionToThrow instanceof Error) {
      throw (Error) exceptionToThrow;
    }

    if (exceptionToThrow == null) {
      // Unreachable on current call paths: callers always supply a non-null original or wrapper
      // exception, so exceptionToThrow is non-null here. Guard added for null-safety only.
      return;
    }

    throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, exceptionToThrow);
  }

  /**
   * Creates a new physical connection for the given {@link HostSpec}.
   *
   * @param baseHostSpec The host info instance to base the connection off of.
   * @return The new Connection instance.
   * @throws SQLException if an error occurs
   */
  protected Connection createConnectionForHost(final HostSpec baseHostSpec) throws SQLException {
    return this.pluginService.connect(baseHostSpec, properties);
  }

  protected <E extends Exception> void dealWithIllegalStateException(
      final IllegalStateException e,
      final Class<E> exceptionClass) throws E {
    dealWithOriginalException(e.getCause(), e, exceptionClass);
  }

  /**
   * Initiates the failover procedure. This process tries to establish a new connection to an
   * instance in the topology.
   *
   * @param failedHost The host with network errors.
   * @param isInitialConnection The flag that indicates whether it is an initial connection
   * @throws SQLException if an error occurs
   */
  protected void failover(final @Nullable HostSpec failedHost, boolean isInitialConnection) throws SQLException {
    // Failover cannot be skipped (the current connection is broken) and cannot preserve an XA
    // branch. Fail fast so the transaction manager rolls the branch back, instead of swapping the
    // physical connection out from under the XA session.
    if (this.pluginService.isXaTransactionActive()) {
      throw new XaFailoverNotSupportedSQLException();
    }

    if (failedHost != null) {
      this.pluginService.setAvailability(failedHost, HostAvailability.NOT_AVAILABLE);
    }

    if (this.failoverMode == FailoverMode.STRICT_WRITER) {
      failoverWriter(isInitialConnection);
    } else {
      failoverReader(failedHost);
    }
  }

  protected void failoverReader(final @Nullable HostSpec failedHostSpec) throws SQLException {
    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_READER_FAILOVER, TelemetryTraceLevel.NESTED);
    if (this.failoverReaderTriggeredCounter != null) {
      this.failoverReaderTriggeredCounter.inc();
    }

    if (this.readerFailoverHandler == null) {
      if (this.readerFailoverHandlerSupplier == null) {
        throw SqlExceptionFactory.create(
            SqlState.GENERAL_ERROR, Messages.get("Failover.nullReaderFailoverHandlerSupplier"));
      }
      this.readerFailoverHandler = this.readerFailoverHandlerSupplier.get();
    }
    final ReaderFailoverHandler readerFailoverHandler = this.readerFailoverHandler;

    final long failoverStartNano = System.nanoTime();

    try {
      LOGGER.fine(() -> Messages.get("Failover.startReaderFailover"));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.startReaderFailover"));

      HostSpec failedHost = null;
      if (failedHostSpec != null && failedHostSpec.getRawAvailability() == HostAvailability.AVAILABLE) {
        failedHost = failedHostSpec;
      }

      final ReaderFailoverResult result =
          readerFailoverHandler.failover(this.pluginService.getHosts(), failedHost);
      if (result != null) {
        final SQLException exception = result.getException();
        if (exception != null) {
          throw exception;
        }

        updateHostAvailability(readerFailoverHandler.getHostAvailabilityMap());
      }

      if (result == null || !result.isConnected()) {
        throwFailoverFailedException(Messages.get("Failover.unableToConnectToReader"));
        return;
      }

      final Connection newConnection = result.getConnection();
      final HostSpec newHost = result.getHost();
      if (newConnection == null || newHost == null) {
        // A connected reader result always carries a non-null connection and host, so this is
        // unreachable on normal paths; it mirrors the failure handling above for null-safety.
        throwFailoverFailedException(Messages.get("Failover.unableToConnectToReader"));
        return;
      }
      this.pluginService.setCurrentConnection(newConnection, newHost);
      updateTopology(true);

      LOGGER.info(
          () -> Messages.get(
              "Failover.establishedConnection",
              new Object[] {this.pluginService.getCurrentHostSpec()}));
      throwFailoverSuccessException();
    } catch (FailoverSuccessSQLException ex) {
      if (this.failoverReaderSuccessCounter != null) {
        this.failoverReaderSuccessCounter.inc();
      }
      if (telemetryContext != null) {
        telemetryContext.setSuccess(true);
        telemetryContext.setException(ex);
      }
      throw ex;
    } catch (Exception ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(false);
        telemetryContext.setException(ex);
      }
      if (this.failoverReaderFailedCounter != null) {
        this.failoverReaderFailedCounter.inc();
      }
      throw ex;
    } finally {
      final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartNano);
      LOGGER.finest(() -> Messages.get(
          "Failover.readerFailoverElapsed",
          new Object[]{elapsedMillis}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get(
              "Failover.readerFailoverElapsed",
              new Object[]{elapsedMillis}));

      this.readerFailoverHandler = null;
      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
      }
    }
  }

  protected void throwFailoverSuccessException() throws SQLException {
    if (isInTransaction || Boolean.TRUE.equals(this.pluginService.isInTransaction())) {
      if (this.pluginManagerService != null) {
        this.pluginManagerService.setInTransaction(false);
      }
      // "Transaction resolution unknown. Please re-configure session state if required and try
      // restarting transaction."
      final String errorMessage = Messages.get("Failover.transactionResolutionUnknownError");
      LOGGER.info(errorMessage);
      throw new TransactionStateUnknownSQLException();
    } else {
      // "The active SQL connection has changed due to a connection failure. Please re-configure
      // session state if required. "
      LOGGER.info(() -> Messages.get("Failover.connectionChangedError"));
      throw new FailoverSuccessSQLException();
    }
  }

  protected void failoverWriter(boolean isInitialConnection) throws SQLException {
    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_WRITER_FAILOVER, TelemetryTraceLevel.NESTED);
    if (this.failoverWriterTriggeredCounter != null) {
      this.failoverWriterTriggeredCounter.inc();
    }

    // The writer failover handler uses the reader failover handler, so we need to make sure it has been instantiated.
    if (this.readerFailoverHandler == null) {
      if (this.readerFailoverHandlerSupplier == null) {
        throw SqlExceptionFactory.create(
            SqlState.GENERAL_ERROR, Messages.get("Failover.nullReaderFailoverHandlerSupplier"));
      }
      this.readerFailoverHandler = this.readerFailoverHandlerSupplier.get();
    }

    if (this.writerFailoverHandler == null) {
      if (this.writerFailoverHandlerSupplier == null) {
        throw SqlExceptionFactory.create(
            SqlState.GENERAL_ERROR, Messages.get("Failover.nullWriterFailoverHandlerSupplier"));
      }
      this.writerFailoverHandler = this.writerFailoverHandlerSupplier.get();
    }
    final WriterFailoverHandler writerFailoverHandler = this.writerFailoverHandler;

    long failoverStartTimeNano = System.nanoTime();

    try {
      LOGGER.info(() -> Messages.get("Failover.startWriterFailover"));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.startWriterFailover"));

      final WriterFailoverResult failoverResult =
          writerFailoverHandler.failover(this.pluginService.getAllHosts());
      if (failoverResult != null) {
        final SQLException exception = failoverResult.getException();
        if (exception != null) {
          throw exception;
        }
      }

      if (failoverResult == null || !failoverResult.isConnected()) {
        throwFailoverFailedException(Messages.get("Failover.unableToConnectToWriter"));
        return;
      }

      final @Nullable List<HostSpec> hosts = failoverResult.getTopology();
      final HostSpec writerHostSpec = hosts == null ? null : Utils.getWriter(hosts);
      if (writerHostSpec == null) {
        throwFailoverFailedException(
            Messages.get(
                "Failover.noWriterHostAfterReconnecting",
                new Object[]{LogUtils.logTopology(hosts, "")}));
        return;
      }

      final @Nullable Connection conn = failoverResult.getNewConnection();
      // A connected writer result carries a non-null connection on all normal paths; the null
      // guards below preserve the original behavior (which passed the connection straight through)
      // without adding a failure path, and simply avoid passing null to the non-null-typed callees.
      if (isInitialConnection && conn != null) {
        this.pluginService.updateDialect(conn);
      }

      this.pluginService.forceRefreshHostList();
      updateHostAvailability(writerFailoverHandler.getHostAvailabilityMap());

      final List<HostSpec> allowedHosts = this.pluginService.getHosts();
      if (!Utils.containsHostAndPort(allowedHosts, writerHostSpec.getHostAndPort())) {
        throwFailoverFailedException(
            Messages.get("Failover.newWriterNotAllowed",
                new Object[] {writerHostSpec.getUrl(), LogUtils.logTopology(allowedHosts, "")}));
        return;
      }

      if (conn != null) {
        this.pluginService.setCurrentConnection(conn, writerHostSpec);
      }

      LOGGER.fine(
          () -> Messages.get(
              "Failover.establishedConnection",
              new Object[]{this.pluginService.getCurrentHostSpec()}));

      throwFailoverSuccessException();
    } catch (FailoverSuccessSQLException ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(true);
        telemetryContext.setException(ex);
      }
      if (this.failoverWriterSuccessCounter != null) {
        this.failoverWriterSuccessCounter.inc();
      }
      throw ex;
    } catch (Exception ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(false);
        telemetryContext.setException(ex);
      }
      if (this.failoverWriterFailedCounter != null) {
        this.failoverWriterFailedCounter.inc();
      }
      throw ex;
    } finally {
      final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartTimeNano);
      LOGGER.finest(() -> Messages.get(
          "Failover.writerFailoverElapsed",
          new Object[]{elapsedMillis}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get(
              "Failover.writerFailoverElapsed",
              new Object[]{elapsedMillis}));
      this.writerFailoverHandler = null;
      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
      }
    }
  }

  private void updateHostAvailability(Map<String, HostAvailability> hostAvailabilityMap) {
    if (hostAvailabilityMap == null || hostAvailabilityMap.isEmpty()) {
      return;
    }

    List<HostSpec> allHosts = this.pluginService.getAllHosts();
    for (HostSpec host : allHosts) {
      HostAvailability availability = hostAvailabilityMap.get(host.getHost());
      if (availability != null) {
        host.setAvailability(availability);
      }
    }
  }

  protected void invalidateCurrentConnection() {
    final Connection conn = this.pluginService.getCurrentConnection();
    if (conn == null) {
      return;
    }

    if (Boolean.TRUE.equals(this.pluginService.isInTransaction())) {
      isInTransaction = true;
      try {
        conn.rollback();
      } catch (final SQLException e) {
        // swallow this exception
      }
    }

    try {
      if (!conn.isClosed()) {
        conn.close();
      }
    } catch (final SQLException e) {
      // swallow this exception, current connection should be useless anyway.
    }
  }

  protected void pickNewConnection() throws SQLException {
    if (this.pluginService.getCurrentConnection().isClosed() && this.closedExplicitly.get()) {
      LOGGER.fine(() -> Messages.get("Failover.transactionResolutionUnknownError"));
      return;
    }

    if (this.skipFailoverOnInterruptedThread && Thread.currentThread().isInterrupted()) {
      LOGGER.fine(() -> Messages.get("Failover.skipFailoverOnInterruptedThread"));
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR,
          Messages.get("Failover.skipFailoverOnInterruptedThread"),
          SqlState.CONNECTION_NOT_OPEN.getState());
    }

    if (this.pluginService.getCurrentConnection() == null && !shouldAttemptReaderConnection()) {
      final HostSpec writerHost = Utils.getWriter(this.pluginService.getAllHosts());
      if (writerHost != null) {
        try {
          connectTo(writerHost);
        } catch (final SQLException e) {
          failover(writerHost, false);
        }
      } else {
        // No writer host is known; initiate failover directly, mirroring the catch path. On normal
        // paths a writer host is present, so this branch is unreachable.
        failover(null, false);
      }
    } else {
      failover(this.pluginService.getCurrentHostSpec(), false);
    }
  }

  protected boolean shouldExceptionTriggerConnectionSwitch(final Throwable t) {
    if (this.closedExplicitly.get()) {
      return false;
    }

    if (!isFailoverEnabled()) {
      LOGGER.fine(() -> Messages.get("Failover.failoverDisabled"));
      return false;
    }

    if (this.skipFailoverOnInterruptedThread && Thread.currentThread().isInterrupted()) {
      LOGGER.fine(() -> Messages.get("Failover.skipFailoverOnInterruptedThread"));
      return false;
    }

    String sqlState = null;
    if (t instanceof SQLException) {
      sqlState = ((SQLException) t).getSQLState();
    }

    if (sqlState == null) {
      return false;
    }

    if (this.pluginService.isNetworkException(t, this.pluginService.getTargetDriverDialect())) {
      return true;
    }

    // For STRICT_WRITER failover mode when connection exception indicate that the connection's in read-only mode,
    // initiate a failover by returning true. Not when the application itself made the connection read-only: a new
    // connection would inherit that state and fail the same way.
    return this.failoverMode == FailoverMode.STRICT_WRITER
      && this.pluginService.isReadOnlyConnectionException(t, this.pluginService.getTargetDriverDialect())
      && !this.isReadOnlyRequestedByApplication();
  }

  /**
   * Whether the application set the connection read-only through {@code setReadOnly(true)}. A read-only error on
   * such a connection is the application's own doing, not a sign that the connection landed on a reader.
   */
  protected boolean isReadOnlyRequestedByApplication() {
    try {
      return this.pluginService.getSessionStateService().getReadOnly().orElse(false);
    } catch (SQLException ex) {
      return false;
    }
  }

  /**
   * Check whether the method provided can be executed directly without the failover functionality.
   *
   * @param methodName The name of the method that is being called
   * @return true if the method can be executed directly; false otherwise.
   */
  private boolean canDirectExecute(final String methodName) {
    return (methodName.equals(JdbcMethod.CONNECTION_CLOSE.methodName)
        || methodName.equals(JdbcMethod.CONNECTION_ISCLOSED.methodName)
        || methodName.equals(JdbcMethod.CONNECTION_ABORT.methodName));
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {
    this.initFailoverMode();

    Connection conn = null;
    try {
      conn = this.staleDnsHelper.getVerifiedConnection(
          isInitialConnection, this.hostListProviderService, hostSpec, props, connectFunc);
    } catch (final SQLException e) {
      if (!this.enableConnectFailover || !shouldExceptionTriggerConnectionSwitch(e)) {
        throw e;
      }

      try {
        failover(this.pluginService.getCurrentHostSpec(), isInitialConnection);
      } catch (FailoverSuccessSQLException failoverSuccessException) {
        conn = this.pluginService.getCurrentConnection();
      }
    }

    if (conn == null) {
      // This should be unreachable, the above logic will either get a connection successfully or throw an exception.
      throw SqlExceptionFactory.create(SqlState.CONNECTION_UNABLE_TO_CONNECT, Messages.get("Failover.unableToConnect"));
    }

    if (isInitialConnection) {
      this.pluginService.refreshHostList();
    }

    return conn;
  }

  // The below methods are for testing purposes
  void setRdsUrlType(final RdsUrlType rdsUrlType) {
    this.rdsUrlType = rdsUrlType;
  }

  void setWriterFailoverHandler(final WriterFailoverHandler writerFailoverHandler) {
    this.writerFailoverHandler = writerFailoverHandler;
  }

  void setReaderFailoverHandler(final ReaderFailoverHandler readerFailoverHandler) {
    this.readerFailoverHandler = readerFailoverHandler;
  }

  @Override
  public List<Pair<String, Object>> getSnapshotState() {
    final List<Pair<String, Object>> state = new ArrayList<>();
    PropertyUtils.addSnapshotState(state, "properties", this.properties);
    state.add(Pair.create("enableFailoverSetting", this.enableFailoverSetting));
    state.add(Pair.create("enableConnectFailover", this.enableConnectFailover));
    state.add(Pair.create("failoverTimeoutMsSetting", this.failoverTimeoutMsSetting));
    state.add(Pair.create("failoverClusterTopologyRefreshRateMsSetting",
        this.failoverClusterTopologyRefreshRateMsSetting));
    state.add(Pair.create("failoverWriterReconnectIntervalMsSetting", this.failoverWriterReconnectIntervalMsSetting));
    state.add(Pair.create("failoverReaderConnectTimeoutMsSetting", this.failoverReaderConnectTimeoutMsSetting));
    state.add(Pair.create("failoverMode", this.failoverMode != null ? this.failoverMode.toString() : "null"));
    state.add(Pair.create("closedExplicitly", this.closedExplicitly.get()));
    state.add(Pair.create("closedReason", this.closedReason != null ? this.closedReason : "null"));
    state.add(Pair.create("isInTransaction", this.isInTransaction));
    state.add(Pair.create("rdsUrlType", this.rdsUrlType != null ? this.rdsUrlType.toString() : "null"));
    state.add(Pair.create("skipFailoverOnInterruptedThread", this.skipFailoverOnInterruptedThread));
    return state;
  }
}
