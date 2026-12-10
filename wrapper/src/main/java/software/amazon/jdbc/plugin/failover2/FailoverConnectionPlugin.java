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

package software.amazon.jdbc.plugin.failover2;

import static software.amazon.jdbc.plugin.failover.FailoverMode.STRICT_READER;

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
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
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
import software.amazon.jdbc.RandomHostSelector;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.plugin.failover.FailoverFailedSQLException;
import software.amazon.jdbc.plugin.failover.FailoverMode;
import software.amazon.jdbc.plugin.failover.FailoverSuccessSQLException;
import software.amazon.jdbc.plugin.failover.TransactionStateUnknownSQLException;
import software.amazon.jdbc.plugin.failover.UnsupportedReaderHostSelectorStrategySQLException;
import software.amazon.jdbc.plugin.failover.XaFailoverNotSupportedSQLException;
import software.amazon.jdbc.plugin.staledns.AuroraStaleDnsHelper;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.RetryUtil;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

/**
 * Failover Plugin v.2
 * This plugin provides cluster-aware failover features. The plugin switches connections upon
 * detecting communication related exceptions and/or cluster topology changes.
 */
public class FailoverConnectionPlugin extends AbstractConnectionPlugin implements StateSnapshotProvider {

  private static final Logger LOGGER = Logger.getLogger(FailoverConnectionPlugin.class.getName());
  private static final String TELEMETRY_WRITER_FAILOVER = "failover to writer node";
  private static final String TELEMETRY_READER_FAILOVER = "failover to replica";

  public static final AwsWrapperProperty FAILOVER_TIMEOUT_MS =
      new AwsWrapperProperty(
          "failoverTimeoutMs",
          "300000",
          "Maximum allowed time for the failover process.").nonNegative();

  public static final AwsWrapperProperty FAILOVER_MODE =
      new AwsWrapperProperty(
          "failoverMode", null,
          "Set node role to follow during failover.");

  public static final AwsWrapperProperty TELEMETRY_FAILOVER_ADDITIONAL_TOP_TRACE =
      new AwsWrapperProperty(
          "telemetryFailoverAdditionalTopTrace", "false",
          "Post an additional top-level trace for failover process.");

  public static final AwsWrapperProperty FAILOVER_READER_HOST_SELECTOR_STRATEGY =
      new AwsWrapperProperty(
          "failoverReaderHostSelectorStrategy",
          "random",
          "The strategy that should be used to select a new reader host while opening a new connection.");

  public static final AwsWrapperProperty ENABLE_CONNECT_FAILOVER =
      new AwsWrapperProperty(
          "enableConnectFailover", "false",
          "Enable/disable cluster-aware failover if the initial connection to the database fails due to a "
              + "network exception. Note that this may result in a connection to a different instance in the cluster "
              + "than was specified by the URL.");

  public static final AwsWrapperProperty SKIP_FAILOVER_ON_INTERRUPTED_THREAD =
      new AwsWrapperProperty(
          "skipFailoverOnInterruptedThread", "false",
          "Enable to skip failover if the current thread is interrupted.");

  protected final FullServicesContainer servicesContainer;
  protected final Set<String> subscribedMethods;
  protected final PluginService pluginService;
  protected final Properties properties;
  protected int failoverTimeoutMsSetting;
  protected @Nullable FailoverMode failoverMode;
  protected boolean telemetryFailoverAdditionalTopTraceSetting;
  protected String failoverReaderHostSelectorStrategySetting;
  protected boolean closedExplicitly = false;
  protected boolean isClosed = false;
  protected final RdsUtils rdsHelper;
  protected @Nullable Throwable lastExceptionDealtWith = null;
  protected PluginManagerService pluginManagerService;
  protected boolean isInTransaction = false;
  protected RdsUrlType rdsUrlType;
  protected HostListProviderService hostListProviderService;
  protected final AuroraStaleDnsHelper staleDnsHelper;
  protected final @Nullable TelemetryCounter failoverWriterTriggeredCounter;
  protected final @Nullable TelemetryCounter failoverWriterSuccessCounter;
  protected final @Nullable TelemetryCounter failoverWriterFailedCounter;
  protected final @Nullable TelemetryCounter failoverReaderTriggeredCounter;
  protected final @Nullable TelemetryCounter failoverReaderSuccessCounter;
  protected final @Nullable TelemetryCounter failoverReaderFailedCounter;
  protected final boolean skipFailoverOnInterruptedThread;


  static {
    PropertyDefinition.registerPluginProperties(FailoverConnectionPlugin.class);
  }

  public FailoverConnectionPlugin(final FullServicesContainer servicesContainer, final Properties properties) {
    this(servicesContainer, properties, new RdsUtils());
  }

  // getSubscribedMethodNames() only builds a set of method-name constants and does not read any
  // plugin state, so calling it on the partially-initialized receiver is safe here.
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

    this.staleDnsHelper = new AuroraStaleDnsHelper(this.pluginService);

    this.failoverTimeoutMsSetting = FAILOVER_TIMEOUT_MS.getInteger(this.properties);
    this.telemetryFailoverAdditionalTopTraceSetting =
        TELEMETRY_FAILOVER_ADDITIONAL_TOP_TRACE.getBoolean(this.properties);
    this.failoverReaderHostSelectorStrategySetting = resolveReaderHostSelectorStrategy(this.properties);
    this.skipFailoverOnInterruptedThread = SKIP_FAILOVER_ON_INTERRUPTED_THREAD.getBoolean(this.properties);

    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    this.failoverWriterTriggeredCounter = telemetryFactory.createCounter("writerFailover.triggered.count");
    this.failoverWriterSuccessCounter = telemetryFactory.createCounter("writerFailover.completed.success.count");
    this.failoverWriterFailedCounter = telemetryFactory.createCounter("writerFailover.completed.failed.count");
    this.failoverReaderTriggeredCounter = telemetryFactory.createCounter("readerFailover.triggered.count");
    this.failoverReaderSuccessCounter = telemetryFactory.createCounter("readerFailover.completed.success.count");
    this.failoverReaderFailedCounter = telemetryFactory.createCounter("readerFailover.completed.failed.count");

    final HashSet<String> methods = this.getSubscribedMethodNames();
    methods.addAll(this.pluginService.getTargetDriverDialect().getNetworkBoundMethodNames(this.properties));
    this.subscribedMethods = Collections.unmodifiableSet(methods);
  }

  // An empty value (failoverReaderHostSelectorStrategy=) is treated as absent, the way RetryUtil does, so the
  // value that is validated is the value that is used.
  private static String resolveReaderHostSelectorStrategy(final Properties properties) {
    final String strategy = FAILOVER_READER_HOST_SELECTOR_STRATEGY.getString(properties);
    return StringUtils.isNullOrEmpty(strategy) ? RandomHostSelector.STRATEGY_RANDOM : strategy;
  }

  protected @NonNull HashSet<String> getSubscribedMethodNames() {
    final HashSet<String> methods = new HashSet<>();

    /* Hikari need to clear warnings on a connection before returning it back to a pool. And a current
    connection might be closed since recent failover so failover plugin needs to handle it. */
    methods.add(JdbcMethod.CONNECTION_CLEARWARNINGS.methodName);

    /* Open Liberty calls getMoreResults on a PreparedStatement before returning it to its
    statement cache. If the statement is bound to a stale connection after failover, the
    failover plugin needs to handle it so the statement is not silently cached and reused. */
    methods.add(JdbcMethod.PREPAREDSTATEMENT_GETMORERESULTS.methodName);

    methods.add(JdbcMethod.INITHOSTPROVIDER.methodName);
    methods.add(JdbcMethod.CONNECT.methodName);
    methods.add(JdbcMethod.NOTIFYNODELISTCHANGED.methodName);
    methods.add(JdbcMethod.CONNECTION_SETAUTOCOMMIT.methodName);
    return methods;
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
      if (this.pluginService.getCurrentConnection() != null
          && !this.canDirectExecute(methodName)
          && !this.closedExplicitly
          && this.pluginService.getCurrentConnection().isClosed()) {
        this.pickNewConnection();
      }
    } catch (SQLException ex) {
      throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, ex);
    }

    if (canDirectExecute(methodName)) {
      if (JdbcMethod.CONNECTION_CLOSE.methodName.equals(methodName)
          || JdbcMethod.CONNECTION_ABORT.methodName.equals(methodName)) {
        this.closedExplicitly = true;
      }
      return jdbcMethodFunc.call();
    }

    if (this.isClosed && !this.allowedOnClosedConnection(methodName)) {
      try {
        this.invalidInvocationOnClosedConnection();
      } catch (final SQLException ex) {
        throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, ex);
      }
    }

    T result = null;

    try {
      result = jdbcMethodFunc.call();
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
        initHostProviderFunc);
  }

  void initHostProvider(
      final HostListProviderService hostListProviderService,
      final JdbcCallable<Void, SQLException> initHostProviderFunc)
      throws SQLException {
    this.hostListProviderService = hostListProviderService;
    initHostProviderFunc.call();
  }

  protected boolean isFailoverEnabled() {
    return !RdsUrlType.RDS_PROXY.equals(this.rdsUrlType)
        && !RdsUrlType.RDS_PROXY_ENDPOINT.equals(this.rdsUrlType)
        && !Utils.isNullOrEmpty(this.pluginService.getAllHosts());
  }

  protected void invalidInvocationOnClosedConnection() throws SQLException {
    if (!this.closedExplicitly) {
      this.isClosed = false;
      this.pickNewConnection();

      // "The active SQL connection has changed. Please re-configure session state if required."
      LOGGER.info(Messages.get("Failover.connectionChangedError"));
      throw new FailoverSuccessSQLException();
    } else {
      String reason = Messages.get("Failover.noOperationsAfterConnectionClosed");
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, reason, SqlState.CONNECTION_NOT_OPEN.getState());
    }
  }

  /**
   * Checks if the given method is allowed on closed connections.
   *
   * @param methodName A method name to check.
   * @return true if the given method is allowed on closed connections
   */
  protected boolean allowedOnClosedConnection(final String methodName) {
    TargetDriverDialect dialect = this.pluginService.getTargetDriverDialect();
    return dialect.getAllowedOnConnectionMethodNames().contains(methodName);
  }

  protected <E extends Exception> void dealWithOriginalException(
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
        this.invalidateCurrentConnection();
        this.pluginService.setAvailability(
            this.pluginService.getCurrentHostSpec(), HostAvailability.NOT_AVAILABLE);
        try {
          this.pickNewConnection();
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

  protected <E extends Exception> void dealWithIllegalStateException(
      final IllegalStateException e,
      final Class<E> exceptionClass) throws E {
    dealWithOriginalException(e.getCause(), e, exceptionClass);
  }

  /**
   * Initiates the failover procedure. This process tries to establish a new connection to an
   * instance in the topology.
   *
   * @throws SQLException if an error occurs
   */
  protected void failover() throws SQLException {
    // Failover cannot be skipped (the current connection is broken) and cannot preserve an XA
    // branch. Fail fast so the transaction manager rolls the branch back.
    if (this.pluginService.isXaTransactionActive()) {
      throw new XaFailoverNotSupportedSQLException();
    }

    if (this.failoverMode == FailoverMode.STRICT_WRITER) {
      failoverWriter();
    } else {
      failoverReader();
    }
  }

  protected void failoverReader() throws SQLException {
    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_READER_FAILOVER, TelemetryTraceLevel.NESTED);
    if (this.failoverReaderTriggeredCounter != null) {
      this.failoverReaderTriggeredCounter.inc();
    }

    final long failoverStartNano = System.nanoTime();
    final long failoverEndNano = failoverStartNano + TimeUnit.MILLISECONDS.toNanos(this.failoverTimeoutMsSetting);

    try {
      LOGGER.fine(() -> Messages.get("Failover.startReaderFailover"));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.startReaderFailover"));

      // An unsupported strategy can never select a reader, so retrying until the timeout cannot help.
      if (!this.pluginService.acceptsStrategy(HostRole.READER, this.failoverReaderHostSelectorStrategySetting)) {
        final String message = Messages.get(
            "Failover.unsupportedReaderHostSelectorStrategy",
            new Object[] {this.failoverReaderHostSelectorStrategySetting});
        LOGGER.severe(message);
        throw new UnsupportedReaderHostSelectorStrategySQLException(message);
      }

      // When we pass a timeout of 0, we inform the plugin service that it should update its topology without waiting
      // for it to get updated, since we do not need updated topology to establish a reader connection.
      if (!this.pluginService.forceRefreshHostList(false, 0)) {
        LOGGER.severe(Messages.get("Failover.failoverReaderUnableToRefreshHostList"));
        throw new FailoverFailedSQLException(Messages.get("Failover.failoverReaderUnableToRefreshHostList"));
      }

      try {
        ReaderFailoverResult result = getReaderFailoverConnection(failoverEndNano);
        this.pluginService.setCurrentConnection(result.getConnection(), result.getHostSpec());
      } catch (TimeoutException e) {
        LOGGER.severe(Messages.get("Failover.unableToConnectToReader"));
        throw new FailoverFailedSQLException(Messages.get("Failover.unableToConnectToReader"), e);
      }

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
      final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartNano);
      LOGGER.finest(() -> Messages.get(
              "Failover.readerFailoverElapsed",
              new Object[]{elapsedMs}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.readerFailoverElapsed", new Object[]{elapsedMs}));

      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
      }
    }
  }

  protected ReaderFailoverResult getReaderFailoverConnection(long failoverEndTimeNano) throws TimeoutException {

    HostSpec originalWriter = null;
    boolean isOriginalWriterStillWriter = false;
    boolean needDelay = false;

    do {
      if (needDelay) {
        try {
          TimeUnit.MILLISECONDS.sleep(100);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(ex);
        }
      }
      needDelay = true;

      // The roles in this list might not be accurate, depending on whether the new topology has become available yet.
      final List<HostSpec> hosts = this.pluginService.getHosts();
      final Set<HostSpec> readerCandidates = hosts.stream()
          .filter(hostSpec -> HostRole.READER.equals(hostSpec.getRole()))
          .collect(Collectors.toSet());
      if (originalWriter == null) {
        HostSpec newOriginalWriter = hosts.stream()
            .filter(hostSpec -> HostRole.WRITER.equals(hostSpec.getRole()))
            .findFirst()
            .orElse(null);
        if (newOriginalWriter != null) {
          if (originalWriter == null || !newOriginalWriter.equals(originalWriter)) {
            originalWriter = newOriginalWriter;
            isOriginalWriterStillWriter = false;
          }
        }
      }

      // First, try all original readers
      final Set<HostSpec> remainingReaders = new HashSet<>(readerCandidates);
      while (!remainingReaders.isEmpty() && System.nanoTime() < failoverEndTimeNano) {
        HostSpec readerCandidate = null;
        try {
          readerCandidate =
              this.pluginService.getHostSpecByStrategy(
                  new ArrayList<>(remainingReaders),
                  HostRole.READER,
                  this.failoverReaderHostSelectorStrategySetting);
        } catch (UnsupportedOperationException ex) {
          // Strategy isn't available or is wrong.
          LOGGER.severe(
              LogUtils.logTopology(
                  new ArrayList<>(remainingReaders),
                  Messages.get("Failover.errorSelectingReaderHost", new Object[]{ex.getMessage()})));
          throw ex;
        } catch (SQLException ex) {
          // No host found.
        }

        if (readerCandidate == null) {
          // Try all readers assuming they all are available
          final List<HostSpec> allAvailableReaders = remainingReaders.stream()
              .map(x -> this.pluginService.getHostSpecBuilder()
                  .copyFrom(x)
                  .availability(HostAvailability.AVAILABLE)
                  .build())
              .collect(Collectors.toList());
          try {
            readerCandidate =
                this.pluginService.getHostSpecByStrategy(
                    allAvailableReaders,
                    HostRole.READER,
                    this.failoverReaderHostSelectorStrategySetting);
          } catch (UnsupportedOperationException ex) {
            // Strategy isn't available or is wrong.
            LOGGER.severe(
                LogUtils.logTopology(
                    allAvailableReaders,
                    Messages.get("Failover.errorSelectingReaderHost", new Object[]{ex.getMessage()})));
            throw ex;
          } catch (SQLException ex) {
            // No host found.
          }
        }

        if (readerCandidate == null) {
          LOGGER.finest(
              LogUtils.logTopology(new ArrayList<>(remainingReaders), Messages.get("Failover.readerCandidateNull")));
          break;
        }

        Connection candidateConn = null;
        try {
          candidateConn = this.pluginService.connect(readerCandidate, this.properties, this);
          // Since the roles in the host list might not be accurate, we execute a query to check the instance's role.
          HostRole role = this.pluginService.getHostRole(candidateConn);
          if (role == HostRole.READER || this.failoverMode != STRICT_READER) {
            HostSpec updatedHostSpec = new HostSpec(readerCandidate, role);
            ReaderFailoverResult result = new ReaderFailoverResult(candidateConn, updatedHostSpec);
            candidateConn = null; // Reset candidateConn so that the new connection is not closed in the finally block.
            return result;
          }

          // The role is WRITER or UNKNOWN, and we are in STRICT_READER mode, so the connection is not valid.
          remainingReaders.remove(readerCandidate);
          candidateConn.close();
          candidateConn = null;

          if (role == HostRole.WRITER) {
            // The reader candidate is actually a writer, which is not valid when failoverMode is STRICT_READER.
            // We will remove it from the list of reader candidates to avoid retrying it in future iterations.
            readerCandidates.remove(readerCandidate);
          } else {
            LOGGER.fine(
                Messages.get("Failover.strictReaderUnknownHostRole", new Object[]{readerCandidate.getUrl()}));
          }
        } catch (SQLException ex) {
          remainingReaders.remove(readerCandidate);
        } finally {
          if (candidateConn != null) {
            try {
              candidateConn.close();
            } catch (SQLException e) {
              // Ignore
            }
          }
        }
      }

      // We were not able to connect to any of the original readers. We will try connecting to the original writer,
      // which may have been demoted to a reader.

      if (originalWriter == null || System.nanoTime() > failoverEndTimeNano) {
        // No writer was found in the original topology, or we have timed out.
        continue;
      }

      if (this.failoverMode == STRICT_READER && isOriginalWriterStillWriter) {
        // The original writer has been verified, so it is not valid when in STRICT_READER mode.
        continue;
      }

      // Try the original writer, which may have been demoted to a reader.
      Connection candidateConn = null;
      try {
        candidateConn = this.pluginService.connect(originalWriter, this.properties, this);
        HostRole role = this.pluginService.getHostRole(candidateConn);
        if (role == HostRole.READER || this.failoverMode != STRICT_READER) {
          HostSpec updatedHostSpec = new HostSpec(originalWriter, role);
          ReaderFailoverResult result = new ReaderFailoverResult(candidateConn, updatedHostSpec);
          candidateConn = null; // Reset candidateConn so that the new connection is not closed in the finally block.
          return result;
        }

        // The role is WRITER or UNKNOWN, and we are in STRICT_READER mode, so the connection is not valid.
        candidateConn.close();
        candidateConn = null;

        if (role == HostRole.WRITER) {
          isOriginalWriterStillWriter = true;
        } else {
          LOGGER.fine(Messages.get("Failover.strictReaderUnknownHostRole", new Object[]{originalWriter.getUrl()}));
        }
      } catch (SQLException ex) {
        LOGGER.fine(Messages.get("Failover.failedReaderConnection", new Object[]{originalWriter.getUrl()}));
      } finally {
        if (candidateConn != null) {
          try {
            candidateConn.close();
          } catch (SQLException e) {
            // Ignore
          }
        }
      }
    } while (System.nanoTime() < failoverEndTimeNano); // All hosts failed. Keep trying until we hit the timeout.

    throw new TimeoutException(Messages.get("Failover.failoverReaderTimeout"));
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

  protected void failoverWriter() throws SQLException {
    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_WRITER_FAILOVER, TelemetryTraceLevel.NESTED);
    if (this.failoverWriterTriggeredCounter != null) {
      this.failoverWriterTriggeredCounter.inc();
    }

    long failoverStartTimeNano = System.nanoTime();
    long timeoutEndNano = failoverStartTimeNano
        + TimeUnit.MILLISECONDS.toNanos(this.failoverTimeoutMsSetting);
    final RetryUtil retryUtil = new RetryUtil();

    RetryUtil.Results results = null;

    try {
      LOGGER.info(() -> Messages.get("Failover.startWriterFailover"));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.startWriterFailover"));

      // It's expected that this method synchronously returns when topology is stabilized,
      // i.e. when cluster control plane has already chosen a new writer.
      if (!this.pluginService.forceRefreshHostList(true, this.failoverTimeoutMsSetting)) {
        if (this.failoverWriterFailedCounter != null) {
          this.failoverWriterFailedCounter.inc();
        }
        LOGGER.severe(Messages.get("Failover.unableToRefreshHostList"));
        throw new FailoverFailedSQLException(Messages.get("Failover.unableToRefreshHostList"));
      }

      results = retryUtil.getWriterConnection(
          this.pluginService,
          this.properties,
          this,
          true,
          timeoutEndNano);

      if (results.getConnection() != null && results.getHostSpec() != null) {
        this.pluginService.setCurrentConnection(results.getConnection(), results.getHostSpec());
        results = null; // That prevents closing returned connection in the finally block.

        LOGGER.fine(() -> Messages.get(
                "Failover.establishedConnection",
                new Object[]{this.pluginService.getCurrentHostSpec()}));
        throwFailoverSuccessException();
      }

    } catch (FailoverSuccessSQLException ex) {
      if (this.failoverWriterSuccessCounter != null) {
        this.failoverWriterSuccessCounter.inc();
      }
      if (telemetryContext != null) {
        telemetryContext.setSuccess(true);
        telemetryContext.setException(ex);
      }
      throw ex;
    } catch (TimeoutException ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(false);
        telemetryContext.setException(ex);
      }
      if (this.failoverWriterFailedCounter != null) {
        this.failoverWriterFailedCounter.inc();
      }
      // Throwable.getMessage() is nullable. The timeout raised by RetryUtil always carries a
      // message, so the fallback below is unreachable on current paths.
      final String timeoutMessage = ex.getMessage();
      throw new FailoverFailedSQLException(
          timeoutMessage != null
              ? timeoutMessage
              : Messages.get("Failover.unableToConnectToWriter"),
          ex);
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
      final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartTimeNano);
      LOGGER.finest(() -> Messages.get(
          "Failover.writerFailoverElapsed",
          new Object[]{elapsedMs}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.writerFailoverElapsed", new Object[]{elapsedMs}));

      if (results != null
          && this.pluginService.getCurrentConnection() != results.getConnection()
          && results.getConnection() != null) {
        try {
          results.getConnection().close();
        } catch (SQLException ex) {
          // do nothing
        }
      }

      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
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
    if (this.isClosed && this.closedExplicitly) {
      LOGGER.fine(() -> Messages.get("Failover.connectionClosedExplicitly"));
      return;
    }

    if (this.skipFailoverOnInterruptedThread && Thread.currentThread().isInterrupted()) {
      LOGGER.fine(() -> Messages.get("Failover.skipFailoverOnInterruptedThread"));
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR,
          Messages.get("Failover.skipFailoverOnInterruptedThread"),
          SqlState.CONNECTION_NOT_OPEN.getState());
    }

    this.failover();
  }

  protected boolean shouldExceptionTriggerConnectionSwitch(final Throwable t) {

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
    return this.isStrictWriterFailoverMode()
        && this.pluginService.isReadOnlyConnectionException(t, this.pluginService.getTargetDriverDialect())
        && !this.isReadOnlyRequestedByApplication();
  }

  protected boolean isStrictWriterFailoverMode() {
    return this.failoverMode == FailoverMode.STRICT_WRITER;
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
  protected boolean canDirectExecute(final String methodName) {
    return (methodName.equals(JdbcMethod.CONNECTION_CLOSE.methodName)
        || methodName.equals(JdbcMethod.CONNECTION_ISCLOSED.methodName)
        || methodName.equals(JdbcMethod.CONNECTION_ABORT.methodName));
  }

  protected void initFailoverMode() throws SQLException {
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

    if (!ENABLE_CONNECT_FAILOVER.getBoolean(props)) {
      conn = this.staleDnsHelper.getVerifiedConnection(
          isInitialConnection, this.hostListProviderService, hostSpec, props, connectFunc);
      if (conn == null) {
        throw SqlExceptionFactory.create(
            SqlState.CONNECTION_UNABLE_TO_CONNECT, Messages.get("Failover.unableToConnect"));
      }
      return conn;
    }

    final HostSpec hostSpecWithAvailability = this.pluginService.getHosts().stream()
        .filter(x -> x.getHostAndPort().equals(hostSpec.getHostAndPort()))
        .findFirst()
        .orElse(null);

    if (hostSpecWithAvailability == null
        || hostSpecWithAvailability.getAvailability() != HostAvailability.NOT_AVAILABLE) {

      try {
        conn = this.staleDnsHelper.getVerifiedConnection(
            isInitialConnection, this.hostListProviderService, hostSpec, props, connectFunc);
      } catch (final SQLException e) {
        if (!this.shouldExceptionTriggerConnectionSwitch(e)) {
          throw e;
        }

        this.pluginService.setAvailability(hostSpec, HostAvailability.NOT_AVAILABLE);

        try {
          this.failover();
        } catch (FailoverSuccessSQLException failoverSuccessException) {
          conn = this.pluginService.getCurrentConnection();
        }
      }
    } else {
      try {
        this.pluginService.refreshHostList();
        this.failover();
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

  @Override
  public void notifyNodeListChanged(final Map<String, EnumSet<NodeChangeOptions>> changes) {
    this.staleDnsHelper.notifyNodeListChanged(changes);
  }

  // Checker Framework: snapshot values are intentionally nullable, but the StateSnapshotProvider contract
  // types them as Pair<String, Object> (non-null Object). Widening that interface is out of scope, so the
  // nullable value inference is suppressed locally.
  @Override
  @SuppressWarnings("type.arguments.not.inferred")
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    PropertyUtils.addSnapshotState(state, "properties", this.properties);
    state.add(Pair.create("failoverTimeoutMsSetting", this.failoverTimeoutMsSetting));
    state.add(Pair.create("failoverMode", this.failoverMode != null ? this.failoverMode.toString() : null));
    state.add(Pair.create("telemetryFailoverAdditionalTopTraceSetting",
        this.telemetryFailoverAdditionalTopTraceSetting));
    state.add(Pair.create("failoverReaderHostSelectorStrategySetting",
        this.failoverReaderHostSelectorStrategySetting));
    state.add(Pair.create("closedExplicitly", this.closedExplicitly));
    state.add(Pair.create("isClosed", this.isClosed));
    state.add(Pair.create("isInTransaction", this.isInTransaction));
    state.add(Pair.create("rdsUrlType", this.rdsUrlType != null ? this.rdsUrlType.toString() : null));
    state.add(Pair.create("skipFailoverOnInterruptedThread", this.skipFailoverOnInterruptedThread));
    return state;
  }
}
