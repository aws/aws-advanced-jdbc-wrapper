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

package software.amazon.jdbc.plugin.bluegreen;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.C3P0PooledConnectionProvider;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.plugin.TrackedConnectionList;
import software.amazon.jdbc.plugin.bluegreen.routing.ConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.ExecuteRouting;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

public class BlueGreenConnectionPlugin extends AbstractConnectionPlugin implements CanReleaseResources {

  private static final Logger LOGGER = Logger.getLogger(BlueGreenConnectionPlugin.class.getName());

  public static final AwsWrapperProperty BG_CONNECT_TIMEOUT = new AwsWrapperProperty(
      "bgConnectTimeoutMs", "30000",
      "Connect timeout (in msec) during Blue/Green Deployment switchover.");

  public static final AwsWrapperProperty BG_DROP_BLUE_CONNECTIONS_GRACE_MS = new AwsWrapperProperty(
      "bgDropBlueConnectionsGraceMs", "0",
      "Time (in msec) for active transactions to finish before aborting tracked blue connections.")
      .nonNegative();

  public static final AwsWrapperProperty BGD_ID = new AwsWrapperProperty(
      "bgdId", "1",
      "Blue/Green Deployment identifier that helps the driver to distinguish different deployments.");

  protected static Map<String, BlueGreenStatusProvider> provider = new ConcurrentHashMap<>();

  private static final Set<String> CLOSING_METHOD_NAMES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          JdbcMethod.CONNECTION_CLOSE.methodName,
          JdbcMethod.CONNECTION_ABORT.methodName,
          JdbcMethod.STATEMENT_CLOSE.methodName,
          JdbcMethod.CALLABLESTATEMENT_CLOSE.methodName,
          JdbcMethod.PREPAREDSTATEMENT_CLOSE.methodName,
          JdbcMethod.RESULTSET_CLOSE.methodName
      )));

  static {
    PropertyDefinition.registerPluginProperties(BlueGreenConnectionPlugin.class);
  }

  protected static final String BG_SKIP_ROUTING_IN_FORCE_CONNECT = "3a864d24-568f-4b55-a227-6f649ae3021a";

  protected final FullServicesContainer servicesContainer;
  protected final StorageService storageService;
  protected final PluginService pluginService;
  protected final Properties props;
  protected BlueGreenProviderSupplier providerSupplier;

  protected final TelemetryFactory telemetryFactory;
  protected final RdsUtils rdsUtils = new RdsUtils();
  private final boolean graceEnabled;
  private final OpenedConnectionTracker connectionTracker;
  private final ThreadLocal<@Nullable BlueGreenConnectionPools> connectionPools = new ThreadLocal<>();
  private final ThreadLocal<@Nullable Long> connectDeadline = new ThreadLocal<>();
  private final List<TrackedConnectionList.Node> trackedConnections = new ArrayList<>();

  protected @Nullable BlueGreenStatus bgStatus = null;
  protected String bgdId;
  protected String clusterId;

  protected final AtomicLong startTimeNano = new AtomicLong(0);
  protected final AtomicLong endTimeNano = new AtomicLong(0);

  protected final Set<String> subscribedMethods;

  public BlueGreenConnectionPlugin(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props) {
    this(servicesContainer, props, BlueGreenStatusProvider::new);
  }

  public BlueGreenConnectionPlugin(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull BlueGreenProviderSupplier providerSupplier) {

    this.servicesContainer = servicesContainer;
    this.storageService = servicesContainer.getStorageService();
    this.pluginService = servicesContainer.getPluginService();
    this.props = props;
    this.telemetryFactory = pluginService.getTelemetryFactory();
    this.providerSupplier = providerSupplier;
    this.connectionTracker = OpenedConnectionTracker.forBlueGreen(this.pluginService);
    // The shared provider is initialized after connect. Reject invalid settings before opening a connection.
    final long graceMs = BG_DROP_BLUE_CONNECTIONS_GRACE_MS.getLong(props);
    this.graceEnabled = graceMs > 0 && BlueGreenStatusProvider.BG_DROP_BLUE_CONNECTIONS.getBoolean(props);
    final String bgdIdValue = BGD_ID.getString(this.props);
    // BGD_ID declares a non-null default ("1"), so getString never returns null here; if it ever
    // were null, trim() would throw NPE, preserving the prior Objects.requireNonNull behavior.
    @SuppressWarnings("dereference.of.nullable")
    final String normalizedBgdId = bgdIdValue.trim().toLowerCase();
    this.bgdId = normalizedBgdId;

    final HashSet<String> methods = new HashSet<>();
    methods.add(JdbcMethod.CONNECT.methodName);
    methods.add(JdbcMethod.FORCECONNECT.methodName);
    if (this.graceEnabled) {
      methods.add(JdbcMethod.CALLABLESTATEMENT_EXECUTEBATCH.methodName);
      methods.add(JdbcMethod.CONNECTION_CLOSE.methodName);
      methods.add(JdbcMethod.CONNECTION_ABORT.methodName);
    }
    methods.addAll(this.pluginService.getTargetDriverDialect().getNetworkBoundMethodNames(this.props));
    this.subscribedMethods = Collections.unmodifiableSet(methods);
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return this.subscribedMethods;
  }

  @Override
  public Connection forceConnect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {

    // We don't want to intercept/block BG monitoring connections.
    if (props.containsKey(BG_SKIP_ROUTING_IN_FORCE_CONNECT)) {
      return connectFunc.call();
    }

    return this.connectInternal(
        hostSpec, props, isInitialConnection, true, connectFunc);
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {
    return this.connectInternal(
        hostSpec, props, isInitialConnection, false, connectFunc);
  }

  protected Connection connectInternal(
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final boolean useForceConnect,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {

    this.resetRoutingTimeNano();

    if (!this.graceEnabled) {
      try {
        return this.openWithRouting(hostSpec, props, isInitialConnection, useForceConnect, connectFunc, null, null);
      } finally {
        if (this.startTimeNano.get() > 0) {
          this.endTimeNano.compareAndSet(0, this.getNanoTime());
        }
      }
    }
    final Long parentDeadline = this.connectDeadline.get();
    final boolean ownsDeadline = parentDeadline == null;
    final Long deadline;
    if (ownsDeadline) {
      final long timeoutMs = Math.max(0, BG_CONNECT_TIMEOUT.getLong(props));
      deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
      this.connectDeadline.set(deadline);
    } else {
      deadline = parentDeadline;
    }
    final BlueGreenConnectionPools parentPools = this.connectionPools.get();
    boolean retry = false;
    try {
      while (true) {
        final BlueGreenConnectionPools pools = deadline == null ? null : OpenedConnectionTracker.awaitBlueGreenRouting(
            this.bgdId, deadline);
        if ((retry || parentDeadline != null) && deadline != null && deadline - System.nanoTime() <= 0) {
          throw new SQLTimeoutException(Messages.get("bgd.connectRoutingTimeout"));
        }
        this.connectionPools.set(pools);
        final Long version = pools == null ? null : pools.getRoutingVersion();
        final HostSpec previousHost = this.pluginService.getRoutedHostSpec();
        try {
          return this.openWithRouting(hostSpec, props, isInitialConnection, useForceConnect, connectFunc,
              version, deadline);
        } catch (BlueGreenConnectionPools.RetryConnectException ex) {
          this.pluginService.setRoutedHostSpec(previousHost);
          if (retry && deadline != null) {
            // DNS can keep pointing to a retired physical instance after routing is released.
            try {
              TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(100), deadline - System.nanoTime()));
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new SQLException(Messages.get("bgd.connectRoutingInterrupted"), interrupted);
            }
          }
          retry = true;
        }
      }
    } finally {
      if (parentPools == null) {
        this.connectionPools.remove();
      } else {
        this.connectionPools.set(parentPools);
      }
      if (ownsDeadline) {
        this.connectDeadline.remove();
      }
      if (this.startTimeNano.get() > 0) {
        this.endTimeNano.compareAndSet(0, this.getNanoTime());
      }
    }
  }

  private Connection openWithRouting(
      final HostSpec hostSpec, final Properties props, final boolean isInitialConnection,
      final boolean useForceConnect, final JdbcCallable<Connection, SQLException> connectFunc,
      final @Nullable Long version, final @Nullable Long deadline) throws SQLException {
    BlueGreenStatus status = this.storageService.get(BlueGreenStatus.class, this.bgdId);
    this.bgStatus = status;
    final BlueGreenRole requestedRole = status == null ? null : status.getRole(hostSpec);
    boolean appliedRouting = false;
    while (status != null && requestedRole != null) {
      final ConnectRouting routing = status.getConnectRouting().stream()
          .filter(r -> r.isMatch(hostSpec, requestedRole)).findFirst().orElse(null);
      if (routing == null) {
        break;
      }
      appliedRouting = true;
      this.startTimeNano.compareAndSet(0, this.getNanoTime());
      final Connection conn = routing.apply(this, hostSpec, props, isInitialConnection, useForceConnect, connectFunc,
          this.storageService, this.pluginService);
      if (conn != null) {
        this.endTimeNano.set(this.getNanoTime());
        this.trackConnection(hostSpec, conn, version);
        if (isInitialConnection && !useForceConnect) {
          this.initProvider();
        }
        return conn;
      }
      status = this.storageService.get(BlueGreenStatus.class, this.bgdId);
      this.bgStatus = status;
      if (deadline != null && deadline - System.nanoTime() <= 0) {
        throw new SQLTimeoutException(Messages.get("bgd.connectRoutingTimeout"));
      }
    }
    if (this.startTimeNano.get() > 0) {
      this.endTimeNano.set(this.getNanoTime());
    }
    if (!this.graceEnabled) {
      if (appliedRouting && status != null) {
        final Connection conn = connectFunc.call();
        if (isInitialConnection && !useForceConnect) {
          this.initProvider();
        }
        return conn;
      }
      return regularOpenConnection(connectFunc, isInitialConnection, useForceConnect);
    }
    return trackedRegularOpenConnection(hostSpec, connectFunc, isInitialConnection, useForceConnect, version);
  }

  private Connection trackedRegularOpenConnection(
      final HostSpec hostSpec, final JdbcCallable<Connection, SQLException> connectFunc,
      final boolean isInitialConnection, final boolean useForceConnect, final @Nullable Long version)
      throws SQLException {
    final AtomicReference<@Nullable Connection> attempted = new AtomicReference<>(null);
    final Connection conn = regularOpenConnection(() -> {
      final Connection opened = connectFunc.call();
      attempted.set(opened);
      this.trackConnection(hostSpec, opened, version);
      return opened;
    }, isInitialConnection, useForceConnect);
    if (attempted.get() != conn) {
      this.trackConnection(hostSpec, conn, version);
    }
    return conn;
  }

  protected Connection regularOpenConnection(
      final JdbcCallable<Connection, SQLException> connectFunc,
      final boolean isInitialConnection, final boolean useForceConnect) throws SQLException {

    Connection conn = connectFunc.call();
    if (isInitialConnection && !useForceConnect) {
      // Provider should be initialized after connection is open and a dialect is properly identified.
      this.initProvider();
    }

    return conn;
  }

  private void trackConnection(final HostSpec hostSpec, final Connection connection, final @Nullable Long version)
      throws SQLException {
    if (connection == null || !this.graceEnabled) {
      return;
    }
    final boolean pooled = Boolean.TRUE.equals(this.pluginService.isPooledConnection());
    synchronized (this.trackedConnections) {
      this.trackedConnections.removeIf(node -> !node.isAlive());
      if (this.trackedConnections.stream().anyMatch(node -> node.tracks(connection))) {
        return;
      }
    }
    HostSpec trackedHost = this.pluginService.getRoutedHostSpec();
    if (trackedHost == null) {
      trackedHost = hostSpec;
    }
    // Read the connected instance directly, without the endpoint cache or a topology refresh. The
    // initial connection can be identified before it becomes the plugin service's current connection.
    String identifiedId = null;
    try {
      identifiedId = this.identifyInstanceForGrace(connection);
    } catch (UnsafeIdentityConnectionStateException ex) {
      throw ex;
    } catch (SQLException ex) {
      final String host = trackedHost.getHost();
      LOGGER.log(Level.FINE, ex, () -> Messages.get("bgd.trackedConnectionHostUnknown", new Object[] {host}));
    }
    final String instanceId = identifiedId;
    if (StringUtils.isNullOrEmpty(instanceId)) {
      final String host = trackedHost.getHost();
      LOGGER.warning(() -> Messages.get("bgd.trackedConnectionHostUnknown", new Object[] {host}));
      // An endpoint or cached host ID cannot certify the physical instance behind this lease.
      trackedHost = new HostSpecBuilder(trackedHost.getHostAvailabilityStrategy()).copyFrom(trackedHost)
          .hostId(null).build();
    } else {
      final HostSpec matchedHost = this.pluginService.getAllHosts().stream()
          .filter(candidate -> instanceId.equals(candidate.getHostId()))
          .findFirst().orElse(null);
      if (matchedHost != null) {
        trackedHost = matchedHost;
        this.pluginService.setRoutedHostSpec(matchedHost);
      } else {
        trackedHost = new HostSpecBuilder(trackedHost.getHostAvailabilityStrategy())
            .copyFrom(trackedHost).hostId(instanceId).build();
      }
    }
    synchronized (this.trackedConnections) {
      if (this.trackedConnections.stream().anyMatch(node -> node.tracks(connection))
          || this.connectionTracker.tryRegisterBlueGreenConnection(
              this.bgdId, version, trackedHost, connection, pooled, this.trackedConnections)) {
        return;
      }
    }

    // The connection has never been handed to the caller. Retire this lease before routing the request again.
    final SQLException cleanupFailure = new SQLException(Messages.get("bgd.staleConnectCleanupFailed"), "08006");
    if (!this.abortAndEvict(connection, cleanupFailure)) {
      if (pooled) {
        throw cleanupFailure;
      }
      try {
        connection.close();
      } catch (SQLException | RuntimeException ex) {
        cleanupFailure.addSuppressed(ex);
        throw cleanupFailure;
      }
    }
    throw new BlueGreenConnectionPools.RetryConnectException();
  }

  private @Nullable String identifyInstanceForGrace(final Connection connection)
      throws SQLException {
    if (this.pluginService.isXaTransactionActive()) {
      LOGGER.fine(() -> Messages.get("bgd.identityTransactionStateUnknown"));
      return null;
    }
    final Boolean inTransaction = this.pluginService.getTargetDriverDialect().isInTransaction(connection);
    if (Boolean.TRUE.equals(inTransaction)) {
      LOGGER.fine(() -> Messages.get("bgd.identityTransactionStateUnknown"));
      return null;
    }
    if (connection.getAutoCommit()) {
      return this.readInstanceId(connection);
    }
    if (!Boolean.FALSE.equals(inTransaction)) {
      LOGGER.fine(() -> Messages.get("bgd.identityTransactionStateUnknown"));
      return null;
    }
    try {
      connection.setAutoCommit(true);
    } catch (SQLException | RuntimeException ex) {
      throw this.retireUnsafeIdentityConnection(connection, ex);
    }
    try {
      return this.readInstanceId(connection);
    } finally {
      try {
        connection.setAutoCommit(false);
      } catch (SQLException | RuntimeException ex) {
        throw this.retireUnsafeIdentityConnection(connection, ex);
      }
    }
  }

  private @Nullable String readInstanceId(final Connection connection) throws SQLException {
    final Dialect dialect = this.pluginService.getDialect();
    final String query = dialect instanceof BlueGreenDialect
        ? ((BlueGreenDialect) dialect).getBlueGreenPhysicalIdQuery() : null;
    if (query != null) {
      try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
        return rows.next() ? rows.getString(1) : null;
      }
    }
    final Pair<@Nullable String, @Nullable String> instance = dialect.getHostId(connection);
    return instance == null ? null : instance.getValue1();
  }

  private SQLException retireUnsafeIdentityConnection(final Connection connection, final Exception originalCause) {
    final SQLException cause = originalCause instanceof SQLException
        ? (SQLException) originalCause : new SQLException(originalCause);
    this.abortAndEvict(connection, cause);
    return new UnsafeIdentityConnectionStateException(cause);
  }

  private boolean abortAndEvict(final Connection connection, final SQLException cause) {
    boolean retired = false;
    try {
      if (!connection.getClass().getName().startsWith("com.mchange.v2.c3p0.")
          || !C3P0PooledConnectionProvider.abortPooledConnection(connection, Runnable::run)) {
        connection.abort(Runnable::run);
      }
      retired = true;
    } catch (SQLException | RuntimeException ex) {
      cause.addSuppressed(ex);
    }
    try {
      retired |= this.pluginService.evictConnection(connection);
    } catch (RuntimeException ex) {
      cause.addSuppressed(ex);
    }
    return retired;
  }

  private static final class UnsafeIdentityConnectionStateException extends SQLException {
    private static final long serialVersionUID = 1L;

    UnsafeIdentityConnectionStateException(final SQLException cause) {
      super(Messages.get("bgd.identityConnectionStateRestoreFailed"), cause);
    }
  }

  private boolean isInGracePeriod(final @Nullable Connection connection) {
    synchronized (this.trackedConnections) {
      return this.trackedConnections.stream()
          .anyMatch(node -> OpenedConnectionTracker.isInGracePeriod(node, connection, this.bgdId));
    }
  }

  @Override
  public void releaseResources() {
    if (!this.graceEnabled) {
      return;
    }
    synchronized (this.trackedConnections) {
      // Other plugins may still hold an internal lease and return it later in their own cleanup.
      this.trackedConnections.stream().filter(node -> !node.isPooled())
          .forEach(this.connectionTracker::removeConnectionTracking);
      this.trackedConnections.clear();
    }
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

    this.resetRoutingTimeNano();

    try {
      if (CLOSING_METHOD_NAMES.contains(methodName)
          || (this.graceEnabled && JdbcMethod.CONNECTION_ISCLOSED.methodName.equals(methodName))) {
        if (!this.graceEnabled) {
          this.initProvider();
          return jdbcMethodFunc.call();
        }
        if (JdbcMethod.CONNECTION_CLOSE.methodName.equals(methodName)
            || JdbcMethod.CONNECTION_ABORT.methodName.equals(methodName)) {
          final Connection connection = this.pluginService.getCurrentConnection();
          if (connection != null) {
            if (JdbcMethod.CONNECTION_ABORT.methodName.equals(methodName)) {
              // JDBC abort must be able to interrupt a blocked close or cleanup on another thread.
              final T result = jdbcMethodFunc.call();
              this.connectionTracker.removeAbortedConnection(connection, this.trackedConnections);
              return result;
            }
            return this.connectionTracker.closeTrackedConnection(
                connection, jdbcMethodFunc, this.trackedConnections, this.bgdId, exceptionClass);
          }
        }
        return jdbcMethodFunc.call();
      }

      this.initProvider();
      Connection currentConnection = this.graceEnabled ? this.pluginService.getCurrentConnection() : null;
      if (currentConnection != null && OpenedConnectionTracker.isBlueGreenCaptured(currentConnection, this.bgdId)) {
        return this.executeCapturedConnection(currentConnection, exceptionClass, jdbcMethodFunc);
      }

      this.bgStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);

      // Capture the field into a local so the null-guard narrowing survives subsequent calls.
      BlueGreenStatus status = this.bgStatus;
      if (status == null) {
        return jdbcMethodFunc.call();
      }

      if (this.graceEnabled && status.getCurrentPhase() == BlueGreenPhase.IN_PROGRESS
          && this.isInGracePeriod(this.pluginService.getCurrentConnection())
          && (Boolean.TRUE.equals(this.pluginService.isInTransaction())
              || this.pluginService.isXaTransactionActive())
          && this.isInGracePeriod(this.pluginService.getCurrentConnection())) {
        return jdbcMethodFunc.call();
      }

      final HostSpec currentHostSpec = this.pluginService.getCurrentHostSpec();
      final BlueGreenRole hostRole = status.getRole(currentHostSpec);

      if (hostRole == null) {
        // Connection to a host that isn't participating in BG switchover.
        return jdbcMethodFunc.call();
      }

      Optional<T> result = Optional.empty();
      ExecuteRouting routing = status.getExecuteRouting().stream()
          .filter(r -> r.isMatch(currentHostSpec, hostRole))
          .findFirst()
          .orElse(null);

      if (routing == null) {
        return jdbcMethodFunc.call();
      }

      this.startTimeNano.set(this.getNanoTime());

      while (routing != null && !result.isPresent()) {
        result = routing.apply(
            this,
            resultClass,
            exceptionClass,
            methodInvokeOn,
            methodName,
            jdbcMethodFunc,
            jdbcMethodArgs,
            this.storageService,
            this.pluginService,
            this.props);

        if (!result.isPresent()) {

          currentConnection = this.graceEnabled ? this.pluginService.getCurrentConnection() : null;
          if (currentConnection != null
              && OpenedConnectionTracker.isBlueGreenCaptured(currentConnection, this.bgdId)) {
            return this.executeCapturedConnection(currentConnection, exceptionClass, jdbcMethodFunc);
          }

          this.bgStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);
          status = this.bgStatus;
          if (status == null) {
            this.endTimeNano.set(this.getNanoTime());
            return jdbcMethodFunc.call();
          }

          routing = status.getExecuteRouting().stream()
              .filter(r -> r.isMatch(currentHostSpec, hostRole))
              .findFirst()
              .orElse(null);
        }
      }

      this.endTimeNano.set(this.getNanoTime());

      if (result.isPresent()) {
        return result.get();
      }

      return jdbcMethodFunc.call();

    } finally {
      if (this.startTimeNano.get() > 0) {
        this.endTimeNano.compareAndSet(0, this.getNanoTime());
      }
    }
  }

  private <T, E extends Exception> T executeCapturedConnection(
      final Connection connection, final Class<E> exceptionClass, final JdbcCallable<T, E> jdbcMethodFunc) throws E {
    if (this.isInGracePeriod(connection)
        && (Boolean.TRUE.equals(this.pluginService.isInTransaction()) || this.pluginService.isXaTransactionActive())
        && this.isInGracePeriod(connection)) {
      return jdbcMethodFunc.call();
    }
    try {
      if (!OpenedConnectionTracker.awaitBlueGreenCleanup(
          connection, this.bgdId, BG_CONNECT_TIMEOUT.getLong(this.props))) {
        throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass,
            new SQLTimeoutException(Messages.get("bgd.blueCleanupTimeout")));
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw WrapperUtils.wrapExceptionIfNeeded(
          exceptionClass, new SQLException("Interrupted waiting for blue cleanup", ex));
    } catch (SQLException ex) {
      throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, ex);
    }
    return jdbcMethodFunc.call();
  }

  protected void initProvider() {
    // JDK 8 can lock a ConcurrentHashMap bin even on a computeIfAbsent hit.
    if (this.graceEnabled && provider.get(this.bgdId) != null) {
      return;
    }
    try {
      this.clusterId = this.pluginService.getHostListProvider().getClusterId();
    } catch (SQLException ex) {
      throw new RuntimeException(ex);
    }

    if (provider.get(this.bgdId) == null) {
      provider.computeIfAbsent(this.bgdId,
          (key) -> this.providerSupplier.create(this.servicesContainer, this.props, this.bgdId, this.clusterId));
    }
  }

  // For testing purposes
  protected long getNanoTime() {
    return System.nanoTime();
  }

  public @Nullable BlueGreenConnectionPools getConnectionPools() {
    return this.graceEnabled ? this.connectionPools.get() : null;
  }

  public boolean isGraceEnabled() {
    return this.graceEnabled;
  }

  public @Nullable Long getConnectDeadlineNano() {
    return this.graceEnabled ? this.connectDeadline.get() : null;
  }

  public long getHoldTimeNano() {
    return this.startTimeNano.get() == 0
        ? 0
        : (this.endTimeNano.get() == 0
            ? (this.getNanoTime() - this.startTimeNano.get())
            : (this.endTimeNano.get() - this.startTimeNano.get()));
  }

  public void resetRoutingTimeNano() {
    this.startTimeNano.set(0);
    this.endTimeNano.set(0);
  }
}
