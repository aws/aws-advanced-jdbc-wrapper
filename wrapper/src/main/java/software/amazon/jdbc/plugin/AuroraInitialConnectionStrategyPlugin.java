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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AtomicConnection;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.FatalTopologyException;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.util.AccessibleRegions;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.WrapperUtils;

public class AuroraInitialConnectionStrategyPlugin extends AbstractConnectionPlugin {

  private static final Logger LOGGER = Logger.getLogger(AuroraInitialConnectionStrategyPlugin.class.getName());
  private static final Set<String> subscribedMethods =
      Collections.unmodifiableSet(new HashSet<String>() {
        {
          add("initHostProvider");
          add("connect");
        }
      });

  // Deprecated. Use "initialConnectionHostSelectorStrategy" instead.
  public static final AwsWrapperProperty READER_HOST_SELECTOR_STRATEGY =
      new AwsWrapperProperty(
          "readerInitialConnectionHostSelectorStrategy",
          "random",
          "The strategy that should be used to select a new reader host while opening a new connection.");

  public static final AwsWrapperProperty HOST_SELECTOR_STRATEGY =
      new AwsWrapperProperty(
          "initialConnectionHostSelectorStrategy",
          "random",
          "The strategy that should be used to select a host while opening a new connection.");

  public static final AwsWrapperProperty OPEN_CONNECTION_RETRY_TIMEOUT_MS =
      new AwsWrapperProperty(
          "openConnectionRetryTimeoutMs",
          "30000",
          "Maximum allowed time for the retries opening a connection.");

  public static final AwsWrapperProperty OPEN_CONNECTION_RETRY_INTERVAL_MS =
      new AwsWrapperProperty(
          "openConnectionRetryIntervalMs",
          "1000",
          "Time between each retry of opening a connection.");

  public static final AwsWrapperProperty WAIT_FOR_INITIAL_TOPOLOGY_MS =
      new AwsWrapperProperty(
          "waitForInitialTopologyMs",
          "0",
          "Maximum allowed time, in milliseconds, to wait for the cluster topology to be fetched before opening a new"
              + " connection. When set to a value greater than 0 and the topology is not yet available, the plugin"
              + " will block until the topology has been discovered (or this timeout is reached) instead of falling"
              + " back to connecting via the initial endpoint in connection string."
              + " This ensures host selection strategies such as"
              + " 'roundRobin' distribute concurrent and connection-pool prefill connections across instances rather"
              + " than routing them all to a single instance resolved through DNS. The wait is scoped to the cluster"
              + " the connection belongs to; connections to other clusters are not affected. When set to 0 (the"
              + " default) the previous behavior is preserved.");

  public static final AwsWrapperProperty ENDPOINT_SUBSTITUTION_ROLE =
      new AwsWrapperProperty(
          "endpointSubstitutionRole",
          null,
          "Defines whether or not the initial connection URL should be replaced with an instance URL from the"
              + " topology info when available, and if so, the role of the instance URL that should be selected.",
          false,
          new String[] {
              "writer", "reader", "any", "none"
          });

  public static final AwsWrapperProperty INACTIVE_CLUSTER_WRITER_SUBSTITUTION_ROLE =
      new AwsWrapperProperty(
          "inactiveClusterWriterEndpointSubstitutionRole",
          "writer",
          "Defines whether or not the inactive cluster writer endpoint in the initial connection URL should"
              + " be replaced with a writer instance URL from the topology info when available.",
          false,
          new String[] {
              "writer", "none"
          });

  public static final AwsWrapperProperty VERIFY_OPENED_CONNECTION_ROLE =
      new AwsWrapperProperty(
          "verifyOpenedConnectionType",
          null,
          "Defines whether an opened connection should be verified to be a writer or reader, "
              + "or if no role verification should be performed.",
          false,
          new String[] {
              "writer", "reader", "none"
          });

  public static final AwsWrapperProperty VERIFY_INACTIVE_CLUSTER_WRITER_CONNECTION_ROLE =
      new AwsWrapperProperty(
          "verifyInactiveClusterWriterEndpointConnectionType",
          "writer",
          "Defines whether inactive cluster writer connection should be verified to be a writer, "
              + "or if no role verification should be performed.",
          false,
          new String[] {
              "writer", "none"
          });

  private final RdsUtils rdsUtils = new RdsUtils();
  private final FullServicesContainer servicesContainer;
  private final PluginService pluginService;
  private final int retryDelayMs;
  private final long openConnectionRetryTimeoutNano;
  private final long waitForInitialTopologyMs;
  private final @Nullable String selectionStrategyPropValue;
  private final @Nullable String verifyRolePropValue;
  private final @Nullable Set<String> accessibleRegions;
  private final ThreadLocal<@Nullable AtomicReference<@Nullable HostSpec>> currentAttemptedHostRef =
      new ThreadLocal<>();
  // The legacy no-argument network hook needs per-attempt exception reporting. Refresh success is returned by
  // refreshHostList() and is never communicated through this context.
  private final ThreadLocal<@Nullable RefreshContext> currentRefreshContext = new ThreadLocal<>();
  private HostListProviderService hostListProviderService;

  private static final class RefreshContext {
    private final AtomicReference<@Nullable SQLException> lastRefreshExceptionRef;

    private RefreshContext(AtomicReference<@Nullable SQLException> lastRefreshExceptionRef) {
      this.lastRefreshExceptionRef = lastRefreshExceptionRef;
    }
  }

  static {
    PropertyDefinition.registerPluginProperties(AuroraInitialConnectionStrategyPlugin.class);
  }

  public AuroraInitialConnectionStrategyPlugin(
      final FullServicesContainer servicesContainer, final Properties properties) {
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.retryDelayMs = OPEN_CONNECTION_RETRY_INTERVAL_MS.getInteger(properties);
    this.openConnectionRetryTimeoutNano =
        TimeUnit.MILLISECONDS.toNanos(OPEN_CONNECTION_RETRY_TIMEOUT_MS.getInteger(properties));
    this.waitForInitialTopologyMs = WAIT_FOR_INITIAL_TOPOLOGY_MS.getLong(properties);
    String verifyRolePropValue = VERIFY_OPENED_CONNECTION_ROLE.getString(properties);
    this.verifyRolePropValue = verifyRolePropValue == null ? null : verifyRolePropValue.toUpperCase();

    // The HOST_SELECTOR_STRATEGY property should override the deprecated READER_HOST_SELECTOR_STRATEGY if it is set.
    if (properties.containsKey(HOST_SELECTOR_STRATEGY.name)) {
      this.selectionStrategyPropValue = HOST_SELECTOR_STRATEGY.getString(properties);
    } else {
      this.selectionStrategyPropValue = READER_HOST_SELECTOR_STRATEGY.getString(properties);
    }

    this.accessibleRegions = AccessibleRegions.parse(properties);
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return subscribedMethods;
  }

  @Override
  public void initHostProvider(
      final String driverProtocol,
      final String initialUrl,
      final Properties props,
      final HostListProviderService hostListProviderService,
      final JdbcCallable<Void, SQLException> initHostProviderFunc) throws SQLException {

    this.hostListProviderService = hostListProviderService;
    initHostProviderFunc.call();
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec originalConnectHost,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {
    final RdsUrlType urlType = this.rdsUtils.identifyRdsType(originalConnectHost.getHost());
    InstanceSubstitutionStrategy substitutionStrategy =
        this.getInstanceSubstitutionStrategy(props, urlType, isInitialConnection, originalConnectHost.getHost());
    HostRole roleToVerify = this.getRoleToVerify(
        urlType, isInitialConnection, props, originalConnectHost.getHost());
    // A cluster writer endpoint is treated as inactive (Global Database secondary region) when the topology places
    // the writer in another region. That topology can be outdated, for example during a switchover, so it is
    // checked again once a connection has been opened. A topology with no writer yet (first connection) is not a
    // secondary region and gets no recheck.
    boolean writerInAnotherRegion = isInitialConnection
        && urlType == RdsUrlType.RDS_WRITER_CLUSTER
        && this.isWriterInAnotherRegion(originalConnectHost.getHost());
    final long endTimeNano = System.nanoTime() + this.openConnectionRetryTimeoutNano;
    final List<HostSpec> initialTopology = this.pluginService.getAllHosts();

    // Hold the candidate connection in an AtomicConnection so that it can never leak: its LazyCleaner safety net
    // closes the connection if this holder becomes unreachable, and the outer finally block always closes any
    // connection still held. The connection is detached from the holder only when it is returned to the caller.
    final AtomicConnection candidateConnHolder =
        new AtomicConnection(this, PropertyDefinition.LOG_UNCLOSED_CONNECTIONS.getBoolean(props));
    final AtomicReference<@Nullable SQLException> lastRefreshExceptionRef = new AtomicReference<>(null);

    try {
      while (this.canRetry(endTimeNano)) {
        final AtomicReference<@Nullable HostSpec> attemptedHostRef = new AtomicReference<>(null);

        try {
          final HostSpec candidateHost;
          this.currentAttemptedHostRef.set(attemptedHostRef);
          try {
            candidateHost = this.openCandidateConnection(
                originalConnectHost,
                urlType,
                substitutionStrategy,
                props,
                connectFunc,
                candidateConnHolder);
          } finally {
            this.currentAttemptedHostRef.remove();
          }
          attemptedHostRef.set(candidateHost);

          final Connection candidateConn = candidateConnHolder.get();
          if (candidateConn == null) {
            // openCandidateConnection always stores a connection on success; if none is present the
            // attempt did not yield a usable connection, so retry until the timeout is reached.
            continue;
          }

          if (writerInAnotherRegion) {
            try {
              this.pluginService.refreshHostList();
            } catch (SQLException ex) {
              // Best effort: keep the current topology; the connection is checked against it below.
            }
            if (this.isActiveClusterWriterEndpoint(originalConnectHost.getHost())) {
              // The endpoint's region is the primary region now: only a writer connection should be accepted, so the
              // connection opened through the endpoint's DNS is verified, and the next attempt, if any, goes to the
              // writer instance instead of through the endpoint's DNS.
              writerInAnotherRegion = false;
              substitutionStrategy = this.getInstanceSubstitutionStrategy(
                  props, urlType, isInitialConnection, originalConnectHost.getHost());
              roleToVerify = this.getRoleToVerify(urlType, isInitialConnection, props, originalConnectHost.getHost());
              LOGGER.fine(() -> Messages.get(
                  "AuroraInitialConnectionStrategyPlugin.writerEndpointBecameActive",
                  new Object[] {originalConnectHost.getHost()}));
            }
          }

          if (roleToVerify == null) {
            // No verification required.

            this.pluginService.setRoutedHostSpec(candidateHost);
            // Detach the connection so the holder's LazyCleaner does not close what we return to the caller.
            candidateConnHolder.set(null, false);
            return candidateConn;
          }

          HostRole connRole = this.pluginService.getHostRole(candidateConn);
          if (connRole == roleToVerify) {
            // Verification succeeded.

            this.pluginService.setRoutedHostSpec(candidateHost);
            candidateConnHolder.set(null, false);
            return candidateConn;
          }

          // Verification failed.
          // Pull any already-stored topology update and wake the monitor (without blocking) before deciding whether
          // the cluster has no readers or retrying with a new topology snapshot.
          final boolean hasTopology = this.refreshHostListSafely(lastRefreshExceptionRef);
          final List<HostSpec> allHosts = this.pluginService.getAllHosts();
          // A zero-timeout refresh can return the same cached list while the monitor is still fetching.
          if (roleToVerify == HostRole.READER
              && hasTopology
              && allHosts != initialTopology
              && !Utils.isNullOrEmpty(allHosts)
              && !this.hasReaders(allHosts)) {
            // A reader was requested but the cluster has no readers.
            // Simulate the reader cluster endpoint logic and return the current (writer) connection.
            if (RoleVerificationSetting.READER.name().equals(this.verifyRolePropValue)) {
              LOGGER.finest(() -> Messages.get(
                  "AuroraInitialConnectionStrategyPlugin.verifyReaderConfiguredButNoReadersExist",
                  new Object[] {VERIFY_OPENED_CONNECTION_ROLE.name}));
            }

            this.pluginService.setRoutedHostSpec(candidateHost);
            candidateConnHolder.set(null, false);
            return candidateConn;
          }

          // Failed to verify the connection. We will try to get a verified connection again on the next iteration.
          final HostSpec finalCandidateHost = candidateHost;
          final HostRole finalRoleToVerify = roleToVerify;
          LOGGER.finest(() -> Messages.get(
              "AuroraInitialConnectionStrategyPlugin.incorrectRole",
              new Object[]{finalCandidateHost.getHost(), finalRoleToVerify}));
          this.servicesContainer.getImportantEventService().registerEvent(() -> Messages.get(
              "AuroraInitialConnectionStrategyPlugin.incorrectRole",
              new Object[]{finalCandidateHost.getHost(), finalRoleToVerify}));
          // Close the unverified candidate connection before retrying.
          candidateConnHolder.set(null);
          if (!this.delayWithinBudget(endTimeNano)) {
            break;
          }
          if (this.canRetry(endTimeNano)) {
            this.refreshHostListSafely(lastRefreshExceptionRef);
          }
        } catch (SQLException ex) {
          // Close the failed candidate connection before retrying or rethrowing.
          candidateConnHolder.set(null);
          if (ex instanceof FatalTopologyException) {
            throw ex;
          }
          if (this.pluginService.isLoginException(ex, this.pluginService.getTargetDriverDialect())) {
            throw WrapperUtils.wrapExceptionIfNeeded(SQLException.class, ex);
          }

          final boolean isNetworkException =
              this.pluginService.isNetworkException(ex, this.pluginService.getTargetDriverDialect());
          final boolean isWriterReadOnlyRetry =
              !isNetworkException
                  && this.pluginService.isReadOnlyConnectionException(
                      ex, this.pluginService.getTargetDriverDialect())
                  && (roleToVerify == HostRole.WRITER
                  || substitutionStrategy == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER);

          final @Nullable HostSpec attemptedHost = attemptedHostRef.get();
          if (isNetworkException
              && attemptedHost != null
              && this.rdsUtils.isRdsInstance(attemptedHost.getHost())) {
            this.pluginService.setAvailability(attemptedHost, HostAvailability.NOT_AVAILABLE);
          }

          if (isNetworkException || isWriterReadOnlyRetry) {
            final boolean compareWriters =
                isNetworkException
                    && (roleToVerify == HostRole.WRITER
                        || substitutionStrategy == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER);
            final HostSpec writerBeforeRefresh =
                compareWriters ? Utils.getWriter(this.pluginService.getAllHosts()) : null;
            // Pull any topology update already recorded by the monitor without blocking for a fetch.
            if (isNetworkException) {
              this.refreshHostListAfterNetworkErrorViaHook(lastRefreshExceptionRef);
            } else {
              this.refreshHostListSafely(lastRefreshExceptionRef);
            }
            final boolean writerChanged =
                compareWriters
                    && !this.isSameWriter(
                        writerBeforeRefresh, Utils.getWriter(this.pluginService.getAllHosts()));
            if (!writerChanged) {
              // If the writer is unchanged, allow the topology monitor time to complete a refresh before retrying.
              if (!this.delayWithinBudget(endTimeNano, true)) {
                break;
              }
              if (this.canRetry(endTimeNano)) {
                if (isNetworkException) {
                  this.refreshHostListAfterNetworkErrorViaHook(lastRefreshExceptionRef);
                } else {
                  this.refreshHostListSafely(lastRefreshExceptionRef);
                }
              }
            }
            continue;
          }

          throw ex;
        }
      }
    } finally {
      // Closes any connection still held (e.g. a connection left after an unexpected exception) and deregisters
      // the cleanable. Connections returned to the caller have already been detached via set(null, false).
      candidateConnHolder.clean();
    }

    if (Thread.currentThread().isInterrupted()) {
      throw SqlExceptionFactory.create(
          SqlState.QUERY_INTERRUPTED,
          Messages.get("AuroraInitialConnectionStrategyPlugin.interrupted"));
    }

    throw SqlExceptionFactory.create(SqlState.TIMEOUT_EXPIRED, Messages.get(
        "AuroraInitialConnectionStrategyPlugin.timeout",
        new Object[] {
            TimeUnit.NANOSECONDS.toMillis(this.openConnectionRetryTimeoutNano),
            VERIFY_OPENED_CONNECTION_ROLE.name}), lastRefreshExceptionRef.get());
  }

  /**
   * Opens a candidate connection and stores it in {@code candidateConnHolder}, returning the {@link HostSpec} that
   * was connected to.
   *
   * <p>If no substitution is needed, the original endpoint is used. Otherwise, an instance host is selected from the
   * topology when available; if the topology isn't available yet, a connection is opened via the initial endpoint
   * (which also confirms the dialect and acts as a fallback) and, when {@code waitForInitialTopologyMs > 0}, the
   * topology fetch is awaited before re-attempting instance selection.
   *
   * <p>Overrides that replace this implementation should delegate to it if failed instance attempts
   * should be tracked for availability updates.
   *
   * @param originalConnectHost  the host the caller originally asked to connect to
   * @param urlType              the RDS URL type of {@code originalConnectHost}
   * @param substitutionStrategy the instance substitution strategy to apply
   * @param props                the connection properties to connect with
   * @param connectFunc          the downstream connect function for the original endpoint
   * @param candidateConnHolder  receives the opened candidate connection
   * @return the host the candidate connection was established to
   * @throws SQLException if no candidate connection could be opened
   */
  protected HostSpec openCandidateConnection(
      final @NonNull HostSpec originalConnectHost,
      final @NonNull RdsUrlType urlType,
      final @NonNull InstanceSubstitutionStrategy substitutionStrategy,
      final @NonNull Properties props,
      final @NonNull JdbcCallable<Connection, SQLException> connectFunc,
      final @NonNull AtomicConnection candidateConnHolder)
      throws SQLException {
    final @Nullable AtomicReference<@Nullable HostSpec> attemptedHostRef = this.currentAttemptedHostRef.get();

    if (substitutionStrategy.equals(InstanceSubstitutionStrategy.DO_NOT_SUBSTITUTE)) {
      if (attemptedHostRef != null) {
        attemptedHostRef.set(originalConnectHost);
      }
      candidateConnHolder.set(connectFunc.call());
      return originalConnectHost;
    }

    final HostSpec candidateHost = this.getCandidateHost(originalConnectHost, urlType, substitutionStrategy);
    if (candidateHost != null && this.rdsUtils.isRdsInstance(candidateHost.getHost())) {
      // Topology is already available; connect to the selected instance.
      if (attemptedHostRef != null) {
        attemptedHostRef.set(candidateHost);
      }
      candidateConnHolder.set(this.pluginService.connect(candidateHost, props, this));
      return candidateHost;
    }

    // Unable to find an instance URL host. Topology may not exist yet, or may be outdated.
    // Connect via the initial endpoint. This connection also confirms the dialect (done by
    // DefaultConnectionPlugin on the initial connection), which is a prerequisite for fetching the
    // topology, and it serves as a fallback connection if instance selection or connection fails.
    if (attemptedHostRef != null) {
      attemptedHostRef.set(originalConnectHost);
    }
    candidateConnHolder.set(connectFunc.call());
    if (attemptedHostRef != null) {
      // Clear the reference once the initial-endpoint connection succeeds so subsequent topology work
      // failures are not attributed to originalConnectHost.
      attemptedHostRef.set(null);
    }

    if (this.waitForInitialTopologyMs <= 0) {
      // Feature disabled. Preserve the previous behavior.
      this.pluginService.forceRefreshHostList();
      return originalConnectHost;
    }

    return this.waitForTopologyAndConnectToInstance(
        originalConnectHost, urlType, substitutionStrategy, props, candidateConnHolder);
  }

  private boolean forceRefreshHostListSafely(
      final AtomicReference<@Nullable SQLException> lastRefreshExceptionRef)
      throws SQLException {
    try {
      final boolean refreshed = this.refreshHostList();
      lastRefreshExceptionRef.set(null);
      return refreshed;
    } catch (final SQLException ex) {
      if (ex instanceof FatalTopologyException) {
        throw ex;
      }
      // Keep the refresh error as context if the connection retry budget expires.
      lastRefreshExceptionRef.set(ex);
      LOGGER.finest(() -> Messages.get(
          "AuroraInitialConnectionStrategyPlugin.topologyRefreshFailed",
          new Object[] {ex.getMessage()}));
    }
    return false;
  }

  private boolean refreshHostListSafely(
      final AtomicReference<@Nullable SQLException> lastRefreshExceptionRef)
      throws SQLException {
    return this.forceRefreshHostListSafely(lastRefreshExceptionRef);
  }

  private void refreshHostListAfterNetworkErrorViaHook(
      final AtomicReference<@Nullable SQLException> lastRefreshExceptionRef)
      throws SQLException {
    // A subclass may implement the legacy hook without calling super. Clear any earlier failure so it cannot be
    // attached to a later connection timeout after that custom hook completes.
    lastRefreshExceptionRef.set(null);
    final RefreshContext context = new RefreshContext(lastRefreshExceptionRef);
    this.currentRefreshContext.set(context);
    try {
      this.refreshHostListAfterNetworkError();
    } finally {
      this.currentRefreshContext.remove();
    }

    final SQLException refreshException = lastRefreshExceptionRef.get();
    if (refreshException instanceof FatalTopologyException) {
      throw refreshException;
    }
  }

  /**
   * Blocks until the topology for this cluster has been fetched, then re-attempts instance selection and connection.
   * This serializes concurrent/prefill connections (all waiting on the same per-cluster topology monitor) so that the
   * configured host selection strategy can distribute them across instances instead of all relying on the initial
   * endpoint resolved via DNS.
   *
   * <p>Returns the selected instance host if the topology was fetched and the instance connection succeeded; the
   * connection is then held in {@code candidateConnHolder}. Otherwise returns {@code originalConnectHost} and the
   * already-opened initial-endpoint connection (still held in {@code candidateConnHolder}) is kept as a fallback.
   *
   * @param originalConnectHost  the host the caller originally asked to connect to
   * @param urlType              the RDS URL type of {@code originalConnectHost}
   * @param substitutionStrategy the instance substitution strategy to apply
   * @param props                the connection properties to connect with
   * @param candidateConnHolder  holds the fallback connection and receives the instance connection
   * @return the selected instance host, or {@code originalConnectHost} when the fallback is kept
   * @throws SQLException if waiting for the topology fails
   */
  protected HostSpec waitForTopologyAndConnectToInstance(
      final @NonNull HostSpec originalConnectHost,
      final @NonNull RdsUrlType urlType,
      final @NonNull InstanceSubstitutionStrategy substitutionStrategy,
      final @NonNull Properties props,
      final @NonNull AtomicConnection candidateConnHolder)
      throws SQLException {

    final String originalConnectHostName = originalConnectHost.getHost();
    LOGGER.finest(() -> Messages.get(
        "AuroraInitialConnectionStrategyPlugin.waitingForTopology",
        new Object[] {this.waitForInitialTopologyMs, originalConnectHostName}));

    if (!this.pluginService.forceRefreshHostList(true, this.waitForInitialTopologyMs)) {
      LOGGER.finest(() -> Messages.get(
          "AuroraInitialConnectionStrategyPlugin.waitForTopologyTimeout",
          new Object[] {this.waitForInitialTopologyMs, originalConnectHostName}));
      return originalConnectHost;
    }

    final HostSpec instanceHost = this.getCandidateHost(originalConnectHost, urlType, substitutionStrategy);
    if (instanceHost == null || !this.rdsUtils.isRdsInstance(instanceHost.getHost())) {
      return originalConnectHost;
    }

    try {
      // set() closes the previous (fallback) connection once the instance connection is held.
      candidateConnHolder.set(this.pluginService.connect(instanceHost, props, this));
      return instanceHost;
    } catch (final SQLException ex) {
      // Failed to connect to the selected instance; keep the initial-endpoint connection.
      LOGGER.finest(() -> Messages.get(
          "AuroraInitialConnectionStrategyPlugin.failedToConnectToSelectedInstance",
          new Object[] {instanceHost.getHost()}));
      return originalConnectHost;
    }
  }

  protected @NonNull InstanceSubstitutionStrategy getInstanceSubstitutionStrategy(
      Properties props, RdsUrlType urlType, boolean isInitialConnection, @NonNull String originalConnectHost)
      throws SQLException {
    if (isInitialConnection) {
      InstanceSubstitutionStrategy strategy =
          InstanceSubstitutionStrategy.fromPropertyValue(ENDPOINT_SUBSTITUTION_ROLE.getString(props));
      if (strategy != null) {
        validateSubstitutionStrategy(strategy, urlType);
        return strategy;
      }
    }

    // This is not an initial connection, or INSTANCE_SUBSTITUTION_ROLE was not set.
    // We will pick a strategy according to the default behavior.
    if (urlType == RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER) {
      return InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER;
    } else if (urlType == RdsUrlType.RDS_WRITER_CLUSTER) {
      final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
      if (writer == null || !this.rdsUtils.isRdsInstance(writer.getHost())) {
        return InstanceSubstitutionStrategy.DO_NOT_SUBSTITUTE;
      }

      if (this.rdsUtils.isSameRegion(writer.getHost(), originalConnectHost)) {
        return InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER;
      }

      // The cluster writer endpoint belongs to a different region than the current writer region.
      // It means that the cluster is Aurora Global Database and cluster writer endpoint is in secondary region.
      // In this case the cluster writer endpoint is in inactive state and doesn't represent the current writer.
      // A user setting should be used to decide whether to substitute the endpoint with a writer instance URL.
      InstanceSubstitutionStrategy inactiveClusterWriterStrategy = InstanceSubstitutionStrategy.fromPropertyValue(
          INACTIVE_CLUSTER_WRITER_SUBSTITUTION_ROLE.getString(props));
      return inactiveClusterWriterStrategy != null
          ? inactiveClusterWriterStrategy
          : InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER;

    } else if (urlType == RdsUrlType.RDS_READER_CLUSTER) {
      return InstanceSubstitutionStrategy.SUBSTITUTE_WITH_READER;
    }

    return InstanceSubstitutionStrategy.DO_NOT_SUBSTITUTE;
  }

  /**
   * Whether the current topology places the writer in the region of the given cluster writer endpoint, which makes
   * the endpoint active.
   *
   * @param clusterWriterEndpoint the cluster writer endpoint host
   * @return true if the topology has a writer instance in the endpoint's region
   */
  protected boolean isActiveClusterWriterEndpoint(final @NonNull String clusterWriterEndpoint) {
    final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
    return writer != null
        && this.rdsUtils.isRdsInstance(writer.getHost())
        && this.rdsUtils.isSameRegion(writer.getHost(), clusterWriterEndpoint);
  }

  /**
   * Whether the topology places the writer in a region other than the endpoint's (a Global Database secondary
   * region). False when the topology has no writer yet.
   */
  protected boolean isWriterInAnotherRegion(final @NonNull String clusterWriterEndpoint) {
    final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
    return writer != null
        && this.rdsUtils.isRdsInstance(writer.getHost())
        && !this.rdsUtils.isSameRegion(writer.getHost(), clusterWriterEndpoint);
  }

  protected void validateSubstitutionStrategy(@NonNull InstanceSubstitutionStrategy setting, RdsUrlType urlType)
      throws SQLException {
    if (setting == InstanceSubstitutionStrategy.DO_NOT_SUBSTITUTE) {
      return;
    }

    if (urlType == RdsUrlType.RDS_INSTANCE) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForInstanceEndpoint",
          new Object[] {ENDPOINT_SUBSTITUTION_ROLE.name}));
    }

    if (!urlType.isRdsCluster()) {
      return;
    }

    // When you create a custom cluster, it can only be of type "reader" or type "any",
    // so SUBSTITUTE_WRITER is not allowed.
    if (setting == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER
        && (urlType == RdsUrlType.RDS_READER_CLUSTER || urlType == RdsUrlType.RDS_CUSTOM_CLUSTER)) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForEndpoint",
          new Object[] {ENDPOINT_SUBSTITUTION_ROLE.name, "writer", "reader cluster or custom cluster"}));
    }

    if (setting == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_READER
        && (urlType == RdsUrlType.RDS_WRITER_CLUSTER || urlType == RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER)) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForEndpoint",
          new Object[] {ENDPOINT_SUBSTITUTION_ROLE.name, "reader", "writer cluster or global cluster"}));
    }

    if (setting == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_ANY && urlType != RdsUrlType.RDS_CUSTOM_CLUSTER) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForEndpoint",
          new Object[] {ENDPOINT_SUBSTITUTION_ROLE.name, "any", "writer cluster, reader cluster, or global cluster"}));
    }
  }

  protected @Nullable HostRole getRoleToVerify(
      RdsUrlType urlType, boolean isInitialConnection, Properties props, @NonNull String originalConnectHost)
      throws SQLException {

    if (!isInitialConnection) {
      return null;
    }

    RoleVerificationSetting setting = RoleVerificationSetting.fromPropertyValue(this.verifyRolePropValue);
    if (setting != null) {
      validateVerificationSetting(setting, urlType);
    }

    if (setting == RoleVerificationSetting.NO_VERIFICATION) {
      return null;
    }

    if (setting == RoleVerificationSetting.WRITER) {
      return HostRole.WRITER;
    }

    if (setting == RoleVerificationSetting.READER) {
      return HostRole.READER;
    }

    // Role verification setting is not set.
    // We still should verify the correct role if we are using a writer/reader cluster.
    if (urlType == RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER) {
      return HostRole.WRITER;
    }

    if (urlType == RdsUrlType.RDS_WRITER_CLUSTER) {
      final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
      if (writer != null && this.rdsUtils.isRdsInstance(writer.getHost())) {
        if (this.rdsUtils.isSameRegion(writer.getHost(), originalConnectHost)) {
          // The cluster writer endpoint belongs to the same region as the current writer region.
          // It means it's an active endpoint.
          return HostRole.WRITER;
        }
      }

      // Writer is not found (it might be the case when the topology cache isn't yet available)
      // or the cluster writer endpoint belongs to a different region than the current writer region.
      // In either case, it's safer to assume that the cluster writer endpoint maybe inactive so we have to use
      // the corresponding setting.
      InstanceSubstitutionStrategy inactiveClusterWriterStrategy = InstanceSubstitutionStrategy.fromPropertyValue(
          VERIFY_INACTIVE_CLUSTER_WRITER_CONNECTION_ROLE.getString(props));
      return inactiveClusterWriterStrategy != null
          ? InstanceSubstitutionStrategy.toTargetRole(inactiveClusterWriterStrategy)
          : HostRole.WRITER;
    }

    if (urlType == RdsUrlType.RDS_READER_CLUSTER) {
      return HostRole.READER;
    }

    return null;
  }

  protected void validateVerificationSetting(
      final @NonNull RoleVerificationSetting setting, final @NonNull RdsUrlType urlType)
      throws SQLException {

    if (setting == RoleVerificationSetting.READER
        && (urlType == RdsUrlType.RDS_WRITER_CLUSTER || urlType == RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER)) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForEndpoint",
          new Object[]{VERIFY_OPENED_CONNECTION_ROLE.name, "reader", "writer cluster or global cluster"}));
    }

    // When you create a custom cluster, it can only be of type "reader" or type "any".
    if (setting == RoleVerificationSetting.WRITER
        && (urlType == RdsUrlType.RDS_READER_CLUSTER || urlType == RdsUrlType.RDS_CUSTOM_CLUSTER)) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "AuroraInitialConnectionStrategyPlugin.invalidSettingForEndpoint",
          new Object[]{VERIFY_OPENED_CONNECTION_ROLE.name, "writer", "reader cluster or custom cluster"}));
    }
  }

  /**
   * Best-effort topology refresh hook retained for subclasses. The retry loop uses a zero-wait refresh so it
   * can continue within its configured connection deadline.
   */
  protected void refreshHostListAfterNetworkError() {
    final RefreshContext context = this.currentRefreshContext.get();
    if (context != null) {
      try {
        this.forceRefreshHostListSafely(context.lastRefreshExceptionRef);
      } catch (SQLException refreshEx) {
        context.lastRefreshExceptionRef.set(refreshEx);
      }
      return;
    }

    try {
      this.pluginService.forceRefreshHostList();
    } catch (SQLException refreshEx) {
      LOGGER.finest(() -> Messages.get(
          "AuroraInitialConnectionStrategyPlugin.topologyRefreshFailedAfterNetworkError",
          new Object[] {refreshEx.getMessage()}));
    }
  }

  /**
   * Refreshes the topology without waiting for an in-progress monitor fetch.
   *
   * <p>This reason-neutral hook is used after role-verification and writer-read-only failures. The return value
   * reports whether the topology refresh completed, allowing subclasses to provide a refresh implementation without
   * relying on the legacy network hook's no-argument contract.
   *
   * @return whether the topology refresh completed
   * @throws SQLException if refreshing the topology fails
   */
  protected boolean refreshHostList() throws SQLException {
    return this.pluginService.forceRefreshHostList(false, 0);
  }

  /** Returns true when a refresh did not reveal a different writer. A missing writer after refresh is unchanged. */
  protected boolean isSameWriter(final @Nullable HostSpec before, final @Nullable HostSpec after) {
    if (after == null) {
      return true;
    }
    return before != null && before.getHost().equalsIgnoreCase(after.getHost());
  }

  /** Separate from role-verification waits so subclasses can observe or customize network retry delays. */
  protected void delayAfterNetworkError() {
    try {
      TimeUnit.MILLISECONDS.sleep(this.retryDelayMs);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }

  private boolean canRetry(final long endTimeNano) {
    return !Thread.currentThread().isInterrupted() && System.nanoTime() < endTimeNano;
  }

  private boolean delayWithinBudget(final long endTimeNano) {
    return this.delayWithinBudget(endTimeNano, false);
  }

  private boolean delayWithinBudget(final long endTimeNano, final boolean networkError) {
    final long remainingNanos = endTimeNano - System.nanoTime();
    if (remainingNanos <= 0) {
      return false;
    }
    if (this.retryDelayMs <= 0) {
      return this.canRetry(endTimeNano);
    }
    final long configuredDelayNanos = TimeUnit.MILLISECONDS.toNanos(this.retryDelayMs);
    if (configuredDelayNanos >= remainingNanos) {
      try {
        TimeUnit.NANOSECONDS.sleep(remainingNanos);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
      return false;
    }
    if (networkError) {
      this.delayAfterNetworkError();
    } else {
      try {
        TimeUnit.NANOSECONDS.sleep(configuredDelayNanos);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
    }
    return this.canRetry(endTimeNano);
  }

  protected @Nullable HostSpec getCandidateHost(
      final @NonNull HostSpec originalConnectHost,
      final @NonNull RdsUrlType urlType,
      final @NonNull InstanceSubstitutionStrategy substitutionStrategy)
      throws SQLException {
    if (substitutionStrategy == InstanceSubstitutionStrategy.DO_NOT_SUBSTITUTE) {
      return originalConnectHost;
    }

    if (substitutionStrategy == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER) {
      final List<HostSpec> availableHosts = this.pluginService.getDialect()
          .filterAvailableHosts(this.pluginService.getAllHosts(), this.accessibleRegions);
      return Utils.getWriter(availableHosts);
    }

    final HostRole targetRole = InstanceSubstitutionStrategy.toTargetRole(substitutionStrategy);
    // targetRole may be null if the url is a RDS Custom Endpoint.
    final String selectionStrategy = this.selectionStrategyPropValue;
    if (selectionStrategy == null
        || (targetRole == null && urlType != RdsUrlType.RDS_CUSTOM_CLUSTER)
        || !this.pluginService.acceptsStrategy(targetRole, selectionStrategy)) {
      throw new UnsupportedOperationException(
          Messages.get(
              "AuroraInitialConnectionStrategyPlugin.unsupportedStrategy",
              new Object[] {this.selectionStrategyPropValue}));
    }

    try {
      final String awsRegion = urlType.hasRegion()
          ? this.rdsUtils.getRdsRegion(originalConnectHost.getHost())
          : null;

      // Apply dialect-specific accessible region filtering. For non-global Aurora dialects this is a no-op.
      List<HostSpec> availableHosts = this.pluginService.getDialect()
          .filterAvailableHosts(this.pluginService.getHosts(), this.accessibleRegions);

      if (!StringUtils.isNullOrEmpty(awsRegion)) {
        final List<HostSpec> hostsInRegion = availableHosts.stream()
            .filter(x -> awsRegion.equalsIgnoreCase(this.rdsUtils.getRdsRegion(x.getHost())))
            .collect(Collectors.toList());
        return this.pluginService.getHostSpecByStrategy(hostsInRegion, targetRole, selectionStrategy);
      } else {
        return this.pluginService.getHostSpecByStrategy(availableHosts, targetRole, selectionStrategy);
      }
    } catch (SQLException ex) {
      // Unable to find candidate host.
      return null;
    }
  }

  protected boolean hasReaders(@NonNull List<HostSpec> hosts) {
    for (HostSpec hostSpec : hosts) {
      if (hostSpec.getRole() == HostRole.WRITER) {
        continue;
      }

      // Found a reader instance.
      return true;
    }

    // Went through all hosts but no readers were found.
    return false;
  }

  protected enum InstanceSubstitutionStrategy {
    SUBSTITUTE_WITH_WRITER,
    SUBSTITUTE_WITH_READER,
    SUBSTITUTE_WITH_ANY,
    DO_NOT_SUBSTITUTE;

    private static final Map<String, InstanceSubstitutionStrategy> strategiesByKey =
        new HashMap<String, InstanceSubstitutionStrategy>() {
          {
            put("writer", SUBSTITUTE_WITH_WRITER);
            put("reader", SUBSTITUTE_WITH_READER);
            put("any", SUBSTITUTE_WITH_ANY);
            put("none", DO_NOT_SUBSTITUTE);
          }
        };

    public static @Nullable InstanceSubstitutionStrategy fromPropertyValue(final @Nullable String value)
        throws SQLException {
      if (value == null) {
        return null;
      }

      InstanceSubstitutionStrategy strategy = strategiesByKey.get(value.toLowerCase());
      if (strategy == null) {
        throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
            "AuroraInitialConnectionStrategyPlugin.invalidPropertyValue",
            new Object[]{ENDPOINT_SUBSTITUTION_ROLE.name, value, ENDPOINT_SUBSTITUTION_ROLE.getChoices()}));
      }

      return strategy;
    }

    public static @Nullable HostRole toTargetRole(final InstanceSubstitutionStrategy substitutionStrategy) {
      if (substitutionStrategy == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_WRITER) {
        return HostRole.WRITER;
      }

      if (substitutionStrategy == InstanceSubstitutionStrategy.SUBSTITUTE_WITH_READER) {
        return HostRole.READER;
      }

      return null;
    }
  }

  protected enum RoleVerificationSetting {
    WRITER,
    READER,
    NO_VERIFICATION;

    private static final Map<String, RoleVerificationSetting> settingsByKey =
        new HashMap<String, RoleVerificationSetting>() {
          {
            // Note that there is no entry for HostRole.UNKNOWN, as that is not a valid role verification setting.
            put("writer", WRITER);
            put("reader", READER);
            put("none", NO_VERIFICATION);
          }
        };

    public static @Nullable RoleVerificationSetting fromPropertyValue(final @Nullable String value)
        throws SQLException {
      if (value == null) {
        return null;
      }

      RoleVerificationSetting verification = settingsByKey.get(value.toLowerCase());
      if (verification == null) {
        throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
            "AuroraInitialConnectionStrategyPlugin.invalidPropertyValue",
            new Object[]{VERIFY_OPENED_CONNECTION_ROLE.name, value, VERIFY_OPENED_CONNECTION_ROLE.getChoices()}));
      }

      return verification;
    }
  }
}
