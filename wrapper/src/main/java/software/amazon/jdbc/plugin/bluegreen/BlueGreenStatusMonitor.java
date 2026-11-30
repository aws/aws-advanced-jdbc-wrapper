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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AtomicConnection;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.RdsMysqlDialect;
import software.amazon.jdbc.dialect.RdsPgDialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.hostlistprovider.RdsHostListProvider;
import software.amazon.jdbc.hostlistprovider.Topology;
import software.amazon.jdbc.plugin.iam.IamAuthConnectionPlugin;
import software.amazon.jdbc.util.ConnectionUrlParser;
import software.amazon.jdbc.util.ExecutorFactory;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.events.DataInvalidationEvent;

public class BlueGreenStatusMonitor {

  private static final Logger LOGGER = Logger.getLogger(BlueGreenStatusMonitor.class.getName());
  protected static final long DEFAULT_CHECK_INTERVAL_MS = TimeUnit.MINUTES.toMillis(5);
  protected static final String BG_CLUSTER_ID = "941d00a8-8238-4f7d-bf59-771bff783a8e";

  protected static final String latestKnownVersion = "1.0";

  // Add more versions here if needed.
  protected static final Set<String> knownVersions = new HashSet<>(Collections.singletonList(latestKnownVersion));
  protected final BlueGreenDialect blueGreenDialect;
  protected final FullServicesContainer servicesContainer;
  protected final PluginService pluginService;
  protected final String bgdId;
  protected final Properties props;
  protected final BlueGreenRole role;
  protected final @Nullable OnBlueGreenStatusChange onBlueGreenStatusChangeFunc;

  // Status check interval time in millis for each BlueGreenIntervalRate.
  protected final Map<BlueGreenIntervalRate, Long> statusCheckIntervalMap;

  protected final HostSpec initialHostSpec;

  protected final ExecutorService executorService = Executors.newFixedThreadPool(1);
  protected final ExecutorService openConnectionExecutorService =
      ExecutorFactory.newSingleThreadExecutor("open-connection");

  protected final RdsUtils rdsUtils = new RdsUtils();
  protected final ConnectionUrlParser connectionUrlParser = new ConnectionUrlParser();

  protected final HostSpecBuilder hostSpecBuilder = new HostSpecBuilder(new SimpleHostAvailabilityStrategy());
  protected final AtomicBoolean collectIpAddresses = new AtomicBoolean(true);
  protected final AtomicBoolean collectTopology = new AtomicBoolean(true);
  protected final AtomicReference<BlueGreenIntervalRate> intervalRate =
      new AtomicReference<>(BlueGreenIntervalRate.BASELINE);
  protected final AtomicBoolean stop = new AtomicBoolean(false);
  protected final AtomicBoolean useIpAddress = new AtomicBoolean(false);
  protected final Object sleepWaitObj = new Object();

  protected @Nullable HostListProvider hostListProvider = null;
  // Single-instance RDS uses database IDs in its status rows and endpoint names in its URL topology.
  // Keep IDs for this monitor's role separate from the topology used for DNS and routing.
  private final boolean graceEnabled;
  private final boolean collectInstanceIds;
  private @Nullable Connection identityQueryUnavailableOn;
  private long retryIdentityAfterNano;
  private boolean statusIncludesLocalIdentity;
  private volatile List<HostSpec> deploymentInstances = Collections.emptyList();
  private volatile @Nullable List<String> availableInstanceIds;
  protected List<HostSpec> startTopology = new ArrayList<>();
  protected final AtomicReference<List<HostSpec>> currentTopology = new AtomicReference<>(new ArrayList<>());
  protected Map<String, Optional<String>> startIpAddressesByHostMap = new ConcurrentHashMap<>();
  protected Map<String, Optional<String>> currentIpAddressesByHostMap = new ConcurrentHashMap<>();

  // Track all endpoints in startTopology and check whether all their IP addresses have changed.
  protected boolean allStartTopologyIpChanged = false;

  // Track all endpoints in startTopology and check whether they are removed (i.e. could not be resolved ayt DNS).
  protected boolean allStartTopologyEndpointsRemoved = false;
  protected boolean allTopologyChanged = false;
  protected @Nullable BlueGreenPhase currentPhase = BlueGreenPhase.NOT_CREATED;
  protected Set<String> hostNames = ConcurrentHashMap.newKeySet(); // No port

  protected String version = "1.0";
  protected int port = -1;

  protected AtomicConnection connection;
  protected final AtomicReference<@Nullable HostSpec> connectionHostSpec = new AtomicReference<>(null);
  protected final AtomicReference<@Nullable String> connectedIpAddress = new AtomicReference<>(null);
  protected final AtomicBoolean connectionHostSpecCorrect = new AtomicBoolean(false);
  protected final AtomicBoolean panicMode = new AtomicBoolean(true);
  protected @Nullable Future<Void> openConnectionFuture = null;

  // Whether attempts to open a monitoring connection are currently failing, and the nanoTime of the
  // first failure in the current run of failures. A separate flag is used instead of treating 0 as
  // "not failing" because System.nanoTime() has an arbitrary origin and may legitimately return 0.
  protected final AtomicBoolean connectFailing = new AtomicBoolean(false);
  protected final AtomicLong firstConnectFailureTimeNano = new AtomicLong(0);

  // Set once the monitoring endpoint has been continuously unreachable for longer than
  // endpointUnreachableThresholdNano. Reported through BlueGreenInterimStatus so the provider can
  // tell operators that the deployment is not ready for switchover instead of retrying silently.
  protected final AtomicBoolean endpointUnreachable = new AtomicBoolean(false);
  protected final long endpointUnreachableThresholdNano;

  protected final AtomicReference<@Nullable PreparedStatement> checkStatusStatement = new AtomicReference<>(null);

  // AtomicConnection registers 'this' as a GC cleanup referent only; it does not access any
  // not-yet-initialized state during construction, so passing the under-initialization receiver
  // is safe. The checker cannot see this, hence the localized suppression.
  @SuppressWarnings({"argument", "assignment"})
  public BlueGreenStatusMonitor(
      final @NonNull BlueGreenRole role,
      final @NonNull String bgdId,
      final @NonNull HostSpec initialHostSpec,
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull Map<BlueGreenIntervalRate, Long> statusCheckIntervalMap,
      final @Nullable OnBlueGreenStatusChange onBlueGreenStatusChangeFunc) {

    this.role = role;
    this.bgdId = bgdId;
    this.initialHostSpec = initialHostSpec;
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.props = props;
    this.statusCheckIntervalMap = statusCheckIntervalMap;
    this.onBlueGreenStatusChangeFunc = onBlueGreenStatusChangeFunc;

    this.blueGreenDialect = (BlueGreenDialect) this.pluginService.getDialect();
    this.graceEnabled = BlueGreenStatusProvider.BG_DROP_BLUE_CONNECTIONS.getBoolean(props)
        && BlueGreenConnectionPlugin.BG_DROP_BLUE_CONNECTIONS_GRACE_MS.getLong(props) > 0;
    this.collectInstanceIds = this.graceEnabled
        && (this.blueGreenDialect instanceof RdsMysqlDialect || this.blueGreenDialect instanceof RdsPgDialect);
    this.connection = new AtomicConnection(this, PropertyDefinition.LOG_UNCLOSED_CONNECTIONS.getBoolean(props));
    this.endpointUnreachableThresholdNano = TimeUnit.MILLISECONDS.toNanos(
        BlueGreenStatusProvider.BG_ENDPOINT_UNREACHABLE_MS.getLong(props));
  }

  /**
   * For testing purposes.
   *
   * @return current time in nanoseconds
   */
  protected long getNanoTime() {
    return System.nanoTime();
  }

  public void start() {
    executorService.submit(this::runMonitoringLoop);
    executorService.shutdown(); // executor accepts no more tasks
  }

  protected void runMonitoringLoop() {
    try {
      while (!this.stop.get()) {
        try {
          final BlueGreenPhase oldPhase = this.currentPhase;
          this.openConnection();
          this.collectStatus();
          this.collectTopology();
          this.collectHostIpAddresses();
          this.updateIpAddressFlags();

          if (this.currentPhase != null && (oldPhase == null || oldPhase != this.currentPhase)) {
            LOGGER.finest(() -> Messages.get("bgd.statusChanged", new Object[] {this.role, this.currentPhase}));
          }

          // Do not report a status once this monitor has been told to stop: whoever stopped it has
          // moved on to a replacement monitor and must not receive this monitor's view of the world.
          // This is a cheap early exit only; the receiver still has to recognize a status from a
          // discarded monitor, because stop can be set after this check and before the report lands.
          if (this.onBlueGreenStatusChangeFunc != null && !this.stop.get()) {
            this.onBlueGreenStatusChangeFunc.onBlueGreenStatusChanged(this, this.role, this.getInterimStatus());
          }

          long delayMs = statusCheckIntervalMap.getOrDefault(
              this.panicMode.get() ? BlueGreenIntervalRate.HIGH : this.intervalRate.get(),
              DEFAULT_CHECK_INTERVAL_MS);

          this.delay(delayMs);

        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          LOGGER.finest(() -> Messages.get("bgd.interrupted", new Object[] {this.role}));
          return;
        } catch (Exception ex) {
          LOGGER.log(Level.WARNING, ex,
              () -> Messages.get("bgd.monitoringUnhandledException", new Object[] {this.role}));
          if (this.graceEnabled) {
            try {
              this.delay(Math.max(1L, this.statusCheckIntervalMap.getOrDefault(BlueGreenIntervalRate.HIGH, 100L)));
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              return;
            }
          }
        }
      }
    } finally {
      this.connection.clean();
      final HostListProvider hostListProviderCopy = this.hostListProvider;
      if (hostListProviderCopy != null) {
        hostListProviderCopy.stopMonitor();
        if (hostListProviderCopy instanceof CanReleaseResources) {
          ((CanReleaseResources) hostListProviderCopy).releaseResources();
        }
        // Drop the topology this monitor collected. stopMonitor() removes the topology monitor but
        // deliberately leaves its cached Topology in place, and this monitor's cluster id is shared
        // by every monitor created for this deployment and role. A replacement monitor would
        // otherwise start from the topology of the environment this monitor was watching, which
        // after a deployment is deleted no longer exists.
        this.servicesContainer.getEventPublisher().publish(
            new DataInvalidationEvent(Topology.class, this.getHostListProviderClusterId()));
      }
      this.hostListProvider = null;
      this.openConnectionFuture = null;
      LOGGER.finest(() -> Messages.get("bgd.threadCompleted", new Object[] {this.role}));
    }
  }

  BlueGreenInterimStatus getInterimStatus() {
    final BlueGreenInterimStatus status = new BlueGreenInterimStatus(
        this.currentPhase,
        this.version,
        this.port,
        this.startTopology,
        this.currentTopology.get(),
        this.startIpAddressesByHostMap,
        this.currentIpAddressesByHostMap,
        this.hostNames,
        this.allStartTopologyIpChanged,
        this.allStartTopologyEndpointsRemoved,
        this.allTopologyChanged,
        this.endpointUnreachable.get());
    if (this.collectInstanceIds) {
      status.deploymentInstances = this.deploymentInstances;
      status.availableInstanceIds = this.availableInstanceIds;
    }
    return status;
  }

  protected void delay(long delayMs) throws InterruptedException {
    long start = System.nanoTime();
    long end = start + TimeUnit.MILLISECONDS.toNanos(delayMs);
    BlueGreenIntervalRate currentBlueGreenIntervalRate = this.intervalRate.get();
    boolean currentPanic = this.panicMode.get();
    long minDelay = Math.min(delayMs, 50);

    // Repeat until the intervalType has changed, the stop flag has changed, the panic mode flag has changed,
    // or we have hit the specified delay time.
    do {
      synchronized (this.sleepWaitObj) {
        this.sleepWaitObj.wait(minDelay);
      }
    } while (this.intervalRate.get() == currentBlueGreenIntervalRate
        && System.nanoTime() < end
        && !this.stop.get()
        && currentPanic == this.panicMode.get());
  }

  public void setIntervalRate(final @NonNull BlueGreenIntervalRate blueGreenIntervalRate) {
    this.intervalRate.set(blueGreenIntervalRate);
    this.notifyChanges();
  }

  public void setCollectIpAddresses(final boolean collectIpAddresses) {
    this.collectIpAddresses.set(collectIpAddresses);
  }

  public void setCollectTopology(boolean collectTopology) {
    this.collectTopology.set(collectTopology);
  }

  public void setUseIpAddress(boolean useIpAddress) {
    this.useIpAddress.set(useIpAddress);
  }

  public void setStop(boolean stop) {
    this.stop.set(stop);
    this.notifyChanges();
    try {
      if (!this.executorService.awaitTermination(5, TimeUnit.SECONDS)) {
        this.executorService.shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  public void resetCollectedData() {
    this.startIpAddressesByHostMap.clear();
    this.startTopology = new ArrayList<>();
    this.deploymentInstances = Collections.emptyList();
    this.availableInstanceIds = null;
    this.hostNames.clear();
  }

  protected void collectHostIpAddresses() {

    this.currentIpAddressesByHostMap.clear();

    if (this.hostNames != null) {
      for (String host : this.hostNames) {
        this.currentIpAddressesByHostMap.putIfAbsent(host, this.getIpAddress(host));
      }
    }

    if (this.collectIpAddresses.get()) {
      this.startIpAddressesByHostMap.clear();
      this.startIpAddressesByHostMap.putAll(this.currentIpAddressesByHostMap);
    }
  }

  protected void updateIpAddressFlags() {
    if (this.collectTopology.get()) {
      this.allStartTopologyIpChanged = false;
      this.allStartTopologyEndpointsRemoved = false;
      this.allTopologyChanged = false;
      return;
    }

    if (!this.collectIpAddresses.get()) {
      // All hosts in startTopology should resolve to different IP address.
      this.allStartTopologyIpChanged = !this.startTopology.isEmpty()
          && this.startTopology.stream()
          .allMatch(x -> {
            final String host = x.getHost();
            final Optional<String> startIp = this.startIpAddressesByHostMap.get(host);
            final Optional<String> currentIp = this.currentIpAddressesByHostMap.get(host);

            return startIp != null && startIp.isPresent()
                && currentIp != null && currentIp.isPresent()
                && !startIp.get().equals(currentIp.get());
          });
    }

    // All hosts in startTopology should have no IP address. That means that host endpoint
    // couldn't be resolved since DNS entry doesn't exist anymore.
    this.allStartTopologyEndpointsRemoved = !this.startTopology.isEmpty()
        && this.startTopology.stream()
        .allMatch(x -> {
          final String host = x.getHost();
          final Optional<String> startIp = this.startIpAddressesByHostMap.get(host);
          final Optional<String> currentIp = this.currentIpAddressesByHostMap.get(host);
          return startIp != null && startIp.isPresent() && currentIp != null && !currentIp.isPresent();
        });

    if (!this.collectTopology.get()) {
      // All hosts in currentTopology should have no same host in startTopology.
      // All hosts in currentTopology should have changed.
      final Set<String> startTopologyNodes = this.startTopology == null
          ? new HashSet<>()
          : this.startTopology.stream().map(HostSpec::getHost).collect(Collectors.toSet());
      final List<HostSpec> currentTopologyCopy = this.currentTopology.get();
      this.allTopologyChanged = currentTopologyCopy != null
          && !currentTopologyCopy.isEmpty()
          && !startTopologyNodes.isEmpty()
          && currentTopologyCopy.stream().noneMatch(x -> startTopologyNodes.contains(x.getHost()));
    }
  }

  protected Optional<String> getIpAddress(String host) {
    try {
      return Optional.of(InetAddress.getByName(host).getHostAddress());
    } catch (UnknownHostException ex) {
      return Optional.empty();
    }
  }

  protected void collectTopology() throws SQLException {

    // Capture the field into a local so the null-guard narrowing survives subsequent calls.
    final HostListProvider hostListProviderCopy = this.hostListProvider;
    if (hostListProviderCopy == null) {
      return;
    }

    final Connection conn = this.connection.get();
    if (conn == null || conn.isClosed()) {
      return;
    }

    try {
      final List<HostSpec> refreshedTopology = hostListProviderCopy.forceRefresh();
      // forceRefresh() may return null; retain the previously collected topology in that case
      // rather than overwriting it with null (a null topology would later fail an unguarded
      // isEmpty()/stream() check). On the normal path forceRefresh() returns a list.
      if (refreshedTopology != null) {
        this.currentTopology.set(refreshedTopology);
      }
    } catch (TimeoutException e) {
      LOGGER.finest(() -> Messages.get("bgd.forceRefreshTimeout"));
      return;
    }

    if (this.collectTopology.get()) {
      this.startTopology = this.currentTopology.get();
    }

    // Do not update endpoints when topology is frozen.
    final List<HostSpec> currentTopologyCopy = this.currentTopology.get();
    if (currentTopologyCopy != null && this.collectTopology.get()) {
      this.hostNames.addAll(currentTopologyCopy.stream().map(HostSpec::getHost).collect(Collectors.toSet()));
    }
  }

  protected void clearCheckStatusStatement() {
    final PreparedStatement statement = this.checkStatusStatement.getAndSet(null);
    if (statement != null) {
      try {
        statement.close();
      } catch (SQLException e) {
        // Ignore - connection is likely closed
      }
    }
  }

  protected ResultSet executeCheckStatusStatement(final Connection conn) throws SQLException {
    if (this.identityQueryUnavailableOn != null
        && (conn != this.identityQueryUnavailableOn || this.getNanoTime() - this.retryIdentityAfterNano >= 0)) {
      this.clearCheckStatusStatement();
      this.identityQueryUnavailableOn = null;
    }
    final String identityQuery = this.collectInstanceIds && this.identityQueryUnavailableOn == null
        ? this.blueGreenDialect.getBlueGreenStatusWithIdentityQuery() : null;
    this.statusIncludesLocalIdentity = identityQuery != null;
    if (identityQuery != null) {
      try {
        return this.executeStatusQuery(conn, identityQuery);
      } catch (SQLException ex) {
        this.clearCheckStatusStatement();
        this.identityQueryUnavailableOn = conn;
        this.retryIdentityAfterNano = this.getNanoTime() + TimeUnit.MILLISECONDS.toNanos(
            this.statusCheckIntervalMap.getOrDefault(BlueGreenIntervalRate.BASELINE, DEFAULT_CHECK_INTERVAL_MS));
        this.statusIncludesLocalIdentity = false;
        LOGGER.log(Level.FINE, Messages.get("bgd.monitorIdentityUnavailable"), ex);
      }
    }
    return this.executeStatusQuery(conn, this.blueGreenDialect.getBlueGreenStatusQuery());
  }

  private ResultSet executeStatusQuery(final Connection conn, final String query) throws SQLException {
    PreparedStatement statement = this.checkStatusStatement.get();
    if (statement == null) {
      statement = conn.prepareStatement(query);
      this.checkStatusStatement.set(statement);
    }
    return statement.executeQuery();
  }

  protected void collectStatus() {
    this.availableInstanceIds = null;
    final Connection conn = this.connection.get();
    try {
      if (conn == null || conn.isClosed()) {
        return;
      }

      if (!blueGreenDialect.isBlueGreenStatusAvailable(conn)) {
        if (!conn.isClosed()) {
          this.currentPhase = BlueGreenPhase.NOT_CREATED;
          LOGGER.finest(() -> Messages.get("bgd.statusNotAvailable",
              new Object[] {this.role, BlueGreenPhase.NOT_CREATED}));
        } else {
          this.clearCheckStatusStatement();
          this.connection.set(null);
          this.currentPhase = null;
          this.panicMode.set(true);
        }
        return;
      }

      final List<StatusInfo> statusEntries = new ArrayList<>();
      final List<HostSpec> instanceRows = new ArrayList<>();
      final List<String> availableIds = new ArrayList<>();
      int localRows = 0;
      int roleInstanceRows = 0;

      try (ResultSet resultSet = this.executeCheckStatusStatement(conn)) {
        while (resultSet.next()) {
          final String rawVersion = resultSet.getString("version");
          final String version;
          if (rawVersion != null && knownVersions.contains(rawVersion)) {
            version = rawVersion;
          } else {
            version = latestKnownVersion;
            LOGGER.warning(() -> Messages.get("bgd.usesVersion",
                    new Object[] {this.role, rawVersion, latestKnownVersion}));
          }

          final String endpoint = resultSet.getString("endpoint");
          final int port = resultSet.getInt("port");
          final BlueGreenRole role = BlueGreenRole.parseRole(resultSet.getString("role"), version);
          final BlueGreenPhase phase = BlueGreenPhase.parsePhase(resultSet.getString("status"), version);

          final boolean instanceRow = this.statusIncludesLocalIdentity && endpoint != null
              && this.rdsUtils.isRdsInstance(endpoint) && this.rdsUtils.isNotOldInstance(endpoint);
          final String localId = instanceRow ? resultSet.getString("local_instance_id") : null;
          if (localId != null && !localId.isEmpty()) {
            localRows++;
          }
          if (this.role != role) {
            continue;
          }

          // 'endpoint' is read from the RDS blue/green status view's endpoint column, which is
          // NOT NULL; the checker treats ResultSet.getString as @Nullable, so the constructor
          // argument is suppressed here rather than changing behavior.
          @SuppressWarnings("argument")
          final StatusInfo statusInfo = new StatusInfo(version, endpoint, port, phase, role);
          statusEntries.add(statusInfo);
          if (instanceRow) {
            roleInstanceRows++;
          }
          if (localId != null && !localId.isEmpty() && endpoint != null
              && (phase == BlueGreenPhase.CREATED || phase == BlueGreenPhase.PREPARATION
                  || phase == BlueGreenPhase.IN_PROGRESS)) {
            instanceRows.add(new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
                .host(endpoint).port(port).hostId(localId).build());
            if (phase == BlueGreenPhase.CREATED) {
              availableIds.add(localId);
            }
          }
        }
      }

      // Check if there's a cluster writer endpoint.
      StatusInfo statusInfo = statusEntries.stream()
          .filter(x -> rdsUtils.isWriterClusterDns(x.endpoint) && rdsUtils.isNotOldInstance(x.endpoint))
          .findFirst()
          .orElse(null);

      if (statusInfo != null) {
        // Cluster writer endpoint found.
        // Add cluster reader endpoint as well.
        this.hostNames.add(statusInfo.endpoint.toLowerCase().replace(".cluster-", ".cluster-ro-"));
      }

      if (statusInfo == null) {
        // maybe it's an instance endpoint?
        statusInfo = statusEntries.stream()
            .filter(x -> rdsUtils.isRdsInstance(x.endpoint) && rdsUtils.isNotOldInstance(x.endpoint))
            .findFirst()
            .orElse(null);
      }

      if (statusInfo == null) {

        if (statusEntries.isEmpty()) {
          // It's normal to expect that the status table has no entries after BGD is completed.
          // Old1 cluster/instance has been separated and no longer receives
          // updates from related green cluster/instance.
          // Metadata at new blue cluster/instance can be removed after switchover, and it's also expected to get
          // no records.
          if (this.role != BlueGreenRole.SOURCE) {
            LOGGER.finest(() -> Messages.get("bgd.noEntriesInStatusTable", new Object[] {this.role}));
          }
          this.currentPhase = null;
        }

      } else {
        this.currentPhase = statusInfo.phase;
        this.version = statusInfo.version;
        this.port = statusInfo.port;
      }

      if (this.collectTopology.get()) {
        this.hostNames.addAll(
            statusEntries.stream()
                .filter(x -> x.endpoint != null && rdsUtils.isNotOldInstance(x.endpoint))
                .map(x -> x.endpoint.toLowerCase())
                .collect(Collectors.toSet()));
      }

      final boolean targetNotChosen = !this.connectionHostSpecCorrect.get();
      if (targetNotChosen && statusInfo != null && this.isFinishedSwitchoverPhase(statusInfo.phase)) {
        // A row that reports a finished switchover belongs to a deployment that is gone. After the rename its
        // endpoint is the production cluster, which is what this monitor connected to (the application's
        // endpoint) and would be taken for the Blue or Green cluster of the next deployment, with no later
        // re-targeting. Keep the connection as it is until a row of a new deployment shows up.
        final BlueGreenPhase finishedPhase = statusInfo.phase;
        final String finishedEndpoint = statusInfo.endpoint;
        LOGGER.finest(() -> Messages.get("bgd.ignoringFinishedStatusForTarget",
            new Object[] {this.role, finishedPhase, finishedEndpoint}));

      } else if (targetNotChosen && statusInfo != null) {
        // We connected to an initialHostSpec that might be not the desired Blue or Green cluster.
        // We need to reconnect to a correct one.

        String statusInfoHostIpAddress = this.getIpAddress(statusInfo.endpoint).orElse(null);
        String connectedIpAddressCopy = this.connectedIpAddress.get();
        if (connectedIpAddressCopy != null && !connectedIpAddressCopy.equals(statusInfoHostIpAddress)) {
          // Found endpoint confirms that we're connected to a different node, and we need to reconnect.
          this.connectionHostSpec.set(this.hostSpecBuilder
              .host(statusInfo.endpoint)
              .port(statusInfo.port)
              .build());
          this.connectionHostSpecCorrect.set(true);
          this.clearCheckStatusStatement();
          this.connection.set(null);
          this.panicMode.set(true);

        } else {
          // We're already connected to a correct node.
          this.connectionHostSpecCorrect.set(true);
          this.panicMode.set(false);
        }
      }

      if (this.connectionHostSpecCorrect.get() && this.hostListProvider == null) {
        // A connection to a correct cluster (blue or green) is established.
        // Let's initialize HostListProvider
        this.initHostListProvider();
      }
      if (this.collectInstanceIds && this.connectionHostSpecCorrect.get() && conn == this.connection.get()) {
        // A local ID must identify one row of the reporting role. An incomplete target list
        // would reject other valid instances after promotion, so leave that topology unverified.
        final boolean verified = localRows == 1 && !instanceRows.isEmpty()
            && (this.role == BlueGreenRole.SOURCE || roleInstanceRows == 1);
        if (this.collectTopology.get() || this.deploymentInstances.isEmpty()
            || localRows > 1 || (this.role == BlueGreenRole.TARGET && roleInstanceRows > 1)) {
          this.deploymentInstances = verified ? instanceRows : Collections.emptyList();
        }
        if (verified && statusInfo != null && statusInfo.phase == BlueGreenPhase.CREATED) {
          this.availableInstanceIds = availableIds;
        }
      }

    } catch (SQLSyntaxErrorException sqlSyntaxErrorException) {
      this.currentPhase = BlueGreenPhase.NOT_CREATED;
      LOGGER.log(Level.WARNING, sqlSyntaxErrorException,
          () -> Messages.get("bgd.exception", new Object[] {this.role, BlueGreenPhase.NOT_CREATED}));
    } catch (SQLException e) {
      if (!this.isConnectionClosed(conn)) {
        // It's normal to get connection closed during BGD switchover.
        // If connection isn't closed but there's an exception then let's log it.

        // For PG databases. Reported when the deployment metadata cannot be read, which is the normal
        // answer while no deployment exists, so the connection is kept and only the phase is updated.
        if (e.getMessage() != null
            && e.getMessage().contains("An error occured while retrieving the blue/green fast switchover metadata")) {
          this.currentPhase = BlueGreenPhase.NOT_CREATED;

          // Drop the cached statement even though the connection is being kept. It was prepared while
          // the metadata was unavailable, and reusing it means a deployment created later is never
          // observed: this branch is then taken forever and the monitor stays on NOT_CREATED. Every
          // other error path in this method already clears it.
          this.clearCheckStatusStatement();

          // Logged because this branch is otherwise completely silent. A monitor sitting here looks
          // indistinguishable from a hung thread, which is how a stale statement went unnoticed.
          LOGGER.finest(() -> Messages.get("bgd.statusMetadataUnavailable",
              new Object[] {this.role, BlueGreenPhase.NOT_CREATED}));
          return;
        }

        // Let's log it.
        LOGGER.log(Level.FINEST, e, () -> Messages.get("bgd.unhandledSqlException", new Object[] {this.role}));
      }
      this.clearCheckStatusStatement();
      this.connection.set(null);
      this.panicMode.set(true);
    } catch (Exception e) {
      LOGGER.log(Level.FINEST, e, () -> Messages.get("bgd.unhandledException", new Object[] {this.role}));
    }
  }

  /**
   * Whether a phase reports a switchover that has already finished, as
   * {@code BlueGreenStatusProvider.isFinishedSwitchoverStatus} does for a context that never saw the deployment.
   *
   * @param phase the phase of a status row.
   * @return true for POST and COMPLETED.
   */
  protected boolean isFinishedSwitchoverPhase(final @Nullable BlueGreenPhase phase) {
    return phase == BlueGreenPhase.POST || phase == BlueGreenPhase.COMPLETED;
  }

  protected boolean isConnectionClosed(@Nullable Connection conn) {
    try {
      return conn == null || conn.isClosed();
    } catch (SQLException ex) {
      // do nothing
    }
    return true;
  }

  /**
   * Records that a monitoring connection was opened successfully. Clears the tracked failure window
   * and, if the endpoint had already been reported as unreachable, logs the recovery so that an
   * operator who saw the warning also sees it end.
   */
  protected void registerConnectSuccess() {
    this.connectFailing.set(false);
    this.firstConnectFailureTimeNano.set(0);
    if (this.endpointUnreachable.compareAndSet(true, false)) {
      final String host = this.getConnectionHostName();
      LOGGER.info(() -> Messages.get("bgd.endpointReachableAgain", new Object[] {this.role, host}));
    }
  }

  /**
   * Records a failed attempt to open a monitoring connection and, once the endpoint has been
   * continuously unreachable for longer than the configured threshold, latches
   * {@link #endpointUnreachable} and emits a single warning.
   *
   * <p>This exists because an unreachable endpoint is otherwise almost invisible: the monitor drops
   * into panic mode, retries at the HIGH interval, and the only trace is a FINEST-level "Opening
   * monitoring connection" line repeating several times per second with no matching "Opened" line.
   * A green environment the driver cannot reach blocks a switchover, so it warrants a warning.
   *
   * <p>Tracking is skipped while {@code useIpAddress} is set, which is the case during the active
   * switchover phases (PREPARATION, IN_PROGRESS, POST). Nodes are legitimately unavailable then, and
   * being stuck in those phases is already covered by the switchover timeout.
   */
  protected void registerConnectFailure() {
    if (this.useIpAddress.get()) {
      return;
    }

    final long now = this.getNanoTime();

    // Keep the timestamp of the *first* failure in the current run; later failures must not extend
    // the window, otherwise the threshold would never be reached.
    if (this.connectFailing.compareAndSet(false, true)) {
      this.firstConnectFailureTimeNano.set(now);
      return;
    }

    if (now - this.firstConnectFailureTimeNano.get() < this.endpointUnreachableThresholdNano) {
      return;
    }

    if (this.endpointUnreachable.compareAndSet(false, true)) {
      final String host = this.getConnectionHostName();
      final long unreachableMs =
          TimeUnit.NANOSECONDS.toMillis(now - this.firstConnectFailureTimeNano.get());
      LOGGER.warning(() -> Messages.get("bgd.endpointUnreachable",
          new Object[] {this.role, host, unreachableMs}));
    }
  }

  protected String getConnectionHostName() {
    final HostSpec connectionHostSpecCopy = this.connectionHostSpec.get();
    return connectionHostSpecCopy == null ? "<unknown>" : connectionHostSpecCopy.getHost();
  }

  protected void openConnection() {
    final Connection conn = this.connection.get();
    if (!this.isConnectionClosed(conn)) {
      return;
    }

    final Future<Void> openConnectionFutureCopy = this.openConnectionFuture;
    if (openConnectionFutureCopy != null) {
      if (openConnectionFutureCopy.isDone()) {
        if (!this.panicMode.get()) {
          return; // Connection should be open by now.
        }
      } else if (!openConnectionFutureCopy.isCancelled()) {
        // Opening a new connection is in progress. Let's wait.
        return;
      } else {
        this.openConnectionFuture = null;
      }
    }

    this.clearCheckStatusStatement();
    this.connection.set(null);
    this.panicMode.set(true);

    this.openConnectionFuture = openConnectionExecutorService.submit(() -> {

      if (this.connectionHostSpec.get() == null) {
        this.connectionHostSpec.set(this.initialHostSpec);
        this.connectedIpAddress.set(null);
        this.connectionHostSpecCorrect.set(false);
      }

      HostSpec connectionHostSpecCopy = this.connectionHostSpec.get();
      String connectedIpAddressCopy = this.connectedIpAddress.get();

      if (connectionHostSpecCopy == null) {
        // Unreachable: connectionHostSpec was just set to the non-null initialHostSpec above and
        // is only ever set to non-null values. Guard defensively to satisfy the null checker.
        return null;
      }

      try {

        if (this.useIpAddress.get() && connectedIpAddressCopy != null) {
          // Try connecting to all known instance IPs in parallel to minimize disconnected time.
          // This is especially important during switchover when individual nodes may be
          // briefly unavailable.
          Connection established = this.tryConnectToAllInstances(connectionHostSpecCopy);
          if (established != null) {
            this.connection.set(established);
            LOGGER.finest(() -> Messages.get("bgd.openedConnectionWithIp",
                new Object[] {this.role, this.connectedIpAddress.get()}));
            this.registerConnectSuccess();
            this.panicMode.set(false);
            this.notifyChanges();
            return null;
          }

          // Parallel attempts all failed — fall through to throw
          throw new SQLException(Messages.get("bgd.allParallelConnectionAttemptsFailed",
              new Object[] {this.role}));

        } else {

          final HostSpec finalConnectionHostSpecCopy = connectionHostSpecCopy;
          LOGGER.finest(() -> Messages.get("bgd.openingConnection",
                  new Object[] {this.role, finalConnectionHostSpecCopy.getHost()}));

          connectedIpAddressCopy = this.getIpAddress(connectionHostSpecCopy.getHost()).orElse(null);
          this.connection.set(this.pluginService.forceConnect(connectionHostSpecCopy, this.props));
          this.connectedIpAddress.set(connectedIpAddressCopy);

          LOGGER.finest(() -> Messages.get("bgd.openedConnection",
                  new Object[] {this.role, finalConnectionHostSpecCopy.getHost()}));
          this.registerConnectSuccess();
        }
        this.panicMode.set(false);
        this.notifyChanges();

      } catch (SQLException ex) {
        // can't open connection
        this.clearCheckStatusStatement();
        this.connection.set(null);
        this.panicMode.set(true);
        this.registerConnectFailure();
        this.notifyChanges();
      }
      return null;
    });
  }

  /**
   * Attempts to connect to all known instance IPs in parallel and returns the first
   * successful connection. Each task races to set a shared {@link AtomicConnection} via
   * compareAndSet — the first to succeed wins, and all others close their connections
   * immediately. The AtomicConnection's GC-based cleanup provides a safety net for any
   * edge case where a connection might otherwise leak.
   *
   * <p>IP connections are prioritized over endpoint connections to avoid stale DNS data.
   *
   * @param connectionHostSpecCopy the host spec to use as a template (for port, etc.)
   * @return the first successful connection, or null if all attempts failed
   */
  protected @Nullable Connection tryConnectToAllInstances(HostSpec connectionHostSpecCopy) {
    // Collect all unique known IPs for instances in this cluster.
    Set<String> candidateIps = this.startIpAddressesByHostMap.values().stream()
        .filter(Optional::isPresent)
        .map(Optional::get)
        .collect(Collectors.toSet());

    String previousIp = this.connectedIpAddress.get();

    if (candidateIps.isEmpty()) {
      // No known IPs — fall back to single connection attempt with the previous IP.
      if (previousIp != null) {
        return this.tryConnectToSingleIp(previousIp, connectionHostSpecCopy);
      }
      return null;
    }

    // Always include the previously connected IP as a candidate.
    if (previousIp != null) {
      candidateIps.add(previousIp);
    }

    LOGGER.finest(() -> Messages.get("bgd.openingConnectionWithIp",
        new Object[] {this.role, String.join(", ", candidateIps)}));

    // Each task gets its own AtomicConnection to hold its result. AtomicConnection's
    // LazyCleaner guarantees that any connection left in it will be closed when the
    // AtomicConnection becomes unreachable — eliminating leak risk for late completions.
    final AtomicReference<@Nullable String> winnerIp = new AtomicReference<>(null);
    final AtomicReference<@Nullable AtomicConnection> winnerHolder = new AtomicReference<>(null);
    // Latch signals when either a connection succeeds or all tasks complete.
    final CountDownLatch resultReady = new CountDownLatch(1);
    final AtomicInteger completedCount = new AtomicInteger(0);

    ExecutorService parallelConnExecutor = Executors.newFixedThreadPool(
        Math.min(candidateIps.size(), 15));

    final boolean trackUnclosedConnections = PropertyDefinition.LOG_UNCLOSED_CONNECTIONS.getBoolean(this.props);

    try {
      final int totalTasks = candidateIps.size();

      for (String ip : candidateIps) {
        final AtomicConnection taskConnection = new AtomicConnection(this, trackUnclosedConnections);

        parallelConnExecutor.submit(() -> {
          try {
            HostSpec ipHostSpec = this.hostSpecBuilder.copyFrom(connectionHostSpecCopy)
                .host(ip)
                .build();
            Properties connectProps = PropertyUtils.copyProperties(this.props);
            IamAuthConnectionPlugin.IAM_HOST.set(connectProps, connectionHostSpecCopy.getHost());

            // Store connection in this task's AtomicConnection.
            taskConnection.set(this.pluginService.forceConnect(ipHostSpec, connectProps));

            if (taskConnection.get() != null) {
              // Race to be the winner.
              if (winnerHolder.compareAndSet(null, taskConnection)) {
                winnerIp.set(ip);
                resultReady.countDown(); // Wake up the waiting thread immediately.
              }

              // If we lost the race, taskConnection still holds our connection and we can close it.
              // It also will be closed by LazyCleaner when taskConnection becomes unreachable.
              taskConnection.clean();
            }
          } catch (SQLException e) {
            // Connection attempt failed — nothing to clean up.
          } finally {
            // If all tasks have completed (all failed), signal so we don't wait forever.
            if (completedCount.incrementAndGet() >= totalTasks) {
              resultReady.countDown();
            }
          }
        });
      }

      // Wait for the first successful connection or all tasks to complete/timeout.
      long timeoutMs = PropertyDefinition.CONNECT_TIMEOUT.getLong(this.props);
      try {
        resultReady.await(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }

      AtomicConnection winnerConn = winnerHolder.get();
      if (winnerConn != null) {
        Connection winner = winnerConn.get();
        if (winner != null && !winner.isClosed()) {
          // Take ownership: clear the AtomicConnection so LazyCleaner won't close our winner.
          winnerConn.set(null, false);
          this.connectedIpAddress.set(winnerIp.get());
          return winner;
        }
      }

    } catch (SQLException e) {
      // winner.isClosed() threw — no valid connection.
    } finally {
      parallelConnExecutor.shutdownNow();
      // All non-winner AtomicConnection instances will be cleaned up by LazyCleaner
      // when they become unreachable, closing any connections they hold.
    }

    return null;
  }

  /**
   * Attempts a single IP connection. Used as a fallback when only one IP is known.
   *
   * @param ip the IP address to connect to
   * @param connectionHostSpecCopy the host spec the IP host spec is derived from
   * @return the opened connection, or {@code null} if the attempt failed
   */
  protected @Nullable Connection tryConnectToSingleIp(String ip, HostSpec connectionHostSpecCopy) {
    try {
      HostSpec ipHostSpec = this.hostSpecBuilder.copyFrom(connectionHostSpecCopy)
          .host(ip)
          .build();
      Properties connectProps = PropertyUtils.copyProperties(this.props);
      IamAuthConnectionPlugin.IAM_HOST.set(connectProps, connectionHostSpecCopy.getHost());

      LOGGER.finest(() -> Messages.get("bgd.openingConnectionWithIp",
          new Object[] {this.role, ip}));

      Connection conn = this.pluginService.forceConnect(ipHostSpec, connectProps);
      this.connectedIpAddress.set(ip);
      return conn;
    } catch (SQLException ex) {
      return null;
    }
  }

  protected void notifyChanges() {
    synchronized (this.sleepWaitObj) {
      this.sleepWaitObj.notifyAll();
    }
  }

  /**
   * The cluster id used for this monitor's {@link HostListProvider}. A separate, unique id keeps the
   * blue and green topologies from interfering with each other and with the application's own host
   * list providers.
   *
   * <p>Note that it is derived only from the deployment id and the role, so it is the same for every
   * monitor ever created for this deployment and role. Anything cached under it therefore outlives an
   * individual monitor and has to be cleaned up when the monitor goes away.
   *
   * @return the cluster id this monitor's host list provider is registered under.
   */
  protected String getHostListProviderClusterId() {
    return String.format("%s::%s::%s", this.bgdId, this.role, BG_CLUSTER_ID);
  }

  protected void initHostListProvider() throws SQLException {
    if (this.hostListProvider != null || !this.connectionHostSpecCorrect.get()) {
      return;
    }

    final Properties hostListProperties = PropertyUtils.copyProperties(this.props);

    // Need to instantiate a separate HostListProvider with
    // a special unique clusterId to avoid interference with other HostListProviders opened for this cluster.
    // Blue and Green clusters are expected to have different clusterId.

    RdsHostListProvider.CLUSTER_ID.set(hostListProperties, this.getHostListProviderClusterId());

    LOGGER.finest(() -> Messages.get("bgd.createHostListProvider",
            new Object[] {this.role, RdsHostListProvider.CLUSTER_ID.getString(hostListProperties)}));

    String protocol = this.connectionUrlParser.getProtocol(this.pluginService.getOriginalUrl());
    final HostSpec connectionHostSpecCopy = this.connectionHostSpec.get();
    if (connectionHostSpecCopy != null) {
      String hostListProviderUrl = String.format("%s%s/", protocol, connectionHostSpecCopy.getHostAndPort());
      this.hostListProvider = this.pluginService.getDialect()
          .getHostListProviderSupplier()
          .getProvider(
              hostListProperties,
              hostListProviderUrl,
              this.servicesContainer);
    } else {
      LOGGER.warning(() -> Messages.get("bgd.hostSpecNull"));
    }
  }

  private static class StatusInfo {
    public String version;
    public String endpoint;
    public int port;
    public BlueGreenPhase phase;
    public BlueGreenRole role;

    StatusInfo(String version, String endpoint, int port, BlueGreenPhase phase, BlueGreenRole role) {
      this.version = version;
      this.endpoint = endpoint;
      this.port = port;
      this.phase = phase;
      this.role = role;
    }
  }
}
