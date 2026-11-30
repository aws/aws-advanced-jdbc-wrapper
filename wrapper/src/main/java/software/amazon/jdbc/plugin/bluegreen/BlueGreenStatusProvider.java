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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.dialect.BlueGreenDialect;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.plugin.OpenedConnectionTracker.BlueGreenRoutingUpdate;
import software.amazon.jdbc.plugin.bluegreen.routing.ConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.ExecuteRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.RejectConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SubstituteConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SuspendConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SuspendExecuteRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.SuspendUntilCorrespondingNodeFoundConnectRouting;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.ResourceLock;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.events.MonitorResetEvent;
import software.amazon.jdbc.util.storage.StorageService;

public class BlueGreenStatusProvider {

  private static final Logger LOGGER = Logger.getLogger(BlueGreenStatusProvider.class.getName());

  public static final AwsWrapperProperty BG_INTERVAL_BASELINE_MS = new AwsWrapperProperty(
      "bgBaselineMs", "60000",
      "Baseline Blue/Green Deployment status checking interval (in msec).");

  public static final AwsWrapperProperty BG_INTERVAL_INCREASED_MS = new AwsWrapperProperty(
      "bgIncreasedMs", "1000",
      "Increased Blue/Green Deployment status checking interval (in msec).");

  public static final AwsWrapperProperty BG_INTERVAL_HIGH_MS = new AwsWrapperProperty(
      "bgHighMs", "100",
      "High Blue/Green Deployment status checking interval (in msec).");

  public static final AwsWrapperProperty BG_SWITCHOVER_TIMEOUT_MS = new AwsWrapperProperty(
      "bgSwitchoverTimeoutMs", "180000", // 3min
      "Blue/Green Deployment switchover timeout (in msec).");

  public static final AwsWrapperProperty BG_RELEASE_ON_BLUE_DNS_UPDATE = new AwsWrapperProperty(
      "bgReleaseOnBlueDnsUpdate", "true",
      "If set to true, allows to stop holding traffic as soon as all blue endpoints resolve to new "
          + "IP addresses, without waiting for the deployment to report a status after "
          + "SWITCHOVER_IN_PROGRESS.");

  public static final AwsWrapperProperty BG_DROP_BLUE_CONNECTIONS = new AwsWrapperProperty(
      "bgDropBlueConnections", "true",
      "If set to true, abort tracked blue connections during a Blue/Green Deployment switchover.");

  public static final AwsWrapperProperty BG_DEPLOYMENT_REMOVED_GRACE_MS = new AwsWrapperProperty(
      "bgDeploymentRemovedGraceMs", "30000",
      "Time (in msec) that a Blue/Green Deployment must be continuously absent from the status "
          + "information reported by the blue database before it is treated as deleted and the "
          + "monitoring context is reset.");

  public static final AwsWrapperProperty BG_ENDPOINT_UNREACHABLE_MS = new AwsWrapperProperty(
      "bgEndpointUnreachableMs", "60000",
      "Time (in msec) that a Blue/Green monitoring endpoint must be continuously unreachable before "
          + "the driver reports it as unreachable and reports the deployment as not ready for "
          + "switchover.");

  private static final String MONITORING_PROPERTY_PREFIX = "blue-green-monitoring-";
  private static final String DEFAULT_CONNECT_TIMEOUT_MS = String.valueOf(TimeUnit.SECONDS.toMillis(10));
  private static final String DEFAULT_SOCKET_TIMEOUT_MS = String.valueOf(TimeUnit.SECONDS.toMillis(10));

  protected final HostSpecBuilder hostSpecBuilder = new HostSpecBuilder(new SimpleHostAvailabilityStrategy());

  protected final @Nullable BlueGreenStatusMonitor[] monitors = { null, null };
  protected int[] interimStatusHashes = { 0, 0 };
  protected int lastContextHash = 0;
  protected @Nullable BlueGreenInterimStatus[] interimStatuses = { null, null };
  protected final Map<String, Optional<String>> hostIpAddresses = new ConcurrentHashMap<>();

  // The second parameter of Pair is null when no corresponding node is found.
  protected final Map<String, Pair<HostSpec, @Nullable HostSpec>> correspondingNodes = new ConcurrentHashMap<>();

  // all known host names; host with no port
  protected final Map<String, BlueGreenRole> roleByHost = new ConcurrentHashMap<>();
  protected final Map<String, Set<String>> iamHostSuccessfulConnects = new ConcurrentHashMap<>();
  protected final Map<String, Instant> greenNodeChangeNameTimes = new ConcurrentHashMap<>();
  protected @Nullable BlueGreenStatus summaryStatus = null;
  protected BlueGreenPhase latestStatusPhase = BlueGreenPhase.NOT_CREATED;

  protected boolean rollback = false;
  protected boolean blueDnsUpdateCompleted = false;
  // Tracks whether traffic has already been released based on the blue DNS update, so the event is
  // logged and timed once per switchover instead of on every status update.
  protected final AtomicBoolean releasedOnBlueDnsUpdate = new AtomicBoolean(false);
  protected boolean greenDnsRemoved = false;
  protected boolean greenTopologyChanged = false;
  protected AtomicBoolean monitorResetOnInProgressCompleted = new AtomicBoolean(false);
  protected AtomicBoolean monitorResetOnTopologyCompleted = new AtomicBoolean(false);
  protected final AtomicBoolean allGreenNodesChangedName = new AtomicBoolean(false);
  // Tracks whether the pre-switchover "green topology recognized" readiness event has already
  // been logged for the current deployment, so it is emitted at most once per deployment cycle.
  protected final AtomicBoolean greenTopologyRecognizedLogged = new AtomicBoolean(false);
  protected long postStatusEndTimeNano = 0;

  // Whether the blue database is currently reporting no status information at all for this
  // deployment, and the nanoTime when that was first observed. A separate flag is used instead of
  // treating 0 as "not absent" because System.nanoTime() has an arbitrary origin and may
  // legitimately return 0.
  protected boolean deploymentAbsent = false;
  protected long deploymentAbsentSinceNano = 0;

  // Guards the "not ready for switchover" warning so it is emitted once per outage instead of on
  // every status update.
  protected final AtomicBoolean greenUnreachableLogged = new AtomicBoolean(false);

  // Whether the green environment has reported itself as part of this deployment at least once.
  // Until it has, an absent green status means its metadata has not been provisioned yet rather than
  // that the deployment is gone.
  protected boolean targetDeploymentSeen = false;

  protected final ResourceLock processStatusLock = new ResourceLock();

  // Status check interval time in millis for each BlueGreenIntervalRate.
  protected final Map<BlueGreenIntervalRate, Long> statusCheckIntervalMap = new HashMap<>();
  protected final long switchoverTimeoutNano;
  protected final long deploymentRemovedGraceNano;

  protected final FullServicesContainer servicesContainer;
  protected final StorageService storageService;
  protected final PluginService pluginService;
  protected final Properties props;
  protected final String bgdId;
  protected final String clusterId;
  protected Map<String, PhaseTimeInfo> phaseTimeNano = new ConcurrentHashMap<>();
  protected final RdsUtils rdsUtils = new RdsUtils();
  protected @Nullable OpenedConnectionTracker tracker = null;
  protected final boolean dropBlueConnectionsSetting;
  private final long dropBlueConnectionsGraceMs;
  protected boolean blueConnectionsDropped = false;
  private boolean resetSinceBlueGrace;
  private boolean newBlueGraceCycle;
  private boolean retryRoutingUpdate;

  // initMonitoring() creates and starts the monitor threads; it only reads fields assigned earlier
  // in this constructor and publishes 'this' as a status-change callback that fires after
  // construction completes. Calling it during construction is safe; the checker cannot see this.
  @SuppressWarnings("method.invocation")
  public BlueGreenStatusProvider(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull String bgdId,
      final @NonNull String clusterId) {

    this.servicesContainer = servicesContainer;
    this.storageService = servicesContainer.getStorageService();
    this.pluginService = servicesContainer.getPluginService();
    this.props = props;
    this.bgdId = bgdId;
    this.clusterId = clusterId;

    this.statusCheckIntervalMap.put(BlueGreenIntervalRate.BASELINE, BG_INTERVAL_BASELINE_MS.getLong(props));
    this.statusCheckIntervalMap.put(BlueGreenIntervalRate.INCREASED, BG_INTERVAL_INCREASED_MS.getLong(props));
    this.statusCheckIntervalMap.put(BlueGreenIntervalRate.HIGH, BG_INTERVAL_HIGH_MS.getLong(props));

    this.switchoverTimeoutNano = TimeUnit.MILLISECONDS.toNanos(BG_SWITCHOVER_TIMEOUT_MS.getLong(props));
    this.deploymentRemovedGraceNano =
        TimeUnit.MILLISECONDS.toNanos(BG_DEPLOYMENT_REMOVED_GRACE_MS.getLong(props));

    this.dropBlueConnectionsGraceMs =
        BlueGreenConnectionPlugin.BG_DROP_BLUE_CONNECTIONS_GRACE_MS.getLong(props);
    this.dropBlueConnectionsSetting = BG_DROP_BLUE_CONNECTIONS.getBoolean(props);
    if (dropBlueConnectionsSetting) {
      this.tracker = this.dropBlueConnectionsGraceMs > 0 ? OpenedConnectionTracker.forBlueGreen(this.pluginService)
          : new OpenedConnectionTracker(this.pluginService);
    }

    final Dialect dialect = this.pluginService.getDialect();
    if (dialect instanceof BlueGreenDialect) {
      this.initMonitoring();
    } else {
      LOGGER.warning(() -> Messages.get("bgd.unsupportedDialect",
          new Object[] {this.bgdId, dialect.getClass().getSimpleName()}));
    }
  }

  protected void initMonitoring() {
    final BlueGreenStatusMonitor sourceMonitor =
        new BlueGreenStatusMonitor(
            BlueGreenRole.SOURCE,
            this.bgdId,
            this.pluginService.getCurrentHostSpec(),
            this.servicesContainer,
            this.getMonitoringProperties(),
            statusCheckIntervalMap,
            this::onMonitorStatusChanged);
    monitors[BlueGreenRole.SOURCE.getValue()] = sourceMonitor;
    sourceMonitor.start();

    final BlueGreenStatusMonitor targetMonitor =
        new BlueGreenStatusMonitor(
            BlueGreenRole.TARGET,
            this.bgdId,
            this.pluginService.getCurrentHostSpec(),
            this.servicesContainer,
            this.getMonitoringProperties(),
            statusCheckIntervalMap,
            this::onMonitorStatusChanged);
    monitors[BlueGreenRole.TARGET.getValue()] = targetMonitor;
    targetMonitor.start();
  }

  // The key 'p' comes from stringPropertyNames(), so getProperty(p) is non-null; only the stub
  // types Properties.put's value @NonNull.
  @SuppressWarnings("argument")
  protected Properties getMonitoringProperties() {
    final Properties monitoringConnProperties = PropertyUtils.copyProperties(this.props);

    // Drop inherited restrictions before the monitoring overrides are applied, so an explicit
    // '<prefix>' value below still takes effect. The green node is a replica until it gets promoted,
    // so a target driver setting that rejects read-only servers would stop the green monitor from
    // ever reading the deployment status.
    PropertyUtils.removeHostSelectionProperties(
        monitoringConnProperties, this.pluginService.getTargetDriverDialect());

    this.props.stringPropertyNames().stream()
        .filter(p -> p.startsWith(MONITORING_PROPERTY_PREFIX))
        .forEach(
            p -> {
              monitoringConnProperties.put(
                  p.substring(MONITORING_PROPERTY_PREFIX.length()),
                  this.props.getProperty(p));
              monitoringConnProperties.remove(p);
            });

    monitoringConnProperties.putIfAbsent(PropertyDefinition.CONNECT_TIMEOUT.name, DEFAULT_CONNECT_TIMEOUT_MS);
    monitoringConnProperties.putIfAbsent(PropertyDefinition.SOCKET_TIMEOUT.name, DEFAULT_SOCKET_TIMEOUT_MS);

    monitoringConnProperties.put(BlueGreenConnectionPlugin.BG_SKIP_ROUTING_IN_FORCE_CONNECT, "true");

    return monitoringConnProperties;
  }

  /**
   * Entry point for the monitors. Discards a status produced by a monitor that is no longer the one
   * registered for its role, then hands the rest over to {@link #prepareStatus}.
   *
   * <p>This guard is required, not defensive. resetContext() runs on one monitor's thread while the
   * other monitor may already be inside its own reporting call, blocked on {@code processStatusLock}.
   * Stopping a monitor does not interrupt that: it waits up to five seconds for termination and the
   * blocked thread is not terminating, so once resetContext() releases the lock the discarded monitor
   * proceeds and writes its stale view into the freshly cleared context. That is how a deleted
   * deployment's green node reappeared in roleByHost and hostIpAddresses and survived into the next
   * deployment, since neither map is ever pruned.
   *
   * @param monitor       the monitor reporting the status.
   * @param role          the role the monitor is monitoring.
   * @param interimStatus the status the monitor collected.
   */
  protected void onMonitorStatusChanged(
      final @NonNull BlueGreenStatusMonitor monitor,
      final @NonNull BlueGreenRole role,
      final @NonNull BlueGreenInterimStatus interimStatus) {

    this.prepareStatus(monitor, role, interimStatus);
  }

  protected void prepareStatus(
      final @NonNull BlueGreenRole role,
      final @NonNull BlueGreenInterimStatus interimStatus) {

    this.prepareStatus(null, role, interimStatus);
  }

  /**
   * Processes a status reported by a monitor, updating the summary status, the corresponding node map
   * and the monitors themselves.
   *
   * @param reportingMonitor the monitor that produced this status, or null to skip the check that it
   *                         is still the current monitor for its role.
   * @param role             the role the status belongs to.
   * @param interimStatus    the status that was collected.
   */
  protected void prepareStatus(
      final @Nullable BlueGreenStatusMonitor reportingMonitor,
      final @NonNull BlueGreenRole role,
      final @NonNull BlueGreenInterimStatus interimStatus) {

    try (ResourceLock ignored = this.processStatusLock.obtain()) {
      try {
        this.processMonitorReport(reportingMonitor, role, interimStatus);
      } catch (RuntimeException ex) {
        if (this.retryRoutingUpdate) {
          OpenedConnectionTracker.failBlueGreenRouting(this.bgdId);
        }
        throw ex;
      }
    }
  }

  private void processMonitorReport(final @Nullable BlueGreenStatusMonitor reportingMonitor,
      final BlueGreenRole role, final BlueGreenInterimStatus interimStatus) {

    // The check has to happen under the lock, together with the work it guards. resetContext() runs
    // on one monitor's thread while the other monitor may already be inside this method, blocked on
    // this very lock. Stopping a monitor does not interrupt that: it waits up to five seconds for
    // termination and the blocked thread is not terminating, so once resetContext() releases the
    // lock the discarded monitor proceeds and writes its stale view into the freshly cleared
    // context. That is how a deleted deployment's green node reappeared in roleByHost and
    // hostIpAddresses and survived into the next deployment, since neither map is ever pruned.
    if (reportingMonitor != null && this.monitors[role.getValue()] != reportingMonitor) {
      LOGGER.finest(() -> Messages.get("bgd.statusFromDiscardedMonitor",
          new Object[] {this.bgdId, role}));
      return;
    }

    // Detect changes
    final int statusHash = this.dropBlueConnectionsSetting && this.dropBlueConnectionsGraceMs > 0
        ? interimStatus.getGraceHashCode() : interimStatus.getCustomHashCode();
    int contextHash = this.getContextHash();
    if (!this.retryRoutingUpdate && this.interimStatusHashes[role.getValue()] == statusHash
        && this.lastContextHash == contextHash) {
      // no changes detected

      // Even when no changes are detected, check if the switchover timer has expired.
      // This prevents the plugin from remaining stuck in IN_PROGRESS when the monitor
      // cannot reconnect to detect the phase change from RDS.
      this.checkSwitchoverTimerExpiry();

      // Same reasoning for a deleted deployment: it is detected from how long the status
      // information has been missing, and a deleted deployment reports an identical interim
      // status on every tick, so this check has to keep running once changes stop arriving.
      this.checkDeploymentRemoved();

      return;
    }

    // There are some changes detected.

    if (this.isFinishedSwitchoverStatus(interimStatus)) {
      // Record the hash so that identical reads take the unchanged path above, but keep the status
      // itself out of the context: storing it would let a later CREATED from the TARGET monitor be
      // mistaken for a rollback, and its hosts and IP addresses belong to a deployment that is gone.
      this.interimStatusHashes[role.getValue()] = statusHash;
      this.lastContextHash = contextHash;
      LOGGER.fine(() -> Messages.get("bgd.ignoringFinishedSwitchoverStatus",
          new Object[] {this.bgdId, role, interimStatus.blueGreenPhase}));
      return;
    }

    // Let's update summary status.

    LOGGER.finest(() -> Messages.get("bgd.interimStatus",
        new Object[] {this.bgdId, role, interimStatus}));

    this.retryRoutingUpdate = this.dropBlueConnectionsSetting && this.dropBlueConnectionsGraceMs > 0;
    this.updatePhase(role, interimStatus);

    if (this.resetSinceBlueGrace && (interimStatus.blueGreenPhase == BlueGreenPhase.CREATED
        || interimStatus.blueGreenPhase == BlueGreenPhase.PREPARATION)) {
      this.newBlueGraceCycle = true;
    }
    if (this.shouldStartBlueGrace()) {
      final boolean targetBeforePromotion = role == BlueGreenRole.TARGET && interimStatus.blueGreenPhase != null
          && interimStatus.blueGreenPhase.getValue() <= BlueGreenPhase.IN_PROGRESS.getValue();
      this.startBlueGrace(
          role == BlueGreenRole.SOURCE ? interimStatus : this.interimStatuses[BlueGreenRole.SOURCE.getValue()],
          targetBeforePromotion ? interimStatus : this.interimStatuses[BlueGreenRole.TARGET.getValue()]);
    }

    // Store interimStatus and corresponding hash
    this.interimStatuses[role.getValue()] = interimStatus;
    this.interimStatusHashes[role.getValue()] = statusHash;
    this.lastContextHash = contextHash;

    // Record that the green environment has confirmed its membership of this deployment. The
    // status was just stored, so a role that is not reporting an absent deployment is reporting a
    // real phase. See getRoleReportingDeploymentAbsent() for why this matters.
    if (role == BlueGreenRole.TARGET && !this.reportsDeploymentAbsent(BlueGreenRole.TARGET)) {
      this.targetDeploymentSeen = true;
    }

    // Update map of IP addresses.
    this.hostIpAddresses.putAll(interimStatus.startIpAddressesByHostMap);

    // Update roleByHost based on provided host names.
    interimStatus.hostNames.forEach(x -> this.roleByHost.put(x.toLowerCase(), role));

    this.updateCorrespondingNodes();
    this.updateSummaryStatus(role, interimStatus);
    this.updateMonitors();
    this.updateStatusCache();
    this.retryRoutingUpdate = false;
    this.logCurrentContext();

    // Report a green environment the driver cannot reach. This runs before the readiness event
    // below because it re-arms it, so that recovery is logged and not only the outage.
    this.checkGreenReachability();

    // Log a one-time readiness event once the target green topology has been recognized,
    // so operators can confirm per-instance readiness before starting a manual switchover.
    this.logGreenTopologyRecognized();

    // Log final switchover results.
    this.logSwitchoverFinalSummary();

    this.resetContextWhenCompleted();

    // Checked last so that a completed switchover is handled by resetContextWhenCompleted()
    // above; after that call the interim statuses are cleared and this becomes a no-op.
    this.checkDeploymentRemoved();
  }

  /**
   * Whether a status reports a switchover that finished before this context discovered the
   * deployment. resetContextWhenCompleted() starts fresh monitors right after a switchover, and they
   * can still read the deployment's POST or COMPLETED status for a few seconds. A context that never
   * saw CREATED has not collected the start-of-switchover IP addresses, topology or corresponding
   * nodes, so POST routing has nothing to offer it and the DNS updates that end POST can never be
   * observed. Such a status is treated as already finished and ignored, which keeps the context in
   * idle monitoring until a new deployment is created. A context that saw CREATED keeps adopting
   * POST, including when it missed PREPARATION and IN_PROGRESS during a fast switchover.
   *
   * @param interimStatus the status reported by a monitor.
   * @return true if the status should be ignored.
   */
  protected boolean isFinishedSwitchoverStatus(final BlueGreenInterimStatus interimStatus) {
    return !this.rollback
        && this.latestStatusPhase == BlueGreenPhase.NOT_CREATED
        && (interimStatus.blueGreenPhase == BlueGreenPhase.POST
        || interimStatus.blueGreenPhase == BlueGreenPhase.COMPLETED);
  }

  protected void updatePhase(BlueGreenRole role, BlueGreenInterimStatus interimStatus) {
    BlueGreenInterimStatus roleStatus = this.interimStatuses[role.getValue()];
    BlueGreenPhase latestInterimPhase = roleStatus == null ? BlueGreenPhase.NOT_CREATED : roleStatus.blueGreenPhase;

    if (role == BlueGreenRole.TARGET // Only roll back based on TARGET.
        && latestInterimPhase != null
        && interimStatus.blueGreenPhase != null
        // NOT_CREATED does not indicate a rollback. A monitor reports it both when the deployment is
        // genuinely absent and when the status can't be read at all: the metadata view is missing, the
        // query fails to parse, or the server reports an error retrieving it. Those are all expected
        // once a switchover tears the deployment down. Treating them as a rollback would reinstate the
        // pre-switchover routing and send traffic back to the old topology. An actual rollback reports
        // the deployment as AVAILABLE again, which maps to CREATED.
        && interimStatus.blueGreenPhase != BlueGreenPhase.NOT_CREATED
        && latestStatusPhase != BlueGreenPhase.COMPLETED
        && interimStatus.blueGreenPhase.getValue() < latestInterimPhase.getValue()) {
      this.rollback = true;
      LOGGER.finest(() -> Messages.get("bgd.rollback", new Object[] {this.bgdId}));
    }

    final BlueGreenPhase phase = interimStatus.blueGreenPhase;
    if (phase == null) {
      return;
    }

    // Do not allow status moves backward (unless it's rollback).
    // That could be caused by updating blue/green nodes delays.
    if (!this.rollback) {
      if (phase.getValue() >= this.latestStatusPhase.getValue()) {
        this.latestStatusPhase = phase;
      }
    } else {
      if (phase.getValue() < this.latestStatusPhase.getValue()) {
        this.latestStatusPhase = phase;
      }
    }
  }

  protected void updateStatusCache() {
    final BlueGreenStatus latestCachedStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);
    // summaryStatus is assigned a non-null value by updateSummaryStatus() before this runs; capture
    // into a local and guard so the checker can prove non-null across the storageService call.
    final BlueGreenStatus summary = this.summaryStatus;
    if (summary != null) {
      if (this.blueConnectionsDropped && this.dropBlueConnectionsGraceMs > 0) {
        final BlueGreenInterimStatus source = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
        final BlueGreenInterimStatus target = this.interimStatuses[BlueGreenRole.TARGET.getValue()];
        // Only the RDS status view supplies durable physical IDs. Aurora names may be reused.
        final boolean stableIds = !this.resetSinceBlueGrace && ((source != null && source.deploymentInstances != null)
            || (target != null && target.deploymentInstances != null));
        final boolean promoted = this.latestStatusPhase == BlueGreenPhase.POST
            || this.latestStatusPhase == BlueGreenPhase.COMPLETED || this.releasedOnBlueDnsUpdate.get();
        final BlueGreenRoutingUpdate update;
        final boolean timedOut = this.latestStatusPhase == BlueGreenPhase.IN_PROGRESS
            && summary.getCurrentPhase() == BlueGreenPhase.COMPLETED;
        if (stableIds && promoted && !this.rollback) {
          update = BlueGreenRoutingUpdate.PROMOTED;
        } else if (stableIds && (this.rollback || timedOut)) {
          update = BlueGreenRoutingUpdate.BLOCK_KNOWN_SOURCE;
        } else {
          update = BlueGreenRoutingUpdate.ROUTING_ONLY;
        }

        // Only AVAILABLE rows from the new monitors can restore individual sources.
        final List<String> availableSourceIds = this.resetSinceBlueGrace
            && this.latestStatusPhase == BlueGreenPhase.CREATED && source != null && target != null
            && source.availableInstanceIds != null && target.availableInstanceIds != null
            ? source.availableInstanceIds : Collections.emptyList();
        OpenedConnectionTracker.publishBlueGreenRouting(this.bgdId, update, availableSourceIds,
            () -> this.storageService.set(this.bgdId, summary));
      } else {
        this.storageService.set(this.bgdId, summary);
      }
      this.storePhaseTime(summary.getCurrentPhase());
    }

    // Notify all waiting threads that status is updated.
    // Those waiting threads are waiting on an existing status so we need to notify on it.
    if (latestCachedStatus != null) {
      //noinspection SynchronizationOnLocalVariableOrMethodParameter
      synchronized (latestCachedStatus) {
        latestCachedStatus.notifyAll();
      }
    }
  }

  /**
   * Update corresponding nodes
   * Blue writer node is mapped to a green writer node.
   * Blue reader nodes are mapped to green reader nodes.
   */
  protected void updateCorrespondingNodes() {
    this.correspondingNodes.clear();

    BlueGreenInterimStatus sourceInterimStatus = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
    BlueGreenInterimStatus targetInterimStatus = this.interimStatuses[BlueGreenRole.TARGET.getValue()];
    if (sourceInterimStatus != null && !Utils.isNullOrEmpty(sourceInterimStatus.startTopology)
        && targetInterimStatus != null && !Utils.isNullOrEmpty(targetInterimStatus.startTopology)) {

      HostSpec blueWriterHostSpec = getWriterHost(BlueGreenRole.SOURCE);
      HostSpec greenWriterHostSpec = getWriterHost(BlueGreenRole.TARGET);
      List<HostSpec> sortedBlueReaderHostSpecs = getReaderHosts(BlueGreenRole.SOURCE);
      List<HostSpec> sortedGreenReaderHostSpecs = getReaderHosts(BlueGreenRole.TARGET);

      if (blueWriterHostSpec != null) {
        // greenWriterHostSpec can be null but that will be handled properly by corresponding routing.
        this.correspondingNodes.put(
            blueWriterHostSpec.getHost(), Pair.create(blueWriterHostSpec, greenWriterHostSpec));
      }

      if (!Utils.isNullOrEmpty(sortedBlueReaderHostSpecs)) {
        // Map blue readers to green nodes.
        if (!Utils.isNullOrEmpty(sortedGreenReaderHostSpecs)) {
          int greenIndex = 0;
          for (HostSpec blueHostSpec : sortedBlueReaderHostSpecs) {
            this.correspondingNodes.put(
                blueHostSpec.getHost(), Pair.create(blueHostSpec, sortedGreenReaderHostSpecs.get(greenIndex++)));
            greenIndex %= sortedGreenReaderHostSpecs.size();
          }
        } else {
          // There's no green reader nodes. We have to map all blue reader nodes to the green writer.
          for (HostSpec blueHostSpec : sortedBlueReaderHostSpecs) {
            this.correspondingNodes.put(
                blueHostSpec.getHost(), Pair.create(blueHostSpec, greenWriterHostSpec));
          }
        }
      }
    }

    if (sourceInterimStatus != null && !Utils.isNullOrEmpty(sourceInterimStatus.hostNames)
        && targetInterimStatus != null && !Utils.isNullOrEmpty(targetInterimStatus.hostNames)) {

      Set<String> blueHosts = sourceInterimStatus.hostNames;
      Set<String> greenHosts = targetInterimStatus.hostNames;

      // Find corresponding cluster hosts
      String blueClusterHost = blueHosts.stream().filter(this.rdsUtils::isWriterClusterDns)
          .findFirst()
          .orElse(null);
      String greenClusterHost = greenHosts.stream().filter(this.rdsUtils::isWriterClusterDns)
          .findFirst()
          .orElse(null);

      if (!StringUtils.isNullOrEmpty(blueClusterHost) && !StringUtils.isNullOrEmpty(greenClusterHost)) {
        this.correspondingNodes.putIfAbsent(blueClusterHost,
            Pair.create(
                this.hostSpecBuilder.host(blueClusterHost).build(),
                this.hostSpecBuilder.host(greenClusterHost).build()));
      }

      // Find corresponding cluster reader hosts
      String blueClusterReaderHost = blueHosts.stream().filter(this.rdsUtils::isReaderClusterDns)
          .findFirst()
          .orElse(null);
      String greenClusterReaderHost = greenHosts.stream().filter(this.rdsUtils::isReaderClusterDns)
          .findFirst()
          .orElse(null);

      if (!StringUtils.isNullOrEmpty(blueClusterReaderHost)
          && !StringUtils.isNullOrEmpty(greenClusterReaderHost)) {
        this.correspondingNodes.putIfAbsent(blueClusterReaderHost,
            Pair.create(
                this.hostSpecBuilder.host(blueClusterReaderHost).build(),
                this.hostSpecBuilder.host(greenClusterReaderHost).build()));
      }

      blueHosts.stream().filter(this.rdsUtils::isRdsCustomClusterDns).forEach(blueHost -> {
        final String customClusterName = this.rdsUtils.getRdsClusterId(blueHost);
        if (customClusterName != null) {
          greenHosts.stream()
              .filter(x -> {
                if (!this.rdsUtils.isRdsCustomClusterDns(x)) {
                  return false;
                }
                // getRdsClusterId is @Nullable; capture and guard before passing to
                // removeGreenInstancePrefix (whose parameter is @NonNull). A null id can never
                // equal the non-null customClusterName, so the guard preserves behavior.
                final String greenClusterId = this.rdsUtils.getRdsClusterId(x);
                return greenClusterId != null
                    && customClusterName.equals(this.rdsUtils.removeGreenInstancePrefix(greenClusterId));
              })
              .findFirst()
              .ifPresent(y -> this.correspondingNodes.putIfAbsent(blueHost,
                  Pair.create(
                      this.hostSpecBuilder.host(blueHost).build(),
                      this.hostSpecBuilder.host(y).build())));
        }
      });
    }
  }

  protected @Nullable HostSpec getWriterHost(final BlueGreenRole role) {
    BlueGreenInterimStatus interimStatus = this.interimStatuses[role.getValue()];
    if (interimStatus == null) {
      return null;
    }

    return interimStatus.startTopology.stream()
        .filter(x -> x.getRole() == HostRole.WRITER)
        .findFirst()
        .orElse(null);
  }

  protected @Nullable List<HostSpec> getReaderHosts(final BlueGreenRole role) {
    BlueGreenInterimStatus interimStatus = this.interimStatuses[role.getValue()];
    if (interimStatus == null) {
      return null;
    }

    return interimStatus.startTopology.stream()
        .filter(x -> x.getRole() != HostRole.WRITER)
        .sorted(Comparator.comparing(HostSpec::getHost))
        .collect(Collectors.toList());
  }

  protected void updateSummaryStatus(BlueGreenRole role, BlueGreenInterimStatus interimStatus) {
    final BlueGreenInterimStatus source = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
    if (this.shouldStartBlueGrace()) {
      this.startBlueGrace(source, this.interimStatuses[BlueGreenRole.TARGET.getValue()]);
    } else if (this.blueConnectionsDropped && !this.resetSinceBlueGrace && this.dropBlueConnectionsGraceMs > 0
        && this.tracker != null && source != null) {
      this.tracker.addBlueGreenHosts(this.bgdId, source.getConnectionHosts());
    }
    // Start the switchover timer in every phase from PREPARATION onwards, not only in PREPARATION.
    // A context does not necessarily observe PREPARATION: a fast switchover can go from CREATED
    // straight to a later phase, and a context created mid-switchover (for example after a timeout
    // reset) can first read IN_PROGRESS, which suspends traffic. Without a running timer nothing would
    // end such a switchover if the status stops changing. The call is a no-op once the timer runs.
    if (this.latestStatusPhase.isActiveSwitchoverOrCompleted()) {
      this.startSwitchoverTimer();
    }

    switch (this.latestStatusPhase) {
      case NOT_CREATED:
        this.summaryStatus = new BlueGreenStatus(this.bgdId, BlueGreenPhase.NOT_CREATED);
        break;
      case CREATED:
        this.updateDnsFlags(role, interimStatus);
        this.summaryStatus = this.getStatusOfCreated();
        break;
      case PREPARATION:
        this.updateDnsFlags(role, interimStatus);
        this.summaryStatus = this.getStatusOfPreparation();
        break;
      case IN_PROGRESS:
        this.updateDnsFlags(role, interimStatus);
        this.summaryStatus = this.getStatusOfInProgress();
        this.resetMonitors(this.monitorResetOnInProgressCompleted, "- start");
        this.dropBlueConnections();
        break;
      case POST:
        this.updateDnsFlags(role, interimStatus);
        this.summaryStatus = this.getStatusOfPost();
        break;
      case COMPLETED:
        this.updateDnsFlags(role, interimStatus);
        this.summaryStatus = this.getStatusOfCompleted();
        break;
      default:
        throw new UnsupportedOperationException(Messages.get("bgd.unknownPhase",
            new Object[] {this.bgdId, this.latestStatusPhase}));
    }
  }

  protected void updateMonitors() {
    // summaryStatus is assigned a non-null value by updateSummaryStatus() before this runs; capture
    // into a local so the checker can prove non-null across the calls below.
    final BlueGreenStatus summary = this.summaryStatus;
    if (summary == null) {
      return;
    }

    // 'monitors' elements are nullable (reset to null on completion); filter(Objects::nonNull)
    // removes them at runtime, and the in-lambda guard makes that provable to the checker.
    switch (summary.getCurrentPhase()) {
      case NOT_CREATED:
        Arrays.stream(this.monitors).filter(Objects::nonNull).forEach(x -> {
          if (x == null) {
            return;
          }
          x.setIntervalRate(BlueGreenIntervalRate.BASELINE);
          x.setCollectIpAddresses(false);
          x.setCollectTopology(false);
          x.setUseIpAddress(false);
        });
        break;
      case CREATED:
        Arrays.stream(this.monitors).filter(Objects::nonNull).forEach(x -> {
          if (x == null) {
            return;
          }
          x.setIntervalRate(BlueGreenIntervalRate.INCREASED);
          x.setCollectIpAddresses(true);
          x.setCollectTopology(true);
          x.setUseIpAddress(false);
          if (this.rollback) {
            x.resetCollectedData();
          }
        });
        break;
      case PREPARATION:
      case IN_PROGRESS:
      case POST:
        Arrays.stream(this.monitors).filter(Objects::nonNull).forEach(x -> {
          if (x == null) {
            return;
          }
          x.setIntervalRate(BlueGreenIntervalRate.HIGH);
          x.setCollectIpAddresses(false);
          x.setCollectTopology(false);
          x.setUseIpAddress(true);
        });
        break;
      case COMPLETED:
        Arrays.stream(this.monitors).filter(Objects::nonNull).forEach(x -> {
          if (x == null) {
            return;
          }
          x.setIntervalRate(BlueGreenIntervalRate.BASELINE);
          x.setCollectIpAddresses(false);
          x.setCollectTopology(false);
          x.setUseIpAddress(false);
          x.resetCollectedData();
        });
        break;
      default:
        throw new UnsupportedOperationException(Messages.get("bgd.unknownPhase",
            new Object[] {this.bgdId, summary.getCurrentPhase()}));
    }
  }

  protected void updateDnsFlags(BlueGreenRole role, BlueGreenInterimStatus interimStatus) {
    if (role == BlueGreenRole.SOURCE && !this.blueDnsUpdateCompleted && interimStatus.allStartTopologyIpChanged) {
      LOGGER.finest(() -> Messages.get("bgd.blueDnsCompleted", new Object[] {this.bgdId}));
      this.blueDnsUpdateCompleted = true;
      this.storeBlueDnsUpdateTime();
    }

    if (role == BlueGreenRole.TARGET && !this.greenDnsRemoved && interimStatus.allStartTopologyEndpointsRemoved) {
      LOGGER.finest(() -> Messages.get("bgd.greenDnsRemoved", new Object[] {this.bgdId}));
      this.greenDnsRemoved = true;
      this.storeGreenDnsRemoveTime();
    }

    if (role == BlueGreenRole.TARGET && !this.greenTopologyChanged && interimStatus.allTopologyChanged) {
      LOGGER.finest(() -> Messages.get("bgd.greenTopologyChanged", new Object[] {this.bgdId}));
      this.greenTopologyChanged = true;
      this.storeGreenTopologyChangeTime();
      this.resetMonitors(this.monitorResetOnTopologyCompleted, "- green topology");
    }
  }

  protected void resetMonitors(final AtomicBoolean monitorResetCompleted, final String eventName) {
    if (monitorResetCompleted.compareAndSet(false, true)) {

      // summaryStatus is assigned a non-null value by updateSummaryStatus() before this runs.
      final BlueGreenStatus summary = this.summaryStatus;
      if (summary == null) {
        return;
      }
      final Set<String> blueEndpoints = summary.getRoleByHost().entrySet().stream()
          .filter(x -> x.getValue() == BlueGreenRole.SOURCE)
          .map(Entry::getKey)
          .collect(Collectors.toSet());

      // Notify all monitors to reset if needed.
      this.servicesContainer.getEventPublisher().publish(new MonitorResetEvent(this.clusterId, blueEndpoints));
      this.storeMonitorResetTime(eventName);
    }
  }

  protected void dropBlueConnections() {
    // Capture the field into a final local so its non-null narrowing survives into the lambda.
    final OpenedConnectionTracker trackerCopy = this.tracker;
    if (!this.dropBlueConnectionsSetting || trackerCopy == null) {
      return;
    }

    BlueGreenInterimStatus sourceInterimStatus = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
    if (sourceInterimStatus == null) {
      return;
    }

    if (this.dropBlueConnectionsGraceMs > 0) {
      if (!this.resetSinceBlueGrace) {
        trackerCopy.addBlueGreenHosts(this.bgdId, sourceInterimStatus.getConnectionHosts());
      }
      return;
    }
    if (this.blueConnectionsDropped || Utils.isNullOrEmpty(sourceInterimStatus.startTopology)) {
      return;
    }

    try {
      sourceInterimStatus.startTopology.forEach(trackerCopy::invalidateAllConnections);
      this.phaseTimeNano.putIfAbsent("Blue connections dropped",
          new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
    } catch (Exception ex) {
      LOGGER.log(Level.WARNING, ex,
          () -> Messages.get("bgd.failedDropBlueConnections", new Object[] {this.bgdId}));
    } finally {
      this.blueConnectionsDropped = true;
    }
  }

  private boolean shouldStartBlueGrace() {
    // Polling can skip IN_PROGRESS on a fast switchover and first observe POST or COMPLETED.
    return this.dropBlueConnectionsSetting && this.dropBlueConnectionsGraceMs > 0
        && (!this.blueConnectionsDropped || this.newBlueGraceCycle)
        && this.latestStatusPhase.getValue() >= BlueGreenPhase.IN_PROGRESS.getValue();
  }

  private void startBlueGrace(final @Nullable BlueGreenInterimStatus source,
      final @Nullable BlueGreenInterimStatus target) {
    final OpenedConnectionTracker trackerCopy = this.tracker;
    if (!this.dropBlueConnectionsSetting || trackerCopy == null) {
      return;
    }
    if (this.newBlueGraceCycle) {
      if (OpenedConnectionTracker.resetCompletedBlueGreenGrace(this.bgdId)) {
        this.blueConnectionsDropped = false;
        this.resetSinceBlueGrace = false;
      }
      // A phase reported while the previous cleanup is still active is not enough to identify a
      // different deployment. Do not let it rearm the old switchover after its deadline.
      this.newBlueGraceCycle = false;
    }
    final List<HostSpec> hosts = source == null ? Collections.emptyList() : source.getConnectionHosts();
    if (!this.blueConnectionsDropped) {
      // Freeze the target identities at detection. Subsequent endpoint renames may reuse a source name.
      final List<HostSpec> targetHosts = target != null && target.deploymentInstances != null
          && (target.blueGreenPhase == BlueGreenPhase.CREATED
          || target.blueGreenPhase == BlueGreenPhase.PREPARATION || target.blueGreenPhase == BlueGreenPhase.IN_PROGRESS)
          ? target.deploymentInstances : Collections.emptyList();
      trackerCopy.startBlueGreenGrace(this.bgdId, this.dropBlueConnectionsGraceMs, hosts, targetHosts);
      this.blueConnectionsDropped = true;
      this.resetSinceBlueGrace = false;
      this.newBlueGraceCycle = false;
      this.phaseTimeNano.putIfAbsent("Blue connection grace period started",
          new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
    } else if (!this.resetSinceBlueGrace) {
      trackerCopy.addBlueGreenHosts(this.bgdId, hosts);
    }
  }

  protected int getContextHash() {
    int result = this.getValueHash(1, String.valueOf(this.allGreenNodesChangedName.get()));
    result = this.getValueHash(result, String.valueOf(this.iamHostSuccessfulConnects.size()));
    return result;
  }

  protected int getValueHash(int currentHash, String val) {
    return currentHash * 31 + val.hashCode();
  }

  protected String getHostAndPort(String host, int port) {
    if (port > 0) {
      return String.format("%s:%d", host, port);
    }
    return host;
  }

  // New connect requests: go to blue or green nodes; default behaviour; no routing
  // Existing connections: default behaviour; no action
  // Execute JDBC calls: default behaviour; no action
  protected BlueGreenStatus getStatusOfCreated() {
    return new BlueGreenStatus(
        this.bgdId,
        BlueGreenPhase.CREATED,
        new ArrayList<>(),
        new ArrayList<>(),
        this.roleByHost,
        this.correspondingNodes);
  }

  /**
   * New connect requests to blue: route to corresponding IP address.
   * New connect requests to green: route to corresponding IP address
   * New connect requests with IP address: default behaviour; no routing
   * Existing connections: default behaviour; no action
   * Execute JDBC calls: default behaviour; no action
   *
   * @return Blue/Green status
   */
  protected BlueGreenStatus getStatusOfPreparation() {

    // We want to limit switchover duration to DEFAULT_POST_STATUS_DURATION_NANO.
    if (this.isSwitchoverTimerExpired()) {
      LOGGER.finest(() -> Messages.get("bgd.switchoverTimeout"));
      if (this.rollback) {
        return this.getStatusOfCreated();
      }
      return this.getStatusOfCompleted();
    }

    List<ConnectRouting> connectRouting = this.addSubstituteBlueWithIpAddressConnectRouting();

    return new BlueGreenStatus(
        this.bgdId,
        BlueGreenPhase.PREPARATION,
        connectRouting,
        new ArrayList<>(),
        this.roleByHost,
        this.correspondingNodes);
  }

  protected List<ConnectRouting> addSubstituteBlueWithIpAddressConnectRouting() {
    List<ConnectRouting> connectRouting = new ArrayList<>();
    for (Map.Entry<String, BlueGreenRole> entry : this.roleByHost.entrySet()) {
      String host = entry.getKey();
      BlueGreenRole role = entry.getValue();
      Pair<HostSpec, @Nullable HostSpec> nodePair = this.correspondingNodes.get(host);
      if (role != BlueGreenRole.SOURCE || nodePair == null) {
        continue;
      }

      HostSpec blueHostSpec = nodePair.getValue1();
      Optional<String> blueIp = this.hostIpAddresses.get(blueHostSpec.getHost());
      HostSpec blueIpHostSpec;
      if (blueIp == null || !blueIp.isPresent()) {
        blueIpHostSpec = blueHostSpec;
      } else {
        blueIpHostSpec = this.hostSpecBuilder.copyFrom(blueHostSpec).host(blueIp.get()).build();
      }

      connectRouting.add(new SubstituteConnectRouting(
          host,
          role,
          blueIpHostSpec,
          Collections.singletonList(blueHostSpec),
          null));

      BlueGreenInterimStatus interimStatus = this.interimStatuses[role.getValue()];
      if (interimStatus == null) {
        continue;
      }

      connectRouting.add(new SubstituteConnectRouting(
          this.getHostAndPort(host, interimStatus.port),
          role,
          blueIpHostSpec,
          Collections.singletonList(blueHostSpec),
          null));
    }

    return connectRouting;
  }

  /**
   * New connect requests to blue: suspend or route to corresponding IP address (depending on settings).
   * New connect requests to green: suspend
   * New connect requests with IP address: suspend
   * Existing connections: default behaviour; no action
   * Execute JDBC calls: suspend
   *
   * @return Blue/Green status
   */
  protected BlueGreenStatus getStatusOfInProgress() {

    // We want to limit switchover duration to DEFAULT_POST_STATUS_DURATION_NANO.
    if (this.isSwitchoverTimerExpired()) {
      LOGGER.finest(() -> Messages.get("bgd.switchoverTimeout"));
      if (this.rollback) {
        return this.getStatusOfCreated();
      }
      return this.getStatusOfCompleted();
    }

    // Every blue endpoint now resolves to a different IP address than it did when the switchover
    // started, which means the deployment has already repointed those endpoints at the new topology.
    // Holding traffic past this point protects nothing: a new connection to a blue endpoint would
    // reach the new instance anyway. Proceed as if the POST status had been reported, which releases
    // the suspended calls and routes blue endpoints to their corresponding nodes.
    //
    // This matters because reading a status after SWITCHOVER_IN_PROGRESS is not guaranteed. The
    // metadata on the old node stops being updated once it is detached from the deployment, and the
    // metadata on the new node is eventually removed, so some deployments never expose
    // SWITCHOVER_IN_POST_PROCESSING or SWITCHOVER_COMPLETED to a monitor. Without this check the only
    // remaining exit is the switchover timer, which holds all traffic for bgSwitchoverTimeoutMs even
    // though the database finished switching over seconds earlier.
    if (this.blueDnsUpdateCompleted && !this.rollback
        && BG_RELEASE_ON_BLUE_DNS_UPDATE.getBoolean(this.props)) {
      // Log once per switchover rather than on every status update; this runs on the monitoring path.
      if (this.releasedOnBlueDnsUpdate.compareAndSet(false, true)) {
        LOGGER.fine(() -> Messages.get("bgd.releaseTrafficOnBlueDnsUpdate", new Object[] {this.bgdId}));
        this.storeReleasedOnBlueDnsUpdateTime();
      }
      return this.getStatusOfPost();
    }

    List<ConnectRouting> connectRouting = new ArrayList<>();
    connectRouting.add(new SuspendConnectRouting(null, BlueGreenRole.SOURCE, this.bgdId));
    connectRouting.add(new SuspendConnectRouting(null, BlueGreenRole.TARGET, this.bgdId));

    // All connect calls with IP address that belongs to blue or green node should be suspended.
    this.hostIpAddresses.values().stream()
        .filter(Optional::isPresent)
        .map(Optional::get)
        .distinct()
        .forEach(ipAddress -> {

          BlueGreenInterimStatus interimStatus;

          // Try to confirm that the ipAddress belongs to one of the blue nodes
          interimStatus = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
          if (interimStatus != null) {
            if (interimStatus.startIpAddressesByHostMap.values().stream()
                .filter(x -> x.isPresent() && x.get().equals(ipAddress))
                .map(x -> true)
                .findFirst()
                .orElse(false)) {

              connectRouting.add(new SuspendConnectRouting(ipAddress, null, this.bgdId));
              connectRouting.add(new SuspendConnectRouting(
                  this.getHostAndPort(ipAddress, interimStatus.port),
                  null,
                  this.bgdId));

              return;
            }
          }

          // Try to confirm that the ipAddress belongs to one of the green nodes
          interimStatus = this.interimStatuses[BlueGreenRole.TARGET.getValue()];
          if (interimStatus != null) {
            if (interimStatus.startIpAddressesByHostMap.values().stream()
                .filter(x -> x.isPresent() && x.get().equals(ipAddress))
                .map(x -> true)
                .findFirst()
                .orElse(false)) {

              connectRouting.add(new SuspendConnectRouting(ipAddress, null, this.bgdId));
              connectRouting.add(new SuspendConnectRouting(
                  this.getHostAndPort(ipAddress, interimStatus.port),
                  null,
                  this.bgdId));

              return;
            }
          }
        });

    // All blue and green traffic should be on hold.
    List<ExecuteRouting> executeRouting = new ArrayList<>();
    executeRouting.add(new SuspendExecuteRouting(null, BlueGreenRole.SOURCE, this.bgdId));
    executeRouting.add(new SuspendExecuteRouting(null, BlueGreenRole.TARGET, this.bgdId));

    // All traffic through connections with IP addresses that belong to blue or green nodes should be on hold.
    this.hostIpAddresses.values().stream()
        .filter(Optional::isPresent)
        .map(Optional::get)
        .distinct()
        .forEach(ipAddress -> {

          // Try to confirm that the ipAddress belongs to one of the blue nodes
          BlueGreenInterimStatus interimStatus = this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
          if (interimStatus != null) {
            if (interimStatus.startIpAddressesByHostMap.values().stream()
                .filter(x -> x.isPresent() && x.get().equals(ipAddress))
                .map(x -> true)
                .findFirst()
                .orElse(false)) {

              executeRouting.add(new SuspendExecuteRouting(ipAddress, null, this.bgdId));
              executeRouting.add(new SuspendExecuteRouting(
                  this.getHostAndPort(ipAddress, interimStatus.port),
                  null,
                  this.bgdId));

              return;
            }
          }

          // Try to confirm that the ipAddress belongs to one of the green nodes
          interimStatus = this.interimStatuses[BlueGreenRole.TARGET.getValue()];
          if (interimStatus != null) {
            if (interimStatus.startIpAddressesByHostMap.values().stream()
                .filter(x -> x.isPresent() && x.get().equals(ipAddress))
                .map(x -> true)
                .findFirst()
                .orElse(false)) {

              executeRouting.add(new SuspendExecuteRouting(ipAddress, null, this.bgdId));
              executeRouting.add(new SuspendExecuteRouting(
                  this.getHostAndPort(ipAddress, interimStatus.port),
                  null,
                  this.bgdId));

              return;
            }
          }

          executeRouting.add(new SuspendExecuteRouting(ipAddress, null, this.bgdId));
        });

    return new BlueGreenStatus(
        this.bgdId,
        BlueGreenPhase.IN_PROGRESS,
        connectRouting,
        executeRouting,
        this.roleByHost,
        this.correspondingNodes);
  }

  protected BlueGreenStatus getStatusOfPost() {

    // We want to limit switchover duration to DEFAULT_POST_STATUS_DURATION_NANO.
    if (this.isSwitchoverTimerExpired()) {
      LOGGER.finest(() -> Messages.get("bgd.switchoverTimeout"));
      if (this.rollback) {
        return this.getStatusOfCreated();
      }
      return this.getStatusOfCompleted();
    }

    List<ConnectRouting> connectRouting = new ArrayList<>();
    List<ExecuteRouting> executeRouting = new ArrayList<>();
    this.createPostRouting(connectRouting);

    return new BlueGreenStatus(
        this.bgdId,
        BlueGreenPhase.POST,
        connectRouting,
        executeRouting,
        this.roleByHost,
        this.correspondingNodes);
  }

  protected void createPostRouting(List<ConnectRouting> connectRouting) {

    if (!this.blueDnsUpdateCompleted || !this.allGreenNodesChangedName.get()) {
      // New connect calls to blue nodes should be routed to green nodes.
      this.roleByHost.entrySet().stream()
          .filter(x -> x.getValue() == BlueGreenRole.SOURCE)
          .filter(x -> this.correspondingNodes.containsKey(x.getKey()))
          .forEach(x -> {
            final String blueHost = x.getKey();
            final boolean isBlueHostInstance = rdsUtils.isRdsInstance(blueHost);

            Pair<HostSpec, @Nullable HostSpec> nodePair = this.correspondingNodes.get(x.getKey());
            HostSpec blueHostSpec = nodePair == null ? null : nodePair.getValue1();
            HostSpec greenHostSpec = nodePair == null ? null : nodePair.getValue2();

            if (greenHostSpec == null) {

              // A corresponding host is not found. We need to suspend this call.
              connectRouting.add(new SuspendUntilCorrespondingNodeFoundConnectRouting(
                  blueHost,
                  x.getValue(),
                  this.bgdId));

              BlueGreenInterimStatus interimStatus = this.interimStatuses[x.getValue().getValue()];
              if (interimStatus != null) {
                connectRouting.add(new SuspendUntilCorrespondingNodeFoundConnectRouting(
                    this.getHostAndPort(blueHost, interimStatus.port),
                    x.getValue(),
                    this.bgdId));
              }
            } else {
              final String greenHost = greenHostSpec.getHost();
              Optional<String> greenIp = this.hostIpAddresses.get(greenHostSpec.getHost());
              HostSpec greenHostSpecWithIp = greenIp == null || !greenIp.isPresent()
                  ? greenHostSpec
                  : this.hostSpecBuilder.copyFrom(greenHostSpec).host(greenIp.get()).build();

              // Check whether green host is already been connected with blue (no-prefixes) IAM host name.
              List<HostSpec> iamHosts;
              HostSpec iamBlueHost = this.hostSpecBuilder.copyFrom(greenHostSpec)
                  .host(this.rdsUtils.removeGreenInstancePrefix(greenHost))
                  .build();
              if (this.isAlreadySuccessfullyConnected(greenHost, iamBlueHost.getHost())) {
                // Green node has already changed its name, and it's not a new blue node (no prefixes).
                iamHosts = Collections.singletonList(iamBlueHost);
              } else {
                // Green node isn't yet changed its name, so we need to try both possible IAM host options.
                iamHosts = Arrays.asList(greenHostSpec, iamBlueHost);
              }

              connectRouting.add(new SubstituteConnectRouting(
                  blueHost,
                  x.getValue(),
                  greenHostSpecWithIp,
                  iamHosts,
                  isBlueHostInstance ? (iamHost) -> this.registerIamHost(greenHost, iamHost) : null));

              BlueGreenInterimStatus interimStatus = this.interimStatuses[x.getValue().getValue()];
              if (interimStatus != null) {
                connectRouting.add(new SubstituteConnectRouting(
                    this.getHostAndPort(blueHost, interimStatus.port),
                    x.getValue(),
                    greenHostSpecWithIp,
                    iamHosts,
                    isBlueHostInstance ? (iamHost) -> this.registerIamHost(greenHost, iamHost) : null));
              }
            }
          });
    }

    if (!this.greenTopologyChanged) {
      // Green topology is not yet updated so different plugins may be misled and try to connect to green endpoint.
      // Reroute green endpoints to IP addresses
      this.roleByHost.entrySet().stream()
          .filter(x -> x.getValue() == BlueGreenRole.TARGET)
          .forEach(x -> {
            final String greenHost = x.getKey();
            final boolean isGreenHostInstance = rdsUtils.isRdsInstance(greenHost);
            final String blueHost = rdsUtils.removeGreenInstancePrefix(greenHost);
            BlueGreenInterimStatus interimStatus = this.interimStatuses[x.getValue().getValue()];

            HostSpec blueHostSpec = interimStatus == null
                ? this.hostSpecBuilder.host(blueHost).build()
                : this.hostSpecBuilder.host(blueHost).port(interimStatus.port).build();
            HostSpec greenHostSpec = interimStatus == null
                ? this.hostSpecBuilder.host(greenHost).build()
                : this.hostSpecBuilder.host(greenHost).port(interimStatus.port).build();

            Optional<String> greenIp = this.hostIpAddresses.get(greenHost);
            HostSpec greenHostSpecWithIp = greenIp == null || !greenIp.isPresent()
                ? this.hostSpecBuilder.host(greenHost).build()
                : (interimStatus == null
                    ? this.hostSpecBuilder.host(greenIp.get()).build()
                    : this.hostSpecBuilder.host(greenIp.get()).port(interimStatus.port).build());

            // Check if the green host has connected to the blue (no-prefixes) IAM host name.
            List<HostSpec> iamHosts;
            if (this.isAlreadySuccessfullyConnected(greenHost, blueHost)) {
              // Green node has already changed its name, and it's a new blue node (no prefixes).
              iamHosts = Collections.singletonList(blueHostSpec);
            } else {
              // Green node has not changed its name, so we need to try both possible IAM host options.
              iamHosts = Arrays.asList(greenHostSpec, blueHostSpec);
            }

            connectRouting.add(new SubstituteConnectRouting(
                greenHost,
                x.getValue(),
                greenHostSpecWithIp,
                iamHosts,
                isGreenHostInstance ? (iamHost) -> this.registerIamHost(greenHost, iamHost) : null));

            if (interimStatus != null) {
              connectRouting.add(new SubstituteConnectRouting(
                  this.getHostAndPort(greenHost, interimStatus.port),
                  x.getValue(),
                  greenHostSpecWithIp,
                  iamHosts,
                  isGreenHostInstance ? (iamHost) -> this.registerIamHost(greenHost, iamHost) : null));
            }
          });

    } else if (!this.greenDnsRemoved) {
      // Green topology has already changed.
      // New connect calls to green endpoints should be rejected.
      connectRouting.add(new RejectConnectRouting(null, BlueGreenRole.TARGET));
    }
  }

  protected BlueGreenStatus getStatusOfCompleted() {

    // We want to limit switchover duration to DEFAULT_POST_STATUS_DURATION_NANO.
    if (this.isSwitchoverTimerExpired()) {
      LOGGER.finest(() -> Messages.get("bgd.switchoverTimeout"));
      if (this.rollback) {
        return this.getStatusOfCreated();
      }

      return new BlueGreenStatus(
          this.bgdId,
          BlueGreenPhase.COMPLETED,
          new ArrayList<>(),
          new ArrayList<>(),
          this.roleByHost,
          this.correspondingNodes);
    }

    // BGD reports that it's completed but DNS hasn't yet updated completely.
    // Pretend that status isn't (yet) completed.
    if (!this.blueDnsUpdateCompleted || !this.greenDnsRemoved) {
      return this.getStatusOfPost();
    }

    return new BlueGreenStatus(
        this.bgdId,
        BlueGreenPhase.COMPLETED,
        new ArrayList<>(),
        new ArrayList<>(),
        this.roleByHost,
        new HashMap<>());
  }

  protected void registerIamHost(String connectHost, String iamHost) {

    boolean differentNodeNames = connectHost != null && !connectHost.equals(iamHost);
    if (differentNodeNames) {
      if (!isAlreadySuccessfullyConnected(connectHost, iamHost)) {
        this.greenNodeChangeNameTimes.computeIfAbsent(connectHost, (key) -> Instant.now());
        LOGGER.finest(() -> Messages.get("bgd.greenNodeChangedName", new Object[] {connectHost, iamHost}));
      }
    }

    this.iamHostSuccessfulConnects.computeIfAbsent(connectHost, (key) -> ConcurrentHashMap.newKeySet())
        .add(iamHost);

    if (differentNodeNames) {

      // Check all IAM host changed their names
      boolean allHostChangedNames = this.iamHostSuccessfulConnects.entrySet().stream()
          .filter(x -> !x.getValue().isEmpty())
          .allMatch(x -> x.getValue().stream().anyMatch(y -> !x.getKey().equals(y)));

      if (allHostChangedNames && !this.allGreenNodesChangedName.get()) {
        LOGGER.finest(() -> "allGreenNodesChangedName: true");
        this.allGreenNodesChangedName.set(true);
        this.storeGreenNodeChangeNameTime();
      }
    }
  }

  protected boolean isAlreadySuccessfullyConnected(String connectHost, String iamHost) {
    return this.iamHostSuccessfulConnects.computeIfAbsent(connectHost, (key) -> ConcurrentHashMap.newKeySet())
        .contains(iamHost);
  }

  /**
   * For testing purposes.
   *
   * @return current time in nanoseconds
   */
  protected long getNanoTime() {
    return System.nanoTime();
  }

  protected void storePhaseTime(BlueGreenPhase phase) {
    if (phase == null) {
      return;
    }
    this.phaseTimeNano.putIfAbsent(
        phase.name() + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), phase));
  }

  protected void storeBlueDnsUpdateTime() {
    this.phaseTimeNano.putIfAbsent(
        "Blue DNS updated" + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void storeReleasedOnBlueDnsUpdateTime() {
    this.phaseTimeNano.putIfAbsent(
        "Traffic released on blue DNS update",
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void storeGreenDnsRemoveTime() {
    this.phaseTimeNano.putIfAbsent(
        "Green DNS removed" + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void storeGreenNodeChangeNameTime() {
    this.phaseTimeNano.putIfAbsent(
        "Green node certificates changed" + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void storeGreenTopologyChangeTime() {
    this.phaseTimeNano.putIfAbsent(
        "Green topology changed" + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void storeMonitorResetTime(final String eventName) {
    this.phaseTimeNano.putIfAbsent(
        "Monitors reset " + eventName + (this.rollback ? " (rollback)" : ""),
        new PhaseTimeInfo(Instant.now(), this.getNanoTime(), null));
  }

  protected void logSwitchoverFinalSummary() {
    // summaryStatus is assigned a non-null value by updateSummaryStatus() before this runs; a null
    // value yields switchoverCompleted=false, matching the prior no-op-on-absent-status behavior.
    final BlueGreenStatus summary = this.summaryStatus;
    final boolean switchoverCompleted = summary != null
        && ((!this.rollback && summary.getCurrentPhase() == BlueGreenPhase.COMPLETED)
        || (this.rollback && summary.getCurrentPhase() == BlueGreenPhase.CREATED));

    final boolean hasActiveSwitchoverPhases = this.phaseTimeNano.entrySet().stream()
        .anyMatch(x -> x.getValue().phase != null && x.getValue().phase.isActiveSwitchoverOrCompleted());

    if (!switchoverCompleted || !hasActiveSwitchoverPhases) {
      return;
    }

    final int eventNameLeftPadChars = 5;
    final int eventNameDefaultFieldSize = 31;
    final int maxEventNameLength = this.phaseTimeNano.keySet().stream()
        .map(x -> x.length() + eventNameLeftPadChars)
        .max(Comparator.comparingInt(x -> x))
        .orElse(eventNameDefaultFieldSize);

    // For rollback, try to find the original PREPARATION phase first (without rollback suffix),
    // then fall back to the rollback-suffixed version if not found.
    BlueGreenPhase timeZeroPhase = this.rollback ? BlueGreenPhase.PREPARATION : BlueGreenPhase.IN_PROGRESS;
    final PhaseTimeInfo timeZero;
    if (this.rollback) {
      // Try original phase key first (switchover started before rollback was detected)
      PhaseTimeInfo originalPhaseTime = this.phaseTimeNano.get(timeZeroPhase.name());
      if (originalPhaseTime != null) {
        timeZero = originalPhaseTime;
      } else {
        // Fall back to rollback-suffixed key
        timeZero = this.phaseTimeNano.get(timeZeroPhase.name() + " (rollback)");
      }
    } else {
      timeZero = this.phaseTimeNano.get(timeZeroPhase.name());
    }

    String divider = "---------------------------------------------------"
        + new String(new char[maxEventNameLength]).replace('\0', '-')
        + "\n";

    String statusLabel = this.rollback ? "ROLLED BACK" : "COMPLETED";
    String logMessage =
        String.format("[bgdId: '%s'] Blue/Green Deployment Switchover %s", this.bgdId, statusLabel)
        + "\n" + divider
        + String.format("%-28s %21s %" + maxEventNameLength + "s\n",
        "timestamp",
        "time offset (ms)",
        "event")
        + divider
        + this.phaseTimeNano.entrySet().stream()
        .sorted(Comparator.comparing(y -> y.getValue().timestampNano))
        .map(x -> String.format("%28s %18s ms %" + maxEventNameLength + "s",
            x.getValue().timestamp,
            timeZero == null ? "" : TimeUnit.NANOSECONDS.toMillis(x.getValue().timestampNano - timeZero.timestampNano),
            x.getKey()))
        .collect(Collectors.joining("\n"))
        + "\n" + divider;
    LOGGER.info(logMessage);
  }

  protected void resetContextWhenCompleted() {
    // summaryStatus is assigned a non-null value by updateSummaryStatus() before this runs; a null
    // value yields switchoverCompleted=false, matching the prior no-op-on-absent-status behavior.
    final BlueGreenStatus summary = this.summaryStatus;
    final boolean switchoverCompleted = summary != null
        && ((!this.rollback && summary.getCurrentPhase() == BlueGreenPhase.COMPLETED)
        || (this.rollback && summary.getCurrentPhase() == BlueGreenPhase.CREATED));

    final boolean hasActiveSwitchoverPhases = this.phaseTimeNano.entrySet().stream()
        .anyMatch(x -> x.getValue().phase != null && x.getValue().phase.isActiveSwitchoverOrCompleted());

    if (switchoverCompleted && hasActiveSwitchoverPhases) {
      this.resetContext();
    }
  }

  /**
   * Detects that the Blue/Green Deployment this provider has been monitoring no longer exists, and
   * discards the monitoring context so that a newly created deployment is picked up without
   * restarting the application.
   *
   * <p>The signal comes from the SOURCE monitor rather than the TARGET monitor. When a deployment is
   * deleted the green environment goes away, so the TARGET monitor can no longer connect at all and
   * keeps reporting the last phase it managed to read. Only the SOURCE monitor, which stays
   * connected to the surviving blue environment, observes the status information disappearing.
   *
   * <p>A grace period is applied because an empty status result can be transient. It is measured as
   * elapsed time rather than as a number of observations on purpose: {@link #prepareStatus} skips
   * everything when the interim status hash is unchanged, and a deleted deployment produces an
   * identical status on every subsequent tick, so a counter of consecutive observations would never
   * advance past one.
   */
  protected void checkDeploymentRemoved() {
    // Absent status information is only an unambiguous signal while the deployment is sitting idle in
    // CREATED. Every other phase has a legitimate reason to report nothing:
    //
    //  - NOT_CREATED: nothing has been discovered yet, so there is nothing to reset.
    //  - PREPARATION / IN_PROGRESS / POST: collectStatus() filters out endpoints of the separated
    //    old1 cluster, so once the old blue cluster is renamed the source monitor reads an empty
    //    result as a normal part of the switchover. Resetting then discards the blue to green
    //    routing mid-switchover, which sends new connections to the old blue cluster. A switchover
    //    that stalls is covered by bgSwitchoverTimeoutMs instead.
    //  - COMPLETED: the status information is expected to be gone, and resetContextWhenCompleted()
    //    already owns that path; reacting here would replace the switchover summary with a deletion.
    if (this.latestStatusPhase != BlueGreenPhase.CREATED) {
      this.deploymentAbsent = false;
      this.deploymentAbsentSinceNano = 0;
      return;
    }

    final BlueGreenRole absentRole = this.getRoleReportingDeploymentAbsent();
    if (absentRole == null) {
      this.deploymentAbsent = false;
      this.deploymentAbsentSinceNano = 0;
      return;
    }

    final long now = this.getNanoTime();

    if (!this.deploymentAbsent) {
      this.deploymentAbsent = true;
      this.deploymentAbsentSinceNano = now;
      final long graceMs = TimeUnit.NANOSECONDS.toMillis(this.deploymentRemovedGraceNano);
      LOGGER.fine(() -> Messages.get("bgd.deploymentAbsent",
          new Object[] {this.bgdId, absentRole, graceMs}));
      return;
    }

    if (now - this.deploymentAbsentSinceNano < this.deploymentRemovedGraceNano) {
      return;
    }

    // Read before resetContext() clears it, so the message reports the phase we are leaving.
    final BlueGreenPhase phaseBeforeReset = this.latestStatusPhase;
    LOGGER.info(() -> Messages.get("bgd.deploymentRemoved",
        new Object[] {this.bgdId, absentRole, phaseBeforeReset}));

    // resetContext() puts latestStatusPhase back to NOT_CREATED and drops both interim statuses, so
    // the guards above make this a one-shot: the replacement monitors start from scratch and this
    // stays inert until another deployment has been discovered and then removed.
    this.resetContext();
  }

  /**
   * Returns the role whose monitor reports that the deployment is gone, or null while at least one
   * monitor still sees it. The caller has already established that the deployment is in CREATED.
   *
   * @return the role reporting the deployment as absent, or null if no monitor reports it absent.
   */
  protected @Nullable BlueGreenRole getRoleReportingDeploymentAbsent() {
    // The source monitor stays connected to the surviving blue environment, so it is the one that
    // observes the status information disappearing when a deployment is deleted.
    if (this.reportsDeploymentAbsent(BlueGreenRole.SOURCE)) {
      return BlueGreenRole.SOURCE;
    }

    // The target monitor can be the one to notice instead. A deleted deployment does not necessarily
    // make the green endpoint unreachable: the green instance may still be running, or its name may
    // still resolve, in which case the monitor keeps connecting successfully but the node it reaches
    // is no longer part of any deployment and reports no status for its role.
    //
    // This additionally requires that the green environment has confirmed its membership of this
    // deployment at least once. RDS provisions the deployment metadata asynchronously and not
    // necessarily on both environments at the same time, so a green node that has never reported a
    // status is most likely still waiting for its metadata. Treating that as a deletion would reset
    // the context, rediscover the same green node, find it still silent, and reset again on a loop.
    if (this.targetDeploymentSeen && this.reportsDeploymentAbsent(BlueGreenRole.TARGET)) {
      return BlueGreenRole.TARGET;
    }

    return null;
  }

  /**
   * Whether the given monitor currently reports that there is no deployment. A deployment that is
   * gone reports either no rows at all, which the monitor surfaces as a null phase, or an error that
   * the monitor maps to NOT_CREATED. Both mean the same thing here.
   *
   * @param role the role whose latest reported status should be examined.
   * @return true if that monitor has reported a status and it indicates no deployment.
   */
  protected boolean reportsDeploymentAbsent(final BlueGreenRole role) {
    final BlueGreenInterimStatus status = this.interimStatuses[role.getValue()];
    return status != null
        && (status.blueGreenPhase == null || status.blueGreenPhase == BlueGreenPhase.NOT_CREATED);
  }

  /**
   * Reports a green environment that the driver cannot reach. This is a switchover blocker rather
   * than a transient warning: without a monitoring connection to green the plugin never builds the
   * blue to green corresponding node map, so a switchover would have nothing to route traffic to.
   *
   * <p>The condition is otherwise only visible at FINEST, as a "Opening monitoring connection" line
   * repeating at the panic-mode interval with no matching "Opened" line.
   */
  protected void checkGreenReachability() {
    final BlueGreenInterimStatus targetStatus = this.interimStatuses[BlueGreenRole.TARGET.getValue()];

    if (targetStatus == null || !targetStatus.endpointUnreachable) {
      this.greenUnreachableLogged.set(false);
      return;
    }

    if (this.greenUnreachableLogged.compareAndSet(false, true)) {
      LOGGER.warning(() -> Messages.get("bgd.greenNotReadyForSwitchover", new Object[] {this.bgdId}));

      // Re-arm the readiness event so that regaining reachability is logged too. While the green
      // environment is unreachable logGreenTopologyRecognized() evaluates readiness as false, so
      // this cannot immediately re-emit a "recognized" block.
      this.greenTopologyRecognizedLogged.set(false);
    }
  }

  /**
   * Discards all state collected for the current deployment, stops the monitors, and starts fresh
   * ones. The replacement monitors begin from the host the application is connected to and
   * rediscover the deployment from scratch, which is what allows a new green endpoint to be found.
   */
  protected void resetContext() {
    LOGGER.finest(() -> Messages.get("bgd.resetContext"));
    final BlueGreenStatusMonitor sourceMonitor = this.monitors[BlueGreenRole.SOURCE.getValue()];
    this.monitors[BlueGreenRole.SOURCE.getValue()] = null;
    if (sourceMonitor != null) {
      sourceMonitor.setStop(true);
    }
    final BlueGreenStatusMonitor targetMonitor = this.monitors[BlueGreenRole.TARGET.getValue()];
    this.monitors[BlueGreenRole.TARGET.getValue()] = null;
    if (targetMonitor != null) {
      targetMonitor.setStop(true);
    }

    this.rollback = false;
    this.summaryStatus = null;
    this.latestStatusPhase = BlueGreenPhase.NOT_CREATED;
    this.phaseTimeNano.clear();
    this.blueDnsUpdateCompleted = false;
    this.releasedOnBlueDnsUpdate.set(false);
    this.greenDnsRemoved = false;
    this.greenTopologyChanged = false;
    this.allGreenNodesChangedName.set(false);
    this.postStatusEndTimeNano = 0;
    this.deploymentAbsent = false;
    this.deploymentAbsentSinceNano = 0;
    this.interimStatusHashes = new int[]{0, 0};
    this.lastContextHash = 0;
    this.interimStatuses = new BlueGreenInterimStatus[]{null, null};
    this.hostIpAddresses.clear();
    this.correspondingNodes.clear();
    this.roleByHost.clear();
    this.iamHostSuccessfulConnects.clear();
    this.greenNodeChangeNameTimes.clear();
    this.monitorResetOnInProgressCompleted.set(false);
    this.monitorResetOnTopologyCompleted.set(false);
    this.greenTopologyRecognizedLogged.set(false);
    this.greenUnreachableLogged.set(false);
    this.targetDeploymentSeen = false;
    if (this.dropBlueConnectionsGraceMs == 0) {
      this.blueConnectionsDropped = false;
    } else if (this.dropBlueConnectionsSetting) {
      this.resetSinceBlueGrace = true;
      OpenedConnectionTracker.blueGreenMonitoringReset(this.bgdId);
    }

    this.initMonitoring();
  }

  protected void startSwitchoverTimer() {
    if (this.postStatusEndTimeNano == 0) {
      this.postStatusEndTimeNano = this.getNanoTime() + this.switchoverTimeoutNano;
    }
  }

  protected boolean isSwitchoverTimerExpired() {
    return this.postStatusEndTimeNano > 0 && this.postStatusEndTimeNano < this.getNanoTime();
  }

  /**
   * Checks if the switchover timer has expired while the plugin is still in an active switchover
   * phase (PREPARATION, IN_PROGRESS or POST), or in COMPLETED while still waiting for the DNS
   * updates. If expired, forces a transition to COMPLETED (or CREATED on rollback), updates the
   * status cache and resets the context, exactly as the change path in {@link #prepareStatus} does.
   * This ensures the plugin does not remain stuck indefinitely when the monitor cannot detect the
   * phase change from RDS, including when the status stops changing altogether.
   */
  protected void checkSwitchoverTimerExpiry() {
    if (!this.isSwitchoverTimerExpired()) {
      return;
    }

    if (!this.latestStatusPhase.isActiveSwitchoverOrCompleted()) {
      return;
    }

    LOGGER.warning(() -> Messages.get("bgd.switchoverTimeout"));

    if (this.rollback) {
      this.summaryStatus = this.getStatusOfCreated();
    } else {
      this.summaryStatus = this.getStatusOfCompleted();
    }

    this.retryRoutingUpdate = this.dropBlueConnectionsSetting && this.dropBlueConnectionsGraceMs > 0;
    this.updateMonitors();
    this.updateStatusCache();
    this.retryRoutingUpdate = false;
    this.logCurrentContext();

    // Without this the forced status is only applied, and the timeout warning repeats on every
    // unchanged tick, until some later status change reaches resetContextWhenCompleted().
    this.logSwitchoverFinalSummary();
    this.resetContextWhenCompleted();
  }

  protected void logCurrentContext() {
    // Capture into a local so the null-guard narrowing survives the getCurrentPhase() calls below.
    final BlueGreenStatus summary = this.summaryStatus;
    if (!LOGGER.isLoggable(Level.FINEST)) {
      // We can skip this log message if FINEST level is in effect
      // and more detailed message is going to be printed few lines below.
      //noinspection ConstantValue
      LOGGER.fine(() -> String.format("[bgdId: '%s'] BG status: %s",
          this.bgdId,
          summary == null || summary.getCurrentPhase() == null
              ? "<null>"
              : summary.getCurrentPhase()));
    }

    LOGGER.finest(() -> String.format("[bgdId: '%s'] Summary status:\n%s",
        this.bgdId,
        summary == null ? "<null>" : summary.toString()));

    LOGGER.finest(() -> "Corresponding nodes:\n"
        + this.correspondingNodes.entrySet().stream()
        .map(x -> {
          final HostSpec green = x.getValue().getValue2();
          return String.format("   %s -> %s",
              x.getKey(),
              green == null ? "<null>" : green.getHostAndPort());
        })
        .collect(Collectors.joining("\n")));

    LOGGER.finest(() -> "Phase times:\n"
        + this.phaseTimeNano.entrySet().stream()
        .map(x -> String.format("   %s -> %s",
            x.getKey(),
            x.getValue().timestamp))
        .collect(Collectors.joining("\n")));

    LOGGER.finest(() -> "Green node certificate change times:\n"
        + this.greenNodeChangeNameTimes.entrySet().stream()
        .map(x -> String.format("   %s -> %s",
            x.getKey(),
            x.getValue()))
        .collect(Collectors.joining("\n")));

    LOGGER.finest(() -> String.format("\n"
        + "   latestStatusPhase: %s\n"
        + "   blueDnsUpdateCompleted: %s\n"
        + "   greenDnsRemoved: %s\n"
        + "   greenNodeChangedName: %s\n"
        + "   greenTopologyChanged: %s",
        this.latestStatusPhase,
        this.blueDnsUpdateCompleted,
        this.greenDnsRemoved,
        this.allGreenNodesChangedName.get(),
        this.greenTopologyChanged));
  }

  /**
   * Emits a concise, operationally useful readiness event once the plugin has recognized the
   * target green topology for the configured {@code bgdId}. Readiness means both the source and
   * target interim statuses are available and the blue-to-green corresponding node map has been
   * populated. The event is logged at most once per deployment cycle (reset by
   * {@link #resetContext()}) so operators can confirm per-instance readiness before
   * initiating a manual switchover, without producing hot-path log spam.
   */
  protected void logGreenTopologyRecognized() {
    if (!LOGGER.isLoggable(Level.INFO)) {
      // The readiness event is only ever emitted at INFO. Skip the readiness computation, the
      // corresponding-node mapping build, and the once-per-cycle flag entirely when INFO is off.
      return;
    }

    final @Nullable BlueGreenInterimStatus sourceInterimStatus =
        this.interimStatuses[BlueGreenRole.SOURCE.getValue()];
    final @Nullable BlueGreenInterimStatus targetInterimStatus =
        this.interimStatuses[BlueGreenRole.TARGET.getValue()];

    if (sourceInterimStatus == null || targetInterimStatus == null) {
      // Not ready: a missing interim status previously made 'ready' false, which short-circuited
      // before the once-per-cycle flag was set, so returning here keeps the same behavior.
      return;
    }

    // Readiness requires that both the source and target monitors have collected their topology
    // and host names, and that the blue-to-green corresponding node map has been built. Checking
    // only correspondingNodes is not enough: that map can be partially populated from host names
    // alone (see updateCorrespondingNodes()) before the target monitor has fetched its topology.
    // The collected data alone is not enough to call the deployment ready, because the monitors keep
    // reporting the last topology they managed to read. Two further conditions are required, or a
    // green environment that has gone away would still be reported as ready for switchover: it has
    // to be reachable, and it has to still report itself as part of this deployment. The second
    // covers a green instance that is up and answering but has been detached from the deployment, in
    // which case the corresponding node map points at a node no switchover will ever use.
    final boolean ready = !Utils.isNullOrEmpty(sourceInterimStatus.startTopology)
        && !Utils.isNullOrEmpty(targetInterimStatus.startTopology)
        && !Utils.isNullOrEmpty(sourceInterimStatus.hostNames)
        && !Utils.isNullOrEmpty(targetInterimStatus.hostNames)
        && !targetInterimStatus.endpointUnreachable
        && !this.reportsDeploymentAbsent(BlueGreenRole.SOURCE)
        && !this.reportsDeploymentAbsent(BlueGreenRole.TARGET)
        && !this.correspondingNodes.isEmpty();

    if (!ready || !this.greenTopologyRecognizedLogged.compareAndSet(false, true)) {
      // Either the target green topology is not recognized yet, or the readiness event has
      // already been logged for the current deployment cycle.
      return;
    }

    final int sourceHostCount = Utils.isNullOrEmpty(sourceInterimStatus.hostNames)
        ? 0 : sourceInterimStatus.hostNames.size();
    final int targetHostCount = Utils.isNullOrEmpty(targetInterimStatus.hostNames)
        ? 0 : targetInterimStatus.hostNames.size();
    final long correspondingNodeCount = this.correspondingNodes.values().stream()
        .filter(x -> x.getValue2() != null)
        .count();

    // Collect the blue-node -> green-node pairs, sorted by blue host for stable, grep-friendly
    // output. Each pair is [blue node, green node].
    final List<String[]> mappingPairs = this.correspondingNodes.entrySet().stream()
        .sorted(Entry.comparingByKey())
        .map(x -> {
          final HostSpec green = x.getValue().getValue2();
          return new String[] {x.getKey(), green == null ? "<null>" : green.getHostAndPort()};
        })
        .collect(Collectors.toList());

    // Collect the node -> IP address pairs, sorted by host for stable output.
    final List<String[]> ipMapPairs = this.hostIpAddresses.entrySet().stream()
        .sorted(Entry.comparingByKey())
        .map(x -> new String[] {
            x.getKey(),
            x.getValue() == null ? "<null>" : x.getValue().orElse("<null>")})
        .collect(Collectors.toList());

    // Render each table as two aligned columns; pad the left column to its widest value.
    final List<String> mappingRows = formatTwoColumnRows(mappingPairs);
    final List<String> ipMapRows = formatTwoColumnRows(ipMapPairs);

    final String title = Messages.get("bgd.greenTopologyRecognized.title", new Object[] {this.bgdId});

    // Render the summary as label -> value rows using the same two-column alignment as the tables.
    // These are structural field identifiers (not localizable prose), so they are kept inline
    // rather than in the resource bundle.
    final List<String> summaryRows = formatTwoColumnRows(Arrays.asList(
        new String[] {"phase", String.valueOf(this.latestStatusPhase)},
        new String[] {"sourceHosts", String.valueOf(sourceHostCount)},
        new String[] {"targetHosts", String.valueOf(targetHostCount)},
        new String[] {"correspondingNodes", String.valueOf(correspondingNodeCount)},
        new String[] {"ready", String.valueOf(ready)}));

    // Size the divider to the widest line so the block lines up like the switchover summary.
    final int minDividerLength = 60;
    int maxLineLength = minDividerLength;
    for (String row : summaryRows) {
      maxLineLength = Math.max(maxLineLength, row.length());
    }
    for (String row : mappingRows) {
      maxLineLength = Math.max(maxLineLength, row.length());
    }
    for (String row : ipMapRows) {
      maxLineLength = Math.max(maxLineLength, row.length());
    }
    final String divider = new String(new char[maxLineLength]).replace('\0', '-');

    final String logMessage = title + "\n"
        + divider + "\n"
        + String.join("\n", summaryRows) + "\n"
        + divider + "\n"
        + String.join("\n", mappingRows) + "\n"
        + divider + "\n"
        + String.join("\n", ipMapRows) + "\n"
        + divider;

    LOGGER.info(logMessage);
  }

  /**
   * Formats a list of two-element rows into aligned, indented columns. The left column is padded
   * to the width of its widest value so the right column starts at the same offset on every row.
   *
   * @param rows the rows to format, each as a {@code [left, right]} pair.
   * @return the formatted, indented row strings.
   */
  protected static List<String> formatTwoColumnRows(final List<String[]> rows) {
    final int leftColumnWidth = rows.stream()
        .mapToInt(x -> x[0].length())
        .max()
        .orElse(0);
    return rows.stream()
        .map(x -> String.format("   %-" + leftColumnWidth + "s    %s", x[0], x[1]))
        .collect(Collectors.toList());
  }

  public static class PhaseTimeInfo {
    public final Instant timestamp;
    public final long timestampNano;
    public final @Nullable BlueGreenPhase phase;

    public PhaseTimeInfo(final Instant timestamp, final long timestampNano, final @Nullable BlueGreenPhase phase) {
      this.timestamp = timestamp;
      this.timestampNano = timestampNano;
      this.phase = phase;
    }
  }
}
