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

package software.amazon.jdbc.plugin.gdbfailover;

import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.plugin.failover.FailoverFailedSQLException;
import software.amazon.jdbc.plugin.failover.FailoverSuccessSQLException;
import software.amazon.jdbc.plugin.failover.UnsupportedReaderHostSelectorStrategySQLException;
import software.amazon.jdbc.plugin.failover.XaFailoverNotSupportedSQLException;
import software.amazon.jdbc.plugin.failover2.FailoverConnectionPlugin;
import software.amazon.jdbc.util.AccessibleRegions;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.RetryUtil;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

public class GlobalDbFailoverConnectionPlugin extends FailoverConnectionPlugin {

  private static final Logger LOGGER = Logger.getLogger(GlobalDbFailoverConnectionPlugin.class.getName());
  private static final String TELEMETRY_FAILOVER = "failover";

  public static final AwsWrapperProperty ACTIVE_HOME_FAILOVER_MODE =
      new AwsWrapperProperty(
          "activeHomeFailoverMode", null,
          "Set node role to follow during failover when GDB primary region is in home region.",
          false,
          new String[] {
              "strict-writer", "strict-home-reader", "strict-out-of-home-reader", "strict-any-reader",
              "home-reader-or-writer", "out-of-home-reader-or-writer", "any-reader-or-writer"
          });

  public static final AwsWrapperProperty INACTIVE_HOME_FAILOVER_MODE =
      new AwsWrapperProperty(
          "inactiveHomeFailoverMode", null,
          "Set node role to follow during failover when GDB primary region is not in home region.",
          false,
          new String[] {
              "strict-writer", "strict-home-reader", "strict-out-of-home-reader", "strict-any-reader",
              "home-reader-or-writer", "out-of-home-reader-or-writer", "any-reader-or-writer"
          });

  public static final AwsWrapperProperty FAILOVER_HOME_REGION =
      new AwsWrapperProperty(
          "failoverHomeRegion", null,
          "Set home region for failover.");

  static {
    PropertyDefinition.registerPluginProperties(GlobalDbFailoverConnectionPlugin.class);
  }

  protected final RetryUtil retryUtil = new RetryUtil();

  // Inherited failoverMode member should not be used in this class.
  // Use activeHomeFailoverMode and inactiveHomeFailoverMode instead.
  protected GlobalDbFailoverMode activeHomeFailoverMode;
  protected GlobalDbFailoverMode inactiveHomeFailoverMode;

  protected String homeRegion;
  protected @Nullable Set<String> accessibleRegions;

  public GlobalDbFailoverConnectionPlugin(final FullServicesContainer servicesContainer,
      Properties properties) {
    super(servicesContainer, properties);
  }

  @Override
  protected void initFailoverMode() throws SQLException {
    if (this.rdsUrlType != null) {
      return;
    }

    final HostSpec initialHostSpec = this.hostListProviderService.getInitialConnectionHostSpec();
    this.rdsUrlType = this.rdsHelper.identifyRdsType(initialHostSpec.getHost());

    String resolvedHomeRegion = FAILOVER_HOME_REGION.getString(properties);
    if (StringUtils.isNullOrEmpty(resolvedHomeRegion)) {
      if (!this.rdsUrlType.hasRegion()) {
        throw SqlExceptionFactory.create(
            SqlState.INVALID_ATTRIBUTE_VALUE,
            Messages.get("GlobalDbFailoverConnectionPlugin.missingHomeRegion"));
      }
      resolvedHomeRegion = this.rdsHelper.getRdsRegion(initialHostSpec.getHost());
      if (StringUtils.isNullOrEmpty(resolvedHomeRegion)) {
        throw SqlExceptionFactory.create(
            SqlState.INVALID_ATTRIBUTE_VALUE,
            Messages.get("GlobalDbFailoverConnectionPlugin.missingHomeRegion"));
      }
    }
    // resolvedHomeRegion is guaranteed non-null here (StringUtils.isNullOrEmpty carries @EnsuresNonNullIf).
    this.homeRegion = resolvedHomeRegion;

    LOGGER.finer(
        () -> Messages.get(
            "Failover.parameterValue",
            new Object[]{"failoverHomeRegion", this.homeRegion}));

    final Set<String> parsedRegions = AccessibleRegions.parse(this.properties);
    this.accessibleRegions = parsedRegions;
    if (parsedRegions != null) {
      LOGGER.finer(
          () -> Messages.get(
              "Failover.parameterValue",
              new Object[]{"gdbAccessibleRegions", parsedRegions}));
    }

    if (parsedRegions != null
        && !parsedRegions.contains(this.homeRegion.toLowerCase(Locale.ROOT))) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get(
          "GlobalDbFailoverConnectionPlugin.homeRegionNotInAccessibleRegions",
          new Object[]{this.homeRegion, this.accessibleRegions}));
    }

    GlobalDbFailoverMode resolvedActiveMode = GlobalDbFailoverMode.fromValue(
        ACTIVE_HOME_FAILOVER_MODE.getString(this.properties));
    if (resolvedActiveMode == null) {
      switch (this.rdsUrlType) {
        case RDS_WRITER_CLUSTER:
        case RDS_GLOBAL_WRITER_CLUSTER:
          resolvedActiveMode = GlobalDbFailoverMode.STRICT_WRITER;
          break;
        default:
          resolvedActiveMode = GlobalDbFailoverMode.HOME_READER_OR_WRITER;
      }
    }
    this.activeHomeFailoverMode = resolvedActiveMode;

    GlobalDbFailoverMode resolvedInactiveMode = GlobalDbFailoverMode.fromValue(
        INACTIVE_HOME_FAILOVER_MODE.getString(this.properties));
    if (resolvedInactiveMode == null) {
      switch (this.rdsUrlType) {
        case RDS_WRITER_CLUSTER:
        case RDS_GLOBAL_WRITER_CLUSTER:
          resolvedInactiveMode = GlobalDbFailoverMode.STRICT_WRITER;
          break;
        default:
          resolvedInactiveMode = GlobalDbFailoverMode.HOME_READER_OR_WRITER;
      }
    }
    this.inactiveHomeFailoverMode = resolvedInactiveMode;

    LOGGER.finer(
        () -> Messages.get(
            "Failover.parameterValue",
            new Object[]{"activeHomeFailoverMode", this.activeHomeFailoverMode}));
    LOGGER.finer(
        () -> Messages.get(
            "Failover.parameterValue",
            new Object[]{"inactiveHomeFailoverMode", this.inactiveHomeFailoverMode}));
  }

  @Override
  protected boolean isStrictWriterFailoverMode() {
    final String currentRegion = this.rdsHelper.getRdsRegion(this.pluginService.getCurrentHostSpec().getHost());
    final boolean isHomeRegion = this.homeRegion.equalsIgnoreCase(currentRegion);
    return this.failoverModeFor(isHomeRegion) == GlobalDbFailoverMode.STRICT_WRITER;
  }

  private GlobalDbFailoverMode failoverModeFor(final boolean isHomeRegion) {
    return isHomeRegion ? this.activeHomeFailoverMode : this.inactiveHomeFailoverMode;
  }

  @Override
  protected void failover() throws SQLException {
    // Failover cannot be skipped (the current connection is broken) and cannot preserve an XA
    // branch. Fail fast so the transaction manager rolls the branch back.
    if (this.pluginService.isXaTransactionActive()) {
      throw new XaFailoverNotSupportedSQLException();
    }

    TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        TELEMETRY_FAILOVER, TelemetryTraceLevel.NESTED);

    final long failoverStartTimeNano = System.nanoTime();
    final long failoverEndNano = failoverStartTimeNano + TimeUnit.MILLISECONDS.toNanos(this.failoverTimeoutMsSetting);

    try {
      this.runFailover(failoverEndNano);
    } catch (FailoverSuccessSQLException ex) {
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
      throw ex;
    } finally {
      LOGGER.finest(() -> Messages.get(
          "GlobalDbFailoverConnectionPlugin.failoverElapsed",
          new Object[]{TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartTimeNano)}));

      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
      }
    }
  }

  /**
   * Refreshes the topology and connects to a host allowed by the failover mode in effect.
   *
   * @param failoverEndNano when the failover times out
   * @throws SQLException always: {@link FailoverSuccessSQLException} when connected, another exception otherwise
   */
  private void runFailover(final long failoverEndNano) throws SQLException {
    LOGGER.info(() -> Messages.get("GlobalDbFailoverConnectionPlugin.startFailover"));

    this.failFastIfNoModeCanSelectAReader();

    // It's expected that this method synchronously returns when topology is stabilized,
    // i.e. when cluster control plane has already chosen a new writer.
    if (!this.pluginService.forceRefreshHostList(true, this.failoverTimeoutMsSetting)) {
      // Let's assume it's a writer failover
      throw this.writerFailoverFailed(Messages.get("Failover.unableToRefreshHostList"));
    }

    // A Global Database switchover can move the writer into or out of the home region while this failover
    // is still reconnecting, for example while it waits for a home reader that is restarting. The failover
    // mode depends on the writer region, so an attempt that outlives such a change is abandoned and the mode
    // is chosen again from the current topology.
    boolean attemptAbandoned = false;
    while (true) {
      final List<HostSpec> updatedHosts = this.pluginService.getAllHosts();
      final HostSpec writerCandidate = Utils.getWriter(updatedHosts);

      if (writerCandidate == null) {
        if (attemptAbandoned && System.nanoTime() < failoverEndNano) {
          // The switchover that abandoned the previous attempt may still be in progress, and the topology can
          // briefly have no writer. Wait for one rather than failing the failover.
          this.waitForTopologyChange();
          continue;
        }
        throw this.writerFailoverFailed(
            LogUtils.logTopology(updatedHosts, Messages.get("Failover.noWriterHost")));
      }

      this.attemptFailover(writerCandidate, failoverEndNano);

      // Every attempt above either throws or returns because the primary region changed.
      attemptAbandoned = true;
      if (System.nanoTime() >= failoverEndNano) {
        LOGGER.severe(Messages.get("GlobalDbFailoverConnectionPlugin.failoverTimeout"));
        throw new FailoverFailedSQLException(Messages.get("GlobalDbFailoverConnectionPlugin.failoverTimeout"));
      }
    }
  }

  /**
   * Makes one failover attempt with the mode that applies to the region of the given writer. Returns normally
   * only when the attempt was abandoned because the writer moved into or out of the home region.
   */
  private void attemptFailover(final HostSpec writerCandidate, final long failoverEndNano) throws SQLException {
    final String writerRegion = this.rdsHelper.getRdsRegion(writerCandidate.getHost());
    final boolean isHomeRegion = this.homeRegion.equalsIgnoreCase(writerRegion);
    LOGGER.finest(() ->
        Messages.get("GlobalDbFailoverConnectionPlugin.isHomeRegion", new Object[]{isHomeRegion}));
    final GlobalDbFailoverMode currentFailoverMode = this.failoverModeFor(isHomeRegion);
    LOGGER.finest(() ->
        Messages.get("GlobalDbFailoverConnectionPlugin.currentFailoverMode", new Object[]{currentFailoverMode}));

    final BooleanSupplier primaryRegionChanged = this.primaryRegionChangedSince(isHomeRegion);

    if (currentFailoverMode == GlobalDbFailoverMode.STRICT_WRITER) {
      if (!this.isInAccessibleRegion(writerCandidate)) {
        throw this.writerFailoverFailed(Messages.get(
            "GlobalDbFailoverConnectionPlugin.writerNotInAccessibleRegion",
            new Object[]{writerRegion, this.accessibleRegions}));
      }
      this.failoverToWriter(writerCandidate, failoverEndNano, primaryRegionChanged);
    } else {
      final Predicate<HostSpec> candidateFilter = this.candidateFilter(currentFailoverMode);
      this.failoverToAllowedHost(
          () -> this.pluginService.getHosts().stream()
              .filter(candidateFilter)
              .filter(this::isInAccessibleRegion)
              .collect(Collectors.toSet()),
          currentFailoverMode.getReaderSelectionRole(),
          failoverEndNano,
          primaryRegionChanged);
    }

    LOGGER.info(() -> Messages.get(
        "GlobalDbFailoverConnectionPlugin.primaryRegionChangedDuringFailover",
        new Object[]{currentFailoverMode}));
  }

  /**
   * The condition that abandons an attempt as soon as the writer moves into or out of the home region. When both
   * modes are the same, a region change can't change the outcome, so the result is null: never abandon.
   */
  private @Nullable BooleanSupplier primaryRegionChangedSince(final boolean wasHomeRegion) {
    if (this.activeHomeFailoverMode == this.inactiveHomeFailoverMode) {
      return null;
    }
    return () -> {
      final Boolean writerInHomeRegion = this.isWriterInHomeRegion();
      return writerInHomeRegion != null && writerInHomeRegion != wasHomeRegion;
    };
  }

  /**
   * The hosts that a mode may connect to, before the accessible regions are applied. Strict-writer has no filter:
   * it connects to the writer of the current topology.
   */
  private Predicate<HostSpec> candidateFilter(final GlobalDbFailoverMode mode) {
    switch (mode) {
      case STRICT_HOME_READER:
        return this::isHomeReader;
      case STRICT_OUT_OF_HOME_READER:
        return this::isOutOfHomeReader;
      case STRICT_ANY_READER:
        return host -> host.getRole() == HostRole.READER;
      case HOME_READER_OR_WRITER:
        return host -> host.getRole() == HostRole.WRITER || this.isHomeReader(host);
      case OUT_OF_HOME_READER_OR_WRITER:
        return host -> host.getRole() == HostRole.WRITER || this.isOutOfHomeReader(host);
      case ANY_READER_OR_WRITER:
        return host -> true;
      default:
        throw new UnsupportedOperationException(mode.toString());
    }
  }

  private boolean isHomeReader(final HostSpec host) {
    return host.getRole() == HostRole.READER
        && this.homeRegion.equalsIgnoreCase(this.rdsHelper.getRdsRegion(host.getHost()));
  }

  // A reader whose region can't be determined is neither a home nor an out-of-home reader.
  private boolean isOutOfHomeReader(final HostSpec host) {
    final String region = this.rdsHelper.getRdsRegion(host.getHost());
    return host.getRole() == HostRole.READER && region != null && !this.homeRegion.equalsIgnoreCase(region);
  }

  /**
   * Records a writer failover that failed before a connection was attempted, and returns the exception to throw.
   */
  private FailoverFailedSQLException writerFailoverFailed(final String message) {
    if (this.failoverWriterTriggeredCounter != null) {
      this.failoverWriterTriggeredCounter.inc();
    }
    if (this.failoverWriterFailedCounter != null) {
      this.failoverWriterFailedCounter.inc();
    }
    LOGGER.severe(message);
    return new FailoverFailedSQLException(message);
  }

  /**
   * Checks if a host is in one of the accessible regions.
   * If accessibleRegions is null (no restriction), all hosts are considered accessible.
   *
   * @param host the host to check
   * @return true if the host is in an accessible region or if no region restriction is set
   */
  protected boolean isInAccessibleRegion(final HostSpec host) {
    final Set<String> regions = this.accessibleRegions;
    if (regions == null) {
      return true;
    }
    final String region = this.rdsHelper.getRdsRegion(host.getHost());
    return region != null && regions.contains(region.toLowerCase(Locale.ROOT));
  }

  /**
   * Whether the writer in the current topology is in the home region.
   *
   * @return true or false, or null when the topology has no writer or its region can't be determined
   */
  protected @Nullable Boolean isWriterInHomeRegion() {
    final HostSpec writer = Utils.getWriter(this.pluginService.getAllHosts());
    if (writer == null) {
      return null;
    }
    final String writerRegion = this.rdsHelper.getRdsRegion(writer.getHost());
    return writerRegion == null ? null : this.homeRegion.equalsIgnoreCase(writerRegion);
  }

  /**
   * Waits briefly and refreshes the topology. Used while a switchover is in progress and the topology has no
   * writer yet. A failed refresh keeps the current topology.
   */
  protected void waitForTopologyChange() {
    try {
      TimeUnit.MILLISECONDS.sleep(100);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(ex);
    }
    try {
      this.pluginService.refreshHostList();
    } catch (SQLException ex) {
      // Keep the current topology.
    }
  }

  /**
   * Fails before the topology refresh when both failover modes select readers and none of them can use the
   * configured strategy. The refresh can take the whole failover timeout, and a failed one would hide this error.
   *
   * <p>When one mode is strict-writer, the mode in effect depends on the region of the writer in the refreshed
   * topology, so {@link #failoverToAllowedHost} checks once the mode is known.
   */
  private void failFastIfNoModeCanSelectAReader() throws SQLException {
    if (this.activeHomeFailoverMode == GlobalDbFailoverMode.STRICT_WRITER
        || this.inactiveHomeFailoverMode == GlobalDbFailoverMode.STRICT_WRITER) {
      return;
    }

    final @Nullable HostRole activeRole = this.activeHomeFailoverMode.getReaderSelectionRole();
    final @Nullable HostRole inactiveRole = this.inactiveHomeFailoverMode.getReaderSelectionRole();
    if (this.isReaderStrategyUnsupported(activeRole)
        && (activeRole == inactiveRole || this.isReaderStrategyUnsupported(inactiveRole))) {
      if (this.failoverReaderTriggeredCounter != null) {
        this.failoverReaderTriggeredCounter.inc();
      }
      if (this.failoverReaderFailedCounter != null) {
        this.failoverReaderFailedCounter.inc();
      }
      throw this.unsupportedReaderStrategyException();
    }
  }

  /**
   * Tells whether the plugin manager reported that nothing accepts the configured reader strategy. Only a clean
   * "no" counts: when the question can't be answered, the failover goes on as it did before.
   */
  private boolean isReaderStrategyUnsupported(final @Nullable HostRole role) {
    try {
      return !this.pluginService.acceptsStrategy(role, this.failoverReaderHostSelectorStrategySetting);
    } catch (final SQLException | RuntimeException ex) {
      LOGGER.log(Level.FINE, ex, () -> Messages.get(
          "GlobalDbFailoverConnectionPlugin.unableToCheckReaderStrategy",
          new Object[] {this.failoverReaderHostSelectorStrategySetting}));
      return false;
    }
  }

  /**
   * The configuration exception for an unsupported reader strategy, with SQLState HY024.
   */
  private UnsupportedReaderHostSelectorStrategySQLException unsupportedReaderStrategyException() {
    final String message = Messages.get(
        "Failover.unsupportedReaderHostSelectorStrategy",
        new Object[] {this.failoverReaderHostSelectorStrategySetting});
    LOGGER.severe(message);
    return new UnsupportedReaderHostSelectorStrategySQLException(message);
  }

  protected void failoverToWriter(final HostSpec writerCandidate, final long failoverEndNano)
      throws SQLException {
    this.failoverToWriter(writerCandidate, failoverEndNano, null);
  }

  /**
   * Connects to the writer and throws {@link FailoverSuccessSQLException}, or throws
   * {@link FailoverFailedSQLException}.
   *
   * @param writerCandidate the writer to connect to
   * @param failoverEndNano when the failover times out
   * @param abandonWhen checked while connecting; when it returns true the attempt is abandoned and this method
   *     returns normally. Null to never abandon.
   * @throws SQLException always, unless the attempt was abandoned
   */
  protected void failoverToWriter(
      final HostSpec writerCandidate,
      final long failoverEndNano,
      final @Nullable BooleanSupplier abandonWhen)
      throws SQLException {

    // An abandoned attempt records neither a success nor a failure, so it isn't counted as triggered either.
    boolean abandoned = false;
    RetryUtil.Results result = null;
    try {
      result = this.retryUtil.getWriterConnection(
          this.pluginService,
          this.properties,
          this,
          true,
          failoverEndNano,
          abandonWhen);
      if (result == null) {
        // Abandoned: the caller chooses the failover mode again.
        abandoned = true;
        return;
      }
      this.pluginService.setCurrentConnection(result.getConnection(), result.getHostSpec());
      result = null;
      LOGGER.info(() -> Messages.get("Failover.establishedConnection",
          new Object[] {this.pluginService.getCurrentHostSpec()}));
      throwFailoverSuccessException();

    } catch (FailoverSuccessSQLException ex) {
      if (this.failoverWriterSuccessCounter != null) {
        this.failoverWriterSuccessCounter.inc();
      }
      throw ex;
    } catch (TimeoutException e) {
      if (this.failoverWriterFailedCounter != null) {
        this.failoverWriterFailedCounter.inc();
      }
      LOGGER.severe(Messages.get("Failover.exceptionConnectingToWriter", new Object[]{writerCandidate.getHost()}));
      throw new FailoverFailedSQLException(
          Messages.get("Failover.exceptionConnectingToWriter", new Object[]{writerCandidate.getHost()}),
          e);
    } finally {
      if (!abandoned && this.failoverWriterTriggeredCounter != null) {
        this.failoverWriterTriggeredCounter.inc();
      }
      if (result != null
          && result.getConnection() != null
          && result.getConnection() != this.pluginService.getCurrentConnection()) {
        try {
          result.getConnection().close();
        } catch (SQLException ex) {
          // do nothing
        }
      }
    }
  }

  protected void failoverToAllowedHost(
      final @NonNull Supplier<Set<HostSpec>> allowedHosts,
      @Nullable HostRole verifyRole,
      final long failoverEndNano)
      throws SQLException {
    this.failoverToAllowedHost(allowedHosts, verifyRole, failoverEndNano, null);
  }

  /**
   * Connects to one of the allowed hosts and throws {@link FailoverSuccessSQLException}, or throws
   * {@link FailoverFailedSQLException}.
   *
   * @param allowedHosts the hosts to choose from, evaluated again on every retry
   * @param verifyRole the role the new connection must have, or null for any role
   * @param failoverEndNano when the failover times out
   * @param abandonWhen checked while connecting; when it returns true the attempt is abandoned and this method
   *     returns normally. Null to never abandon.
   * @throws SQLException always, unless the attempt was abandoned
   */
  protected void failoverToAllowedHost(
      final @NonNull Supplier<Set<HostSpec>> allowedHosts,
      @Nullable HostRole verifyRole,
      final long failoverEndNano,
      final @Nullable BooleanSupplier abandonWhen)
      throws SQLException {

    // An abandoned attempt records neither a success nor a failure, so it isn't counted as triggered either.
    boolean abandoned = false;
    RetryUtil.Results result = null;
    try {
      // An unsupported strategy can never select a host, so retrying until the timeout cannot help.
      // The role matches the one RetryUtil passes to getHostSpecByStrategy.
      if (this.isReaderStrategyUnsupported(verifyRole)) {
        throw this.unsupportedReaderStrategyException();
      }

      result = this.retryUtil.getAllowedConnection(
          this.pluginService,
          this.properties,
          this,
          allowedHosts,
          this.failoverReaderHostSelectorStrategySetting,
          verifyRole,
          failoverEndNano,
          abandonWhen);
      if (result == null) {
        // Abandoned: the caller chooses the failover mode again.
        abandoned = true;
        return;
      }
      this.pluginService.setCurrentConnection(result.getConnection(), result.getHostSpec());
      result = null;
      LOGGER.info(() -> Messages.get("Failover.establishedConnection",
              new Object[] {this.pluginService.getCurrentHostSpec()}));
      throwFailoverSuccessException();

    } catch (FailoverSuccessSQLException ex) {
      if (this.failoverReaderSuccessCounter != null) {
        this.failoverReaderSuccessCounter.inc();
      }
      throw ex;
    } catch (TimeoutException e) {
      if (this.failoverReaderFailedCounter != null) {
        this.failoverReaderFailedCounter.inc();
      }
      LOGGER.severe(Messages.get("Failover.unableToConnectToReader"));
      throw new FailoverFailedSQLException(Messages.get("Failover.unableToConnectToReader"), e);
    } catch (Exception ex) {
      if (this.failoverReaderFailedCounter != null) {
        this.failoverReaderFailedCounter.inc();
      }
      throw ex;
    } finally {
      if (!abandoned && this.failoverReaderTriggeredCounter != null) {
        this.failoverReaderTriggeredCounter.inc();
      }
      if (result != null && result.getConnection() != this.pluginService.getCurrentConnection()) {
        try {
          result.getConnection().close();
        } catch (SQLException ex) {
          // do nothing
        }
      }
    }
  }

  @Override
  protected void failoverReader() throws SQLException {
    // This method should not be used in this class. See failover() method for implementation details.
    throw new UnsupportedOperationException();
  }

  protected void failoverWriter() throws SQLException {
    // This method should not be used in this class. See failover() method for implementation details.
    throw new UnsupportedOperationException();
  }
}
