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

package software.amazon.jdbc.plugin.customendpoint;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.authentication.AwsCredentialsManager;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.RegionUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.monitoring.MonitorErrorResponse;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

/**
 * A plugin that analyzes custom endpoints for custom endpoint information and custom endpoint changes, such as adding
 * or removing an instance in the custom endpoint.
 */
public class CustomEndpointPlugin extends AbstractConnectionPlugin implements StateSnapshotProvider {
  private static final Logger LOGGER = Logger.getLogger(CustomEndpointPlugin.class.getName());
  protected static final String TELEMETRY_WAIT_FOR_INFO_COUNTER = "customEndpoint.waitForInfo.counter";
  protected static final RegionUtils regionUtils = new RegionUtils();
  protected static final EnumSet<MonitorErrorResponse> monitorErrorResponses =
      EnumSet.of(MonitorErrorResponse.RECREATE);

  public static final AwsWrapperProperty CUSTOM_ENDPOINT_INFO_REFRESH_RATE_MS = new AwsWrapperProperty(
      "customEndpointInfoRefreshRateMs", "30000",
      "Controls how frequently custom endpoint monitors fetch custom endpoint info, in milliseconds.");

  public static final AwsWrapperProperty CUSTOM_ENDPOINT_INFO_REFRESH_RATE_BACKOFF_FACTOR = new AwsWrapperProperty(
      "customEndpointInfoRefreshRateBackoffFactor", "2",
      "Controls the exponential backoff factor for the custom endpoint monitor. In the event the custom "
          + "endpoint monitor encounters a throttling exception from the AWS RDS SDK, the refresh time between fetches "
          + "for custom endpoint info will increase by this factor. When a successful call is made, it will decrease "
          + "by the same factor");

  public static final AwsWrapperProperty CUSTOM_ENDPOINT_INFO_MAX_REFRESH_RATE_MS = new AwsWrapperProperty(
      "customEndpointInfoMaxRefreshRateMs", "300000",
      "Controls the maximum time the custom endpoint monitor will wait in between fetches for custom endpoint "
          + "info, in milliseconds.");

  public static final AwsWrapperProperty WAIT_FOR_CUSTOM_ENDPOINT_INFO = new AwsWrapperProperty(
      "waitForCustomEndpointInfo", "true",
      "Controls whether to wait for custom endpoint info to become available before connecting or executing a "
          + "method. Waiting is only necessary if a connection to a given custom endpoint has not been opened or used "
          + "recently. Note that disabling this may result in occasional connections to instances outside of the "
          + "custom endpoint.");

  public static final AwsWrapperProperty WAIT_FOR_CUSTOM_ENDPOINT_INFO_TIMEOUT_MS = new AwsWrapperProperty(
      "waitForCustomEndpointInfoTimeoutMs", "5000",
      "Controls the maximum amount of time that the plugin will wait for custom endpoint info to be made "
          + "available by the custom endpoint monitor, in milliseconds.");

  public static final AwsWrapperProperty CUSTOM_ENDPOINT_MONITOR_IDLE_EXPIRATION_MS = new AwsWrapperProperty(
      "customEndpointMonitorExpirationMs", String.valueOf(TimeUnit.MINUTES.toMillis(15)),
      "Controls how long a monitor should run without use before expiring and being removed, in milliseconds.");

  public static final AwsWrapperProperty REGION_PROPERTY = new AwsWrapperProperty(
      "customEndpointRegion", null,
      "The region of the cluster's custom endpoints. If not specified, the region will be parsed from the URL.");

  static {
    PropertyDefinition.registerPluginProperties(CustomEndpointPlugin.class);
  }

  protected final FullServicesContainer servicesContainer;
  protected final PluginService pluginService;
  protected final TelemetryFactory telemetryFactory;
  protected final Properties props;
  protected final RdsUtils rdsUtils = new RdsUtils();
  protected final BiFunction<HostSpec, Region, RdsClient> rdsClientFunc;

  protected final Set<String> subscribedMethods;
  protected final @Nullable TelemetryCounter waitForInfoCounter;
  protected final boolean shouldWaitForInfo;
  protected final int waitOnCachedInfoDurationMs;
  protected final int idleMonitorExpirationMs;
  protected HostSpec customEndpointHostSpec;
  protected String customEndpointId;
  protected Region region;

  /**
   * Constructs a new CustomEndpointPlugin instance.
   *
   * @param servicesContainer The service container for the services required by this class.
   * @param props            The properties that the custom endpoint plugin should use.
   */
  public CustomEndpointPlugin(final FullServicesContainer servicesContainer, final Properties props) {
    this(
        servicesContainer,
        props,
        (hostSpec, region) ->
            RdsClient.builder()
                .region(region)
                .credentialsProvider(AwsCredentialsManager.getProvider(hostSpec, props, region))
                .build());
  }

  /**
   * Constructs a new CustomEndpointPlugin instance.
   *
   * @param servicesContainer The service container for the services required by this class.
   * @param props            The properties that the custom endpoint plugin should use.
   * @param rdsClientFunc    The function to call to obtain an {@link RdsClient} instance.
   */
  public CustomEndpointPlugin(
      final FullServicesContainer servicesContainer,
      final Properties props,
      final BiFunction<HostSpec, Region, RdsClient> rdsClientFunc) {
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.telemetryFactory = servicesContainer.getTelemetryFactory();

    this.props = props;
    this.rdsClientFunc = rdsClientFunc;

    this.shouldWaitForInfo = WAIT_FOR_CUSTOM_ENDPOINT_INFO.getBoolean(this.props);
    this.waitOnCachedInfoDurationMs = WAIT_FOR_CUSTOM_ENDPOINT_INFO_TIMEOUT_MS.getInteger(this.props);
    this.idleMonitorExpirationMs = CUSTOM_ENDPOINT_MONITOR_IDLE_EXPIRATION_MS.getInteger(this.props);

    TelemetryFactory telemetryFactory = servicesContainer.getTelemetryFactory();
    this.waitForInfoCounter = telemetryFactory.createCounter(TELEMETRY_WAIT_FOR_INFO_COUNTER);

    final HashSet<String> methods = new HashSet<>();
    methods.add(JdbcMethod.CONNECT.methodName);
    methods.addAll(this.pluginService.getTargetDriverDialect().getNetworkBoundMethodNames(this.props));
    this.subscribedMethods = Collections.unmodifiableSet(methods);

    this.servicesContainer.getMonitorService().registerMonitorTypeIfAbsent(
        CustomEndpointMonitorImpl.class,
        TimeUnit.MILLISECONDS.toNanos(this.idleMonitorExpirationMs),
        TimeUnit.MINUTES.toNanos(1),
        monitorErrorResponses,
        CustomEndpointInfo.class
    );
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return subscribedMethods;
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {
    if (!this.rdsUtils.isRdsCustomClusterDns(hostSpec.getHost())) {
      return connectFunc.call();
    }

    this.customEndpointHostSpec = hostSpec;
    LOGGER.finest(
        Messages.get(
            "CustomEndpointPlugin.connectionRequestToCustomEndpoint", new Object[] {hostSpec.getUrl()}));

    // Host names are case-insensitive, but RdsUtils keeps the case of the host. RDS stores endpoint identifiers in
    // lower case and the SDK only knows lower-case region ids, so lower-case both after parsing. The host itself is
    // passed as given, because a function set with Driver.setPrepareHostFunc() may depend on its case.
    final String host = customEndpointHostSpec.getHost();
    final String endpointId = this.rdsUtils.getRdsClusterId(host);
    if (StringUtils.isNullOrEmpty(endpointId)) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR,
          Messages.get(
              "CustomEndpointPlugin.errorParsingEndpointIdentifier",
              new Object[] {customEndpointHostSpec.getHost()}));
    }
    this.customEndpointId = endpointId.toLowerCase(Locale.ROOT);

    Region resolvedRegion = regionUtils.getRegion(props, REGION_PROPERTY.name);
    if (resolvedRegion == null) {
      final String hostRegion = this.rdsUtils.getRdsRegion(host);
      if (hostRegion != null) {
        resolvedRegion = regionUtils.getRegionFromRegionString(hostRegion.toLowerCase(Locale.ROOT));
      }
    }
    if (resolvedRegion == null) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE,
          Messages.get(
              "CustomEndpointPlugin.unableToDetermineRegion",
              new Object[] {REGION_PROPERTY.name}));
    }
    this.region = resolvedRegion;

    CustomEndpointMonitor monitor = createMonitorIfAbsent(props);

    if (this.shouldWaitForInfo) {
      // If needed, wait a short time for custom endpoint info to be discovered.
      waitForCustomEndpointInfo(monitor);
    }

    return connectFunc.call();
  }

  /**
   * Creates a monitor for the custom endpoint if it does not already exist.
   *
   * @param props The connection properties.
   * @return {@link CustomEndpointMonitor}
   * @throws SQLException if an error occurs while attempting to create the monitor.
   */
  protected CustomEndpointMonitor createMonitorIfAbsent(Properties props) throws SQLException {
    return this.servicesContainer.getMonitorService().runIfAbsent(
        CustomEndpointMonitorImpl.class,
        this.customEndpointHostSpec.getUrl(),
        this.servicesContainer,
        this.props,
        (servicesContainer) -> new CustomEndpointMonitorImpl(
            servicesContainer.getStorageService(),
            servicesContainer.getTelemetryFactory(),
            this.customEndpointHostSpec,
            this.customEndpointId,
            this.region,
            TimeUnit.MILLISECONDS.toNanos(CUSTOM_ENDPOINT_INFO_REFRESH_RATE_MS.getLong(props)),
            CUSTOM_ENDPOINT_INFO_REFRESH_RATE_BACKOFF_FACTOR.getInteger(props),
            TimeUnit.MILLISECONDS.toNanos(CUSTOM_ENDPOINT_INFO_MAX_REFRESH_RATE_MS.getLong(props)),
            this.rdsClientFunc
        ));
  }


  /**
   * If custom endpoint info does not exist for the current custom endpoint, waits a short time for the info to be
   * made available by the custom endpoint monitor. This is necessary so that other plugins can rely on accurate custom
   * endpoint info. Since custom endpoint monitors and information are shared, we should not have to wait often.
   *
   * @param monitor A {@link CustomEndpointMonitor} monitor.
   * @throws SQLException if there's an error getting custom endpoint, or if it takes longer time than anticipated
   */
  protected void waitForCustomEndpointInfo(CustomEndpointMonitor monitor) throws SQLException {
    boolean hasCustomEndpointInfo = monitor.hasCustomEndpointInfo();

    if (!hasCustomEndpointInfo) {

      monitor.requestCustomEndpointInfoUpdate();

      // Wait for the monitor to place the custom endpoint info in the cache. This ensures other plugins get accurate
      // custom endpoint info.
      if (this.waitForInfoCounter != null) {
        this.waitForInfoCounter.inc();
      }
      LOGGER.fine(
          Messages.get(
              "CustomEndpointPlugin.waitingForCustomEndpointInfo",
              new Object[] {this.customEndpointHostSpec.getUrl(), this.waitOnCachedInfoDurationMs}));
      long waitForEndpointInfoTimeoutNano =
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(this.waitOnCachedInfoDurationMs);

      try {
        while (!hasCustomEndpointInfo && System.nanoTime() < waitForEndpointInfoTimeoutNano) {
          TimeUnit.MILLISECONDS.sleep(100);
          hasCustomEndpointInfo = monitor.hasCustomEndpointInfo();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw SqlExceptionFactory.create(SqlState.QUERY_INTERRUPTED,
            Messages.get(
                "CustomEndpointPlugin.interruptedThread",
                new Object[] {this.customEndpointHostSpec.getUrl()}),
            e);
      }

      if (!hasCustomEndpointInfo) {
        throw SqlExceptionFactory.create(SqlState.TIMEOUT_EXPIRED,
            Messages.get("CustomEndpointPlugin.timedOutWaitingForCustomEndpointInfo",
                new Object[] {this.waitOnCachedInfoDurationMs, this.customEndpointHostSpec.getUrl()}));
      }
    }
  }

  /**
   * Executes the given method via a pipeline of plugins. If a custom endpoint is being used, a monitor for that custom
   * endpoint will be created if it does not already exist.
   *
   * @param resultClass    The class of the object returned by the {@code jdbcMethodFunc}.
   * @param exceptionClass The desired exception class for any exceptions that occur while executing the
   *                       {@code jdbcMethodFunc}.
   * @param methodInvokeOn The object that the {@code jdbcMethodFunc} is being invoked on.
   * @param methodName     The name of the method being invoked.
   * @param jdbcMethodFunc The execute pipeline to call to invoke the method.
   * @param jdbcMethodArgs The arguments to the method being invoked.
   * @param <T>            The type of the result returned by the method.
   * @param <E>            The desired type for any exceptions that occur while executing the {@code jdbcMethodFunc}.
   * @return The result of the method invocation.
   * @throws E If an exception occurs, either directly in this method, or while executing the {@code jdbcMethodFunc}.
   */
  @Override
  public <T, E extends Exception> T execute(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final Object methodInvokeOn,
      final String methodName,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object[] jdbcMethodArgs)
      throws E {
    if (this.customEndpointHostSpec == null) {
      return jdbcMethodFunc.call();
    }

    try {
      CustomEndpointMonitor monitor = createMonitorIfAbsent(this.props);
      if (this.shouldWaitForInfo) {
        // If needed, wait a short time for custom endpoint info to be discovered.
        waitForCustomEndpointInfo(monitor);
      }
    } catch (Exception e) {
      throw WrapperUtils.wrapExceptionIfNeeded(exceptionClass, e);
    }

    return jdbcMethodFunc.call();
  }

  // Checker Framework: snapshot values are intentionally nullable, but the StateSnapshotProvider contract
  // types them as Pair<String, Object> (non-null Object). Widening that interface is out of scope, so the
  // nullable value inference is suppressed locally.
  @Override
  @SuppressWarnings("type.arguments.not.inferred")
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    state.add(Pair.create("shouldWaitForInfo", this.shouldWaitForInfo));
    state.add(Pair.create("waitOnCachedInfoDurationMs", this.waitOnCachedInfoDurationMs));
    state.add(Pair.create("idleMonitorExpirationMs", this.idleMonitorExpirationMs));
    state.add(Pair.create("customEndpointHostSpec",
        this.customEndpointHostSpec != null ? this.customEndpointHostSpec.toString() : null));
    state.add(Pair.create("customEndpointId", this.customEndpointId));
    state.add(Pair.create("region", this.region != null ? this.region.id() : null));
    return state;
  }
}
