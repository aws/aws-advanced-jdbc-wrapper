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
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.plugin.bluegreen.routing.ConnectRouting;
import software.amazon.jdbc.plugin.bluegreen.routing.ExecuteRouting;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

public class BlueGreenConnectionPlugin extends AbstractConnectionPlugin {

  private static final Logger LOGGER = Logger.getLogger(BlueGreenConnectionPlugin.class.getName());

  public static final AwsWrapperProperty BG_CONNECT_TIMEOUT = new AwsWrapperProperty(
      "bgConnectTimeoutMs", "30000",
      "Connect timeout (in msec) during Blue/Green Deployment switchover.");

  public static final AwsWrapperProperty BGD_ID = new AwsWrapperProperty(
      "bgdId", "1",
      "Blue/Green Deployment identifier that helps the driver to distinguish different deployments.");

  protected static final Map<String, BlueGreenStatusProvider> provider = new ConcurrentHashMap<>();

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
    // The provider's properties are part of this plugin's configuration; register them when the plugin
    // loads, which is before the first connect strips wrapper properties from what the target driver sees.
    PropertyDefinition.registerPluginProperties(BlueGreenStatusProvider.class);
  }

  protected static final String BG_SKIP_ROUTING_IN_FORCE_CONNECT = "3a864d24-568f-4b55-a227-6f649ae3021a";

  protected final FullServicesContainer servicesContainer;
  protected final StorageService storageService;
  protected final PluginService pluginService;
  protected final Properties props;
  protected BlueGreenProviderSupplier providerSupplier;

  protected final TelemetryFactory telemetryFactory;
  protected final RdsUtils rdsUtils = new RdsUtils();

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
    final String bgdIdValue = BGD_ID.getString(this.props);
    // BGD_ID declares a non-null default ("1"), so getString never returns null here; if it ever
    // were null, trim() would throw NPE, preserving the prior Objects.requireNonNull behavior.
    @SuppressWarnings("dereference.of.nullable")
    final String normalizedBgdId = bgdIdValue.trim().toLowerCase();
    this.bgdId = normalizedBgdId;

    final HashSet<String> methods = new HashSet<>();
    methods.add(JdbcMethod.CONNECT.methodName);
    methods.add(JdbcMethod.FORCECONNECT.methodName);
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

    try {

      this.bgStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);

      // Capture the field into a local so the null-guard narrowing survives subsequent calls.
      BlueGreenStatus status = this.bgStatus;
      if (status == null) {
        return regularOpenConnection(connectFunc, isInitialConnection, useForceConnect);
      }

      final BlueGreenRole hostRole = status.getRole(hostSpec);

      if (hostRole == null) {
        // Connection to a host that isn't participating in BG switchover.
        return regularOpenConnection(connectFunc, isInitialConnection, useForceConnect);
      }

      Connection conn = null;
      ConnectRouting routing = status.getConnectRouting().stream()
          .filter(r -> r.isMatch(hostSpec, hostRole))
          .findFirst()
          .orElse(null);

      if (routing == null) {
        return regularOpenConnection(connectFunc, isInitialConnection, useForceConnect);
      }

      this.startTimeNano.set(this.getNanoTime());

      while (routing != null && conn == null) {
        conn = routing.apply(
            this,
            hostSpec,
            props,
            isInitialConnection,
            useForceConnect,
            connectFunc,
            this.storageService,
            this.pluginService);
        if (conn == null) {

          this.bgStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);
          status = this.bgStatus;
          if (status == null) {
            this.endTimeNano.set(this.getNanoTime());
            return regularOpenConnection(connectFunc, isInitialConnection, useForceConnect);
          }

          routing = status.getConnectRouting().stream()
              .filter(r -> r.isMatch(hostSpec, hostRole))
              .findFirst()
              .orElse(null);
        }
      }

      this.endTimeNano.set(this.getNanoTime());

      if (conn == null) {
        conn = connectFunc.call();
      }

      if (isInitialConnection && !useForceConnect) {
        // Provider should be initialized after connection is open and a dialect is properly identified.
        this.initProvider();
      }

      return conn;

    } finally {
      if (this.startTimeNano.get() > 0) {
        this.endTimeNano.compareAndSet(0, this.getNanoTime());
      }
    }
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
      this.initProvider();

      if (CLOSING_METHOD_NAMES.contains(methodName)) {
        return jdbcMethodFunc.call();
      }

      this.bgStatus = this.storageService.get(BlueGreenStatus.class, this.bgdId);

      // Capture the field into a local so the null-guard narrowing survives subsequent calls.
      BlueGreenStatus status = this.bgStatus;
      if (status == null) {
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

  /**
   * Stops every Blue/Green status provider in this JVM and forgets it. Called from
   * {@link software.amazon.jdbc.Driver#releaseResources()}. Any later connect or JDBC call through a
   * connection with the plugin, including connections that are still open, creates a fresh provider.
   */
  public static void releaseResources() {
    final Map<String, BlueGreenStatusProvider> providersToStop = new HashMap<>();
    for (final String bgdId : provider.keySet()) {
      final BlueGreenStatusProvider removedProvider = provider.remove(bgdId);
      if (removedProvider != null) {
        providersToStop.put(bgdId, removedProvider);
      }
    }

    if (providersToStop.isEmpty()) {
      return;
    }

    final long deadlineNano = System.nanoTime() + BlueGreenStatusMonitor.STOP_TIMEOUT_NANOS;
    final List<ProviderStopContext> stopContexts = new ArrayList<>(providersToStop.size());

    for (final Map.Entry<String, BlueGreenStatusProvider> entry : providersToStop.entrySet()) {
      try {
        final BlueGreenStatusProvider.MonitorStopContext monitorStopContext =
            entry.getValue().requestStop();
        stopContexts.add(new ProviderStopContext(entry.getKey(), entry.getValue(), monitorStopContext));
      } catch (Throwable ex) {
        LOGGER.log(Level.WARNING, ex,
            () -> Messages.get("bgd.errorStoppingProvider", new Object[] {entry.getKey()}));
      }
    }

    for (final ProviderStopContext stopContext : stopContexts) {
      try {
        stopContext.provider.awaitStop(stopContext.monitorStopContext, deadlineNano);
      } catch (Throwable ex) {
        LOGGER.log(Level.WARNING, ex,
            () -> Messages.get("bgd.errorStoppingProvider", new Object[] {stopContext.bgdId}));
      }
    }
  }

  protected static class ProviderStopContext {
    protected final String bgdId;
    protected final BlueGreenStatusProvider provider;
    protected final BlueGreenStatusProvider.MonitorStopContext monitorStopContext;

    protected ProviderStopContext(
        final String bgdId,
        final BlueGreenStatusProvider provider,
        final BlueGreenStatusProvider.MonitorStopContext monitorStopContext) {
      this.bgdId = bgdId;
      this.provider = provider;
      this.monitorStopContext = monitorStopContext;
    }
  }

  protected void initProvider() {
    try {
      this.clusterId = this.pluginService.getHostListProvider().getClusterId();
    } catch (SQLException ex) {
      throw new RuntimeException(ex);
    }

    provider.computeIfAbsent(this.bgdId,
        (key) -> this.providerSupplier.create(this.servicesContainer, this.props, this.bgdId, this.clusterId));
  }

  // For testing purposes
  protected long getNanoTime() {
    return System.nanoTime();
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
