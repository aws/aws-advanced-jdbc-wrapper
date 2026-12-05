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

package software.amazon.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Wrapper;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.AuroraConnectionTrackerPlugin;
import software.amazon.jdbc.plugin.AuroraInitialConnectionStrategyPlugin;
import software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin;
import software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin2;
import software.amazon.jdbc.plugin.ConnectionLifetimeConnectionPlugin;
import software.amazon.jdbc.plugin.DefaultConnectionPlugin;
import software.amazon.jdbc.plugin.ExecutionTimeConnectionPlugin;
import software.amazon.jdbc.plugin.LogQueryConnectionPlugin;
import software.amazon.jdbc.plugin.cache.DataLocalCacheConnectionPlugin;
import software.amazon.jdbc.plugin.cache.RemoteQueryCachePlugin;
import software.amazon.jdbc.plugin.customendpoint.CustomEndpointPlugin;
import software.amazon.jdbc.plugin.efm.v1.HostMonitoringConnectionPluginV1;
import software.amazon.jdbc.plugin.efm.v2.HostMonitoringConnectionPluginV2;
import software.amazon.jdbc.plugin.efm.v3.HostMonitoringConnectionPluginV3;
import software.amazon.jdbc.plugin.encryption.KmsEncryptionConnectionPlugin;
import software.amazon.jdbc.plugin.failover.FailoverConnectionPlugin;
import software.amazon.jdbc.plugin.federatedauth.FederatedAuthPlugin;
import software.amazon.jdbc.plugin.federatedauth.OktaAuthPlugin;
import software.amazon.jdbc.plugin.iam.IamAuthConnectionPlugin;
import software.amazon.jdbc.plugin.limitless.LimitlessConnectionPlugin;
import software.amazon.jdbc.plugin.readwritesplitting.GdbReadWriteSplittingPlugin;
import software.amazon.jdbc.plugin.readwritesplitting.ReadWriteSplittingPlugin;
import software.amazon.jdbc.plugin.readwritesplitting.SimpleReadWriteSplittingPlugin;
import software.amazon.jdbc.plugin.staledns.AuroraStaleDnsPlugin;
import software.amazon.jdbc.plugin.strategy.fastestresponse.FastestResponseStrategyPlugin;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

/**
 * This class creates and handles a chain of {@link ConnectionPlugin} for each connection.
 *
 * <p>THIS CLASS IS NOT MULTI-THREADING SAFE IT'S EXPECTED TO HAVE ONE INSTANCE OF THIS MANAGER PER
 * JDBC CONNECTION
 */
public class ConnectionPluginManager implements CanReleaseResources, Wrapper, StateSnapshotProvider {

  private static final Logger LOGGER = Logger.getLogger(ConnectionPluginManager.class.getName());

  public static final String EFFECTIVE_PLUGIN_CODES_PROPERTY = "46762024-847c-41c8-aa46-0c65e8560c89";

  protected static final Map<Class<? extends ConnectionPlugin>, String> pluginNameByClass =
      new HashMap<Class<? extends ConnectionPlugin>, String>() {
        {
          put(LimitlessConnectionPlugin.class, "plugin:limitless");
          put(ConnectionLifetimeConnectionPlugin.class, "plugin:connectionLifetime");
          put(ExecutionTimeConnectionPlugin.class, "plugin:executionTime");
          put(AuroraConnectionTrackerPlugin.class, "plugin:auroraConnectionTracker");
          put(LogQueryConnectionPlugin.class, "plugin:logQuery");
          put(KmsEncryptionConnectionPlugin.class, "plugin:kmsEncryption");
          put(DataLocalCacheConnectionPlugin.class, "plugin:dataCache");
          put(RemoteQueryCachePlugin.class, "plugin:remoteQueryCache");
          put(HostMonitoringConnectionPluginV1.class, "plugin:efm");
          put(HostMonitoringConnectionPluginV2.class, "plugin:efm2");
          put(HostMonitoringConnectionPluginV3.class, "plugin:efm3");
          put(FailoverConnectionPlugin.class, "plugin:failover");
          put(software.amazon.jdbc.plugin.failover2.FailoverConnectionPlugin.class, "plugin:failover2");
          put(software.amazon.jdbc.plugin.gdbfailover.GlobalDbFailoverConnectionPlugin.class, "plugin:gdbFailover");
          put(IamAuthConnectionPlugin.class, "plugin:iam");
          put(AwsSecretsManagerConnectionPlugin.class, "plugin:awsSecretsManager");
          put(AwsSecretsManagerConnectionPlugin2.class, "plugin:awsSecretsManager2");
          put(FederatedAuthPlugin.class, "plugin:federatedAuth");
          put(OktaAuthPlugin.class, "plugin:okta");
          put(AuroraStaleDnsPlugin.class, "plugin:auroraStaleDns");
          put(ReadWriteSplittingPlugin.class, "plugin:readWriteSplitting");
          put(SimpleReadWriteSplittingPlugin.class, "plugin:srw");
          put(GdbReadWriteSplittingPlugin.class, "plugin:gdbReadWriteSplitting");
          put(FastestResponseStrategyPlugin.class, "plugin:fastestResponseStrategy");
          put(DefaultConnectionPlugin.class, "plugin:targetDriver");
          put(AuroraInitialConnectionStrategyPlugin.class, "plugin:initialConnection");
          put(CustomEndpointPlugin.class, "plugin:customEndpoint");
        }
      };

  @SuppressWarnings("rawtypes")
  protected final PluginChainJdbcCallableInfo[] pluginChainFuncMap =
      new PluginChainJdbcCallableInfo[JdbcMethod.ALL.id + 1]; // it should be the last element in JdbcMethod enum
  protected final ReentrantLock lock = new ReentrantLock();
  protected final Properties props;
  protected final TelemetryFactory telemetryFactory;
  protected final boolean isTelemetryInUse;
  protected final ConnectionProvider defaultConnProvider;
  protected final @Nullable ConnectionProvider effectiveConnProvider;
  protected List<ConnectionPlugin> plugins;
  protected String effectivePluginCodes;

  public ConnectionPluginManager(
      final @NonNull Properties props,
      final @NonNull TelemetryFactory telemetryFactory,
      final @NonNull ConnectionProvider defaultConnProvider,
      final @Nullable ConnectionProvider effectiveConnProvider) {
    this.props = props;
    this.defaultConnProvider = defaultConnProvider;
    this.effectiveConnProvider = effectiveConnProvider;
    this.telemetryFactory = telemetryFactory;
    this.isTelemetryInUse = telemetryFactory.inUse();
  }

  /**
   * This constructor is for testing purposes only.
   */
  ConnectionPluginManager(
      final @NonNull ConnectionProvider defaultConnProvider,
      final @Nullable ConnectionProvider effectiveConnProvider,
      final Properties props,
      final List<ConnectionPlugin> plugins,
      final TelemetryFactory telemetryFactory) {
    this.defaultConnProvider = defaultConnProvider;
    this.effectiveConnProvider = effectiveConnProvider;
    this.props = props;
    this.plugins = plugins;
    this.telemetryFactory = telemetryFactory;
    this.isTelemetryInUse = telemetryFactory.inUse();
  }

  public void lock() {
    lock.lock();
  }

  public void unlock() {
    lock.unlock();
  }

  /**
   * Initialize a chain of {@link ConnectionPlugin} using their corresponding {@link
   * ConnectionPluginFactory}. If {@code PropertyDefinition.PLUGINS} is provided by the user,
   * initialize the chain with the given connection plugins in the order they are specified.
   *
   * <p>The {@link DefaultConnectionPlugin} will always be initialized and attached as the last
   * connection plugin in the chain.
   *
   * @param servicesContainer     the service container for the services required by this class.
   * @param configurationProfile a profile configuration defined by the user
   * @throws SQLException if errors occurred during the execution
   */
  public void initPlugins(
      final FullServicesContainer servicesContainer,
      @Nullable ConfigurationProfile configurationProfile) throws SQLException {
    ConnectionPluginChainBuilder pluginChainBuilder = new ConnectionPluginChainBuilder();
    this.plugins = pluginChainBuilder.getPlugins(
        servicesContainer,
        this.defaultConnProvider,
        this.effectiveConnProvider,
        this.props,
        configurationProfile);
    this.effectivePluginCodes = pluginChainBuilder.getPluginCodes(this.plugins);
    this.props.setProperty(EFFECTIVE_PLUGIN_CODES_PROPERTY, this.effectivePluginCodes);
  }

  @SuppressWarnings("unchecked")
  protected <T, E extends Exception> T executeWithSubscribedPlugins(
      final JdbcMethod jdbcMethod,
      final PluginPipeline<T, E> pluginPipeline,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws E {

    if (pluginPipeline == null) {
      throw new IllegalArgumentException("pluginPipeline");
    }

    if (jdbcMethodFunc == null) {
      throw new IllegalArgumentException("jdbcMethodFunc");
    }

    @SuppressWarnings("rawtypes")
    PluginChainJdbcCallableInfo pluginChainJdbcCallableInfo = this.pluginChainFuncMap[jdbcMethod.id];

    if (pluginChainJdbcCallableInfo == null) {
      pluginChainJdbcCallableInfo = this.makePluginChainFunc(jdbcMethod.methodName);
      if (pluginChainJdbcCallableInfo == null || pluginChainJdbcCallableInfo.func == null) {
        throw new RuntimeException("Error processing this JDBC call.");
      }
      this.pluginChainFuncMap[jdbcMethod.id] = pluginChainJdbcCallableInfo;
    }

    if (jdbcMethod.alwaysUsePipeline || pluginChainJdbcCallableInfo.isSubscribed) {
      // noinspection unchecked
      PluginChainJdbcCallable<T, E> pluginChainFunc = pluginChainJdbcCallableInfo.func;
      if (pluginChainFunc == null) {
        throw new RuntimeException("Error processing this JDBC call.");
      }
      return pluginChainFunc.call(pluginPipeline, jdbcMethodFunc, pluginToSkip);
    } else {
      return jdbcMethodFunc.call();
    }
  }


  protected <T, E extends Exception> T executeWithTelemetry(
      final @NonNull JdbcCallable<T, E> execution,
      final @NonNull String pluginName) throws E {

    final TelemetryContext context = this.telemetryFactory.openTelemetryContext(
        pluginName, TelemetryTraceLevel.NESTED);

    try {
      return execution.call();
    } finally {
      if (context != null) {
        context.closeContext();
      }
    }
  }

  protected <T, E extends Exception> @Nullable PluginChainJdbcCallableInfo<T, E> makePluginChainFunc(
      final @NonNull String methodName) {

    PluginChainJdbcCallable<T, E> pluginChainFunc = null;
    boolean isSubscribed = false; // true when any plugin (except Default Plugin) has subscription on the method

    for (int i = this.plugins.size() - 1; i >= 0; i--) {
      final ConnectionPlugin plugin = this.plugins.get(i);
      final Set<String> pluginSubscribedMethods = plugin.getSubscribedMethods();
      final String pluginName = pluginNameByClass.getOrDefault(plugin.getClass(), plugin.getClass().getSimpleName());
      final boolean isPluginSubscribed = pluginSubscribedMethods.contains(JdbcMethod.ALL.methodName)
          || pluginSubscribedMethods.contains(methodName);
      isSubscribed |= isPluginSubscribed && !(plugin instanceof DefaultConnectionPlugin);

      if (isPluginSubscribed) {
        if (pluginChainFunc == null) {
          // This case is for DefaultConnectionPlugin that always terminates the list of plugins.
          // Default plugin can't be skipped.
          pluginChainFunc = (pipelineFunc, jdbcFunc, pluginToSkip) ->
              executeWithTelemetry(() -> pipelineFunc.call(plugin, jdbcFunc), pluginName);
        } else {
          final PluginChainJdbcCallable<T, E> finalPluginChainFunc = pluginChainFunc;
          pluginChainFunc = (pipelineFunc, jdbcFunc, pluginToSkip) -> {
            if (pluginToSkip == plugin) {
              return finalPluginChainFunc.call(pipelineFunc, jdbcFunc, pluginToSkip);
            } else {
              return executeWithTelemetry(
                  () -> pipelineFunc.call(
                      plugin,
                      () -> finalPluginChainFunc.call(pipelineFunc, jdbcFunc, pluginToSkip)),
                  pluginName);
            }
          };
        }
      }
    }
    return new PluginChainJdbcCallableInfo<>(pluginChainFunc, isSubscribed);
  }

  protected <E extends Exception> void notifySubscribedPlugins(
      final String methodName,
      final NotifyPluginPipeline<E> pluginPipeline,
      final @Nullable ConnectionPlugin skipNotificationForThisPlugin)
      throws E {

    if (pluginPipeline == null) {
      throw new IllegalArgumentException("pluginPipeline");
    }

    for (final ConnectionPlugin plugin : this.plugins) {
      if (plugin == skipNotificationForThisPlugin) {
        continue;
      }
      final Set<String> pluginSubscribedMethods = plugin.getSubscribedMethods();
      final boolean isSubscribed =
          pluginSubscribedMethods.contains(JdbcMethod.ALL.methodName)
              || pluginSubscribedMethods.contains(methodName);

      if (isSubscribed) {
        pluginPipeline.call(plugin);
      }
    }
  }

  public TelemetryFactory getTelemetryFactory() {
    return this.telemetryFactory;
  }

  public boolean mustUsePipeline(final JdbcMethod jdbcMethod) {
    @SuppressWarnings("rawtypes")
    PluginChainJdbcCallableInfo pluginChainJdbcCallableInfo = this.pluginChainFuncMap[jdbcMethod.id];
    return jdbcMethod.alwaysUsePipeline
        || pluginChainJdbcCallableInfo == null
        || pluginChainJdbcCallableInfo.isSubscribed
        || this.isTelemetryInUse;
  }

  public <T, E extends Exception> T execute(
      final Class<T> resultType,
      final Class<E> exceptionClass,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object[] jdbcMethodArgs)
      throws E {
    return executeWithSubscribedPlugins(
        jdbcMethod,
        (plugin, func) ->
            plugin.execute(
                resultType, exceptionClass, methodInvokeOn, jdbcMethod.methodName, func, jdbcMethodArgs),
        jdbcMethodFunc,
        null);
  }

  /**
   * Establishes a connection to the given host using the given driver protocol and properties. If a
   * non-default {@link ConnectionProvider} has been set with
   * {@link Driver#setCustomConnectionProvider(ConnectionProvider)} and
   * {@link ConnectionProvider#acceptsUrl(String, HostSpec, Properties)} returns true for the given
   * protocol, host, and properties, the connection will be created by the non-default
   * ConnectionProvider. Otherwise, the connection will be created by the default
   * ConnectionProvider. The default ConnectionProvider will be {@link DriverConnectionProvider} for
   * connections requested via the {@link java.sql.DriverManager} and
   * {@link DataSourceConnectionProvider} for connections requested via an
   * {@link software.amazon.jdbc.ds.AwsWrapperDataSource}.
   *
   * @param driverProtocol      the driver protocol that should be used to establish the connection
   * @param hostSpec            the host details for the desired connection
   * @param props               the connection properties
   * @param isInitialConnection a boolean indicating whether the current {@link Connection} is
   *                            establishing an initial physical connection to the database or has
   *                            already established a physical connection in the past
   * @param pluginToSkip        the plugin that needs to be skipped while executing this pipeline
   * @return a {@link Connection} to the requested host
   * @throws SQLException if there was an error establishing a {@link Connection} to the requested
   *                      host
   */
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {

    TelemetryContext context = this.telemetryFactory.openTelemetryContext(
        "connect", TelemetryTraceLevel.NESTED);

    try {
      return executeWithSubscribedPlugins(
          JdbcMethod.CONNECT,
          (plugin, func) ->
              plugin.connect(driverProtocol, hostSpec, props, isInitialConnection, func),
          () -> {
            throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, "Shouldn't be called.");
          },
          pluginToSkip);
    } catch (final SQLException | RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, e);
    } finally {
      if (context != null) {
        context.closeContext();
      }
    }
  }

  /**
   * Establishes a connection to the given host using the given driver protocol and properties. This
   * call differs from {@link ConnectionPlugin#connect} in that the default
   * {@link ConnectionProvider} will be used to establish the connection even if a non-default
   * ConnectionProvider has been set via {@link Driver#setCustomConnectionProvider(ConnectionProvider)}.
   * The default ConnectionProvider will be {@link DriverConnectionProvider} for connections
   * requested via the {@link java.sql.DriverManager} and {@link DataSourceConnectionProvider} for
   * connections requested via an {@link software.amazon.jdbc.ds.AwsWrapperDataSource}.
   *
   * @param driverProtocol      the driver protocol that should be used to establish the connection
   * @param hostSpec            the host details for the desired connection
   * @param props               the connection properties
   * @param isInitialConnection a boolean indicating whether the current {@link Connection} is
   *                            establishing an initial physical connection to the database or has
   *                            already established a physical connection in the past
   * @param pluginToSkip        the plugin that needs to be skipped while executing this pipeline
   * @return a {@link Connection} to the requested host
   * @throws SQLException if there was an error establishing a {@link Connection} to the requested
   *                      host
   */
  public Connection forceConnect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {

    try {
      return executeWithSubscribedPlugins(
          JdbcMethod.FORCECONNECT,
          (plugin, func) ->
              plugin.forceConnect(driverProtocol, hostSpec, props, isInitialConnection, func),
          () -> {
            throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, "Shouldn't be called.");
          },
          pluginToSkip);
    } catch (SQLException | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, e);
    }
  }

  /**
   * Returns a boolean indicating if the available {@link ConnectionProvider} or
   * {@link ConnectionPlugin} instances implement the selection of a host with the requested role
   * and strategy via {@link #getHostSpecByStrategy}.
   *
   * @param role     the desired host role
   * @param strategy the strategy that should be used to pick a host (eg "random")
   * @return true if the available {@link ConnectionProvider} or {@link ConnectionPlugin} instances
   *     support the selection of a host with the requested role and strategy via
   *     {@link #getHostSpecByStrategy}. Otherwise, return false.
   * @throws SQLException if there's error processing this method
   */
  public boolean acceptsStrategy(@Nullable HostRole role, String strategy) throws SQLException {
    try {
      for (ConnectionPlugin plugin : this.plugins) {
        Set<String> pluginSubscribedMethods = plugin.getSubscribedMethods();
        boolean isSubscribed =
            pluginSubscribedMethods.contains(JdbcMethod.ALL.methodName)
                || pluginSubscribedMethods.contains(JdbcMethod.ACCEPTSSTRATEGY.methodName);

        if (isSubscribed) {
          if (plugin.acceptsStrategy(role, strategy)) {
            return true;
          }
        }
      }

      return false;
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, e);
    }
  }

  /**
   * Selects a {@link HostSpec} with the requested role from available hosts using the requested
   * strategy. {@link #acceptsStrategy} should be called first to evaluate if the available
   * {@link ConnectionProvider} or {@link ConnectionPlugin} instances support the selection of a
   * host with the requested role and strategy.
   *
   * @param role     the desired role of the host - either a writer or a reader
   * @param strategy the strategy that should be used to select a {@link HostSpec} from the
   *                 available hosts (eg "random")
   * @return a {@link HostSpec} with the requested role
   * @throws SQLException                  if the available hosts do not contain any hosts matching
   *                                       the requested role or an error occurs while selecting a
   *                                       host
   * @throws UnsupportedOperationException if the available {@link ConnectionProvider} or
   *                                       {@link ConnectionPlugin} instances do not support the
   *                                       requested strategy
   */
  public HostSpec getHostSpecByStrategy(@Nullable HostRole role, String strategy)
      throws SQLException, UnsupportedOperationException {
    return getHostSpecByStrategy(null, role, strategy);
  }

  public HostSpec getHostSpecByStrategy(@Nullable List<HostSpec> hosts, @Nullable HostRole role, String strategy)
      throws SQLException, UnsupportedOperationException {
    // Tracks whether any plugin understood the strategy. A plugin that understands it but finds no
    // eligible host returns null instead of throwing, so without this flag the two outcomes are
    // indistinguishable and both get reported as an unsupported strategy.
    boolean strategyAccepted = false;
    try {
      for (ConnectionPlugin plugin : this.plugins) {
        Set<String> pluginSubscribedMethods = plugin.getSubscribedMethods();
        boolean isSubscribed =
            pluginSubscribedMethods.contains(JdbcMethod.ALL.methodName)
                || pluginSubscribedMethods.contains(JdbcMethod.GETHOSTSPECBYSTRATEGY.methodName);

        if (isSubscribed) {
          try {
            final HostSpec host = hosts == null
                ? plugin.getHostSpecByStrategy(role, strategy)
                : plugin.getHostSpecByStrategy(hosts, role, strategy);

            strategyAccepted = true;
            if (host != null) {
              return host;
            }
          } catch (UnsupportedOperationException e) {
            // This plugin does not support the provided strategy, ignore the exception and move on
          }
        }
      }

      if (!strategyAccepted) {
        throw new UnsupportedOperationException(Messages.get(
            "ConnectionPluginManager.unsupportedHostSelectorStrategy", new Object[] {strategy}));
      }
    } catch (Exception e) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, e);
    }

    // Every plugin that understands the strategy reported no host: nothing in the current host list
    // carries the requested role and is available. Reported separately from an unsupported strategy
    // so that a host list with no host in the requested role is not mistaken for a bad strategy name.
    throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, Messages.get(
        "ConnectionPluginManager.noHostMatchingStrategy",
        new Object[] {
            strategy,
            role == null ? "any" : role.toString(),
            hosts == null ? "<current host list>" : LogUtils.logTopology(hosts, "")}));
  }

  public void initHostProvider(
      final String driverProtocol,
      final String initialUrl,
      final Properties props,
      final HostListProviderService hostListProviderService)
      throws SQLException {
    TelemetryContext context = this.telemetryFactory.openTelemetryContext(
        "initHostProvider", TelemetryTraceLevel.NESTED);

    try {
      executeWithSubscribedPlugins(
          JdbcMethod.INITHOSTPROVIDER,
          (PluginPipeline<Void, SQLException>)
              (plugin, func) -> {
                plugin.initHostProvider(
                    driverProtocol, initialUrl, props, hostListProviderService, func);
                return null;
              },
          () -> {
            throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, "Shouldn't be called.");
          },
          null);
    } finally {
      if (context != null) {
        context.closeContext();
      }
    }
  }

  public EnumSet<OldConnectionSuggestedAction> notifyConnectionChanged(
      final @NonNull EnumSet<NodeChangeOptions> changes,
      final @Nullable ConnectionPlugin skipNotificationForThisPlugin) {

    final EnumSet<OldConnectionSuggestedAction> result =
        EnumSet.noneOf(OldConnectionSuggestedAction.class);

    notifySubscribedPlugins(
        JdbcMethod.NOTIFYCONNECTIONCHANGED.methodName,
        (plugin) -> {
          final OldConnectionSuggestedAction pluginOpinion = plugin.notifyConnectionChanged(changes);
          result.add(pluginOpinion);
          return null;
        },
        skipNotificationForThisPlugin);

    return result;
  }

  public void notifyNodeListChanged(final @NonNull Map<String, EnumSet<NodeChangeOptions>> changes) {

    notifySubscribedPlugins(
        JdbcMethod.NOTIFYNODELISTCHANGED.methodName,
        (plugin) -> {
          plugin.notifyNodeListChanged(changes);
          return null;
        },
        null);
  }

  /**
   * Release all dangling resources held by the connection plugins associated with a single
   * connection.
   */
  public void releaseResources() {
    LOGGER.finest(() -> Messages.get("ConnectionPluginManager.releaseResources"));

    // This step allows all connection plugins a chance to clean up any dangling resources or
    // perform any
    // last tasks before shutting down.

    this.plugins.forEach(
        (plugin) -> {
          if (plugin instanceof CanReleaseResources) {
            ((CanReleaseResources) plugin).releaseResources();
          }
        });
  }

  // Checker Framework: this overrides java.sql.Wrapper.unwrap, whose JDK signature is
  // non-null, but this implementation returns null when no matching wrapper is found.
  // An override cannot widen the inherited non-null return to @Nullable, so suppress here.
  @Override
  @SuppressWarnings("return")
  public <T> @Nullable T unwrap(Class<T> iface) throws SQLException {
    if (iface == ConnectionPluginManager.class) {
      return iface.cast(this);
    }

    if (this.plugins == null) {
      return null;
    }

    for (ConnectionPlugin p : this.plugins) {
      if (iface.isAssignableFrom(p.getClass())) {
        return iface.cast(p);
      }
    }

    return null;
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    if (this.plugins == null) {
      return false;
    }

    for (ConnectionPlugin p : this.plugins) {
      if (iface.isAssignableFrom(p.getClass())) {
        return true;
      }
    }
    return false;
  }

  public @NonNull ConnectionProvider getDefaultConnProvider() {
    return this.defaultConnProvider;
  }

  public @Nullable ConnectionProvider getEffectiveConnProvider() {
    return this.effectiveConnProvider;
  }

  @Override
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    if (this.plugins != null) {
      List<Pair<String, Object>> pluginsState = new ArrayList<>();
      for (int i = 0; i <= this.plugins.size() - 1; i++) {
        ConnectionPlugin plugin = this.plugins.get(i);
        List<Pair<String, Object>> pluginState = plugin.getSnapshotState();
        String pluginName = plugin.getClass().getName();
        if (pluginState != null) {
          pluginsState.add(Pair.create(pluginName, pluginState));
        } else {
          pluginsState.add(Pair.create(pluginName, "(blank)"));
        }
      }
      if (!pluginsState.isEmpty()) {
        state.add(Pair.create("plugins", pluginsState));
      }
    }
    WrapperUtils.addSnapshotState(state, "defaultConnProvider", this.defaultConnProvider, true);
    WrapperUtils.addSnapshotState(state, "effectiveConnProvider", this.effectiveConnProvider, true);
    return state;
  }

  protected interface PluginPipeline<T, E extends Exception> {

    T call(final @NonNull ConnectionPlugin plugin, final @NonNull JdbcCallable<T, E> jdbcMethodFunc) throws E;
  }

  /**
   * Pipeline used by the notify* methods. Unlike {@link PluginPipeline}, notifications do not
   * continue a JDBC call down a chain, so there is no continuation function to pass along.
   */
  protected interface NotifyPluginPipeline<E extends Exception> {

    @Nullable Void call(final @NonNull ConnectionPlugin plugin) throws E;
  }

  protected interface PluginChainJdbcCallable<T, E extends Exception> {

    T call(
        final @NonNull PluginPipeline<T, E> pipelineFunc,
        final @NonNull JdbcCallable<T, E> jdbcMethodFunc,
        final @Nullable ConnectionPlugin pluginToSkip) throws E;
  }

  protected static class PluginChainJdbcCallableInfo<T, E extends Exception> {

    private final @Nullable PluginChainJdbcCallable<T, E> func;
    public final boolean isSubscribed;

    public PluginChainJdbcCallableInfo(@Nullable PluginChainJdbcCallable<T, E> func, boolean isSubscribed) {
      this.func = func;
      this.isSubscribed = isSubscribed;
    }
  }
}
