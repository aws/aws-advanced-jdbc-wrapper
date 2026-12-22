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
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.exceptions.ExceptionManager;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostavailability.HostAvailabilityStrategyFactory;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.hostlistprovider.StaticHostListProvider;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.HostIdCacheService;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.storage.CacheMap;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

/**
 * Skeletal implementation of {@link PluginService} that holds the method bodies shared by
 * {@link PluginServiceImpl} and {@link PartialPluginService}.
 *
 * <p>The constructor only assigns fields and does not call any method that a subclass can override.
 * Subclasses must assign {@link #dialect} in their own constructors, because {@link PluginServiceImpl} needs
 * {@code this} to create its dialect provider and cannot pass the dialect up through {@code super(...)}.
 *
 * <p>{@link #refreshHostList()} and each subclass's {@code forceRefreshHostList(boolean, long)} call
 * {@link #updateHostAvailability(List)}. Each subclass passes its own static host availability cache to the
 * constructor.
 *
 * <p>{@link #identifyConnection(Connection, HostSpec)} falls back to {@link #identifyConnection(Connection)} when
 * there is no host ID cache service. Each subclass implements the single-argument overload.
 */
abstract class AbstractPluginService implements PluginService, HostListProviderService, PluginManagerService {

  protected static final int DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS = 5000;

  protected final FullServicesContainer servicesContainer;
  protected final ConnectionPluginManager pluginManager;
  protected final Properties props;
  protected final String originalUrl;
  protected final String driverProtocol;
  protected volatile HostListProvider hostListProvider;
  protected List<HostSpec> allHosts = new ArrayList<>();
  protected HostSpec initialConnectionHostSpec;
  protected boolean isInTransaction;
  protected final ExceptionManager exceptionManager;
  protected final @Nullable ExceptionHandler exceptionHandler;
  protected Dialect dialect;
  protected TargetDriverDialect targetDriverDialect;
  protected final @Nullable ConfigurationProfile configurationProfile;
  protected final ConnectionProviderManager connectionProviderManager;
  protected final CacheMap<String, HostAvailability> availabilityCache;

  AbstractPluginService(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull ExceptionManager exceptionManager,
      final @NonNull Properties props,
      final @NonNull String originalUrl,
      final @NonNull String targetDriverProtocol,
      final @NonNull TargetDriverDialect targetDriverDialect,
      final @Nullable ConfigurationProfile configurationProfile,
      final @NonNull CacheMap<String, HostAvailability> availabilityCache) {
    this.servicesContainer = servicesContainer;
    this.pluginManager = servicesContainer.getConnectionPluginManager();
    this.props = props;
    this.originalUrl = originalUrl;
    this.driverProtocol = targetDriverProtocol;
    this.targetDriverDialect = targetDriverDialect;
    this.configurationProfile = configurationProfile;
    this.exceptionManager = exceptionManager;
    this.availabilityCache = availabilityCache;

    this.connectionProviderManager = new ConnectionProviderManager(
        this.pluginManager.getDefaultConnProvider(),
        this.pluginManager.getEffectiveConnProvider());

    this.exceptionHandler = this.configurationProfile != null && this.configurationProfile.getExceptionHandler() != null
        ? this.configurationProfile.getExceptionHandler()
        : null;
  }

  /**
   * Applies the cached availability of each host to the given list. The cache is static and belongs to each
   * subclass, which passes it to the constructor.
   *
   * @param hosts the hosts to update
   */
  void updateHostAvailability(final List<HostSpec> hosts) {
    for (final HostSpec host : hosts) {
      final HostAvailability availability = this.availabilityCache.get(host.getUrl());
      if (availability != null) {
        host.setAvailability(availability);
      }
    }
  }

  public void setInitialConnectionHostSpec(final @NonNull HostSpec initialConnectionHostSpec) {
    this.initialConnectionHostSpec = initialConnectionHostSpec;
  }

  @Override
  public HostSpec getInitialConnectionHostSpec() {
    return this.initialConnectionHostSpec;
  }

  @Override
  public String getOriginalUrl() {
    return this.originalUrl;
  }

  @Override
  public HostRole getHostRole(Connection conn) throws SQLException {
    return this.dialect.getHostRole(conn);
  }

  @Override
  public ConnectionProvider getDefaultConnectionProvider() {
    return this.connectionProviderManager.getDefaultProvider();
  }

  @Deprecated
  @SuppressWarnings("deprecation")
  public boolean isPooledConnectionProvider(HostSpec host, Properties props) {
    final ConnectionProvider connectionProvider =
        this.connectionProviderManager.getConnectionProvider(this.driverProtocol, host, props);
    return (connectionProvider instanceof PooledConnectionProvider);
  }

  @Override
  public String getDriverProtocol() {
    return this.driverProtocol;
  }

  protected EnumSet<NodeChangeOptions> compare(
      final @NonNull HostSpec hostSpecA,
      final @NonNull HostSpec hostSpecB) {

    final EnumSet<NodeChangeOptions> changes = EnumSet.noneOf(NodeChangeOptions.class);

    if (!hostSpecA.getHost().equals(hostSpecB.getHost())
        || hostSpecA.getPort() != hostSpecB.getPort()) {
      changes.add(NodeChangeOptions.HOSTNAME);
    }

    if (hostSpecA.getRole() != hostSpecB.getRole()) {
      if (hostSpecB.getRole() == HostRole.WRITER) {
        changes.add(NodeChangeOptions.PROMOTED_TO_WRITER);
      } else if (hostSpecB.getRole() == HostRole.READER) {
        changes.add(NodeChangeOptions.PROMOTED_TO_READER);
      }
    }

    if (hostSpecA.getAvailability() != hostSpecB.getAvailability()) {
      if (hostSpecB.getAvailability() == HostAvailability.AVAILABLE) {
        changes.add(NodeChangeOptions.WENT_UP);
      } else if (hostSpecB.getAvailability() == HostAvailability.NOT_AVAILABLE) {
        changes.add(NodeChangeOptions.WENT_DOWN);
      }
    }

    if (!changes.isEmpty()) {
      changes.add(NodeChangeOptions.NODE_CHANGED);
    }

    return changes;
  }

  @Override
  public List<HostSpec> getAllHosts() {
    return this.allHosts;
  }

  @Override
  public List<HostSpec> getHosts() {
    AllowedAndBlockedHosts hostPermissions = this.servicesContainer.getStorageService()
        .get(AllowedAndBlockedHosts.class, this.initialConnectionHostSpec.getUrl());
    if (hostPermissions == null) {
      return this.allHosts;
    }

    List<HostSpec> hosts = this.allHosts;
    Set<String> allowedHostIds = hostPermissions.getAllowedHostIds();
    Set<String> blockedHostIds = hostPermissions.getBlockedHostIds();
    HostRole requiredRole = hostPermissions.getRequiredRole();

    if (!Utils.isNullOrEmpty(allowedHostIds)) {
      hosts = hosts.stream()
          .filter((hostSpec -> {
            final String hostId = hostSpec.getHostId();
            return hostId != null && allowedHostIds.contains(hostId);
          }))
          .filter(hostSpec -> requiredRole == null || requiredRole == hostSpec.getRole())
          .collect(Collectors.toList());
    }

    if (!Utils.isNullOrEmpty(blockedHostIds)) {
      hosts = hosts.stream()
          .filter((hostSpec -> {
            final String hostId = hostSpec.getHostId();
            return hostId == null || !blockedHostIds.contains(hostId);
          }))
          .filter(hostSpec -> requiredRole == null || requiredRole == hostSpec.getRole())
          .collect(Collectors.toList());
    }

    return hosts;
  }

  @Override
  public void setInTransaction(final boolean inTransaction) {
    this.isInTransaction = inTransaction;
  }

  @Override
  public @Nullable HostSpec identifyConnection(Connection connection, final @NonNull HostSpec connectionHostSpec)
      throws SQLException {

    final HostIdCacheService hostIdCacheService = this.servicesContainer.getHostIdCacheService();
    if (hostIdCacheService == null) {
      return this.identifyConnection(connection);
    }
    return hostIdCacheService.identifyConnection(connection, connectionHostSpec, this);
  }

  @Override
  public HostListProvider getHostListProvider() {
    return this.hostListProvider;
  }

  @Override
  public void refreshHostList() throws SQLException {
    final List<HostSpec> updatedHostList = this.getHostListProvider().refresh();
    if (!Objects.equals(updatedHostList, this.allHosts)) {
      updateHostAvailability(updatedHostList);
      setNodeList(this.allHosts, updatedHostList);
    }
  }

  @Override
  public void forceRefreshHostList() throws SQLException {
    this.forceRefreshHostList(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS);
  }

  void setNodeList(final @Nullable List<HostSpec> oldHosts,
      final @Nullable List<HostSpec> newHosts) {

    final Map<String, HostSpec> oldHostMap = oldHosts == null
        ? new HashMap<>()
        : oldHosts.stream().collect(Collectors.toMap(HostSpec::getUrl, (value) -> value));

    final Map<String, HostSpec> newHostMap = newHosts == null
        ? new HashMap<>()
        : newHosts.stream().collect(Collectors.toMap(HostSpec::getUrl, (value) -> value));

    final Map<String, EnumSet<NodeChangeOptions>> changes = new HashMap<>();

    for (final Map.Entry<String, HostSpec> entry : oldHostMap.entrySet()) {
      final HostSpec correspondingNewHost = newHostMap.get(entry.getKey());
      if (correspondingNewHost == null) {
        // host deleted
        changes.put(entry.getKey(), EnumSet.of(NodeChangeOptions.NODE_DELETED));
      } else {
        // host maybe changed
        final EnumSet<NodeChangeOptions> hostChanges = compare(entry.getValue(), correspondingNewHost);
        if (!hostChanges.isEmpty()) {
          changes.put(entry.getKey(), hostChanges);
        }
      }
    }

    for (final Map.Entry<String, HostSpec> entry : newHostMap.entrySet()) {
      if (!oldHostMap.containsKey(entry.getKey())) {
        // host added
        changes.put(entry.getKey(), EnumSet.of(NodeChangeOptions.NODE_ADDED));
      }
    }

    // Always publish the new host list, even when no structural change was detected. Measured host
    // details such as weight, CPU utilization and replication lag are carried by freshly created
    // HostSpec objects and are not considered by compare(), so keeping the previous list would make
    // getHosts() report those details indefinitely on a cluster with a stable membership.
    this.allHosts = newHosts != null ? newHosts : new ArrayList<>();

    if (!changes.isEmpty()) {
      this.pluginManager.notifyNodeListChanged(changes);
    }
  }

  @Override
  public boolean isStaticHostListProvider() {
    return this.getHostListProvider() instanceof StaticHostListProvider;
  }

  @Override
  public void setHostListProvider(final HostListProvider hostListProvider) {
    this.hostListProvider = hostListProvider;
  }

  @Override
  public Connection forceConnect(
      final HostSpec hostSpec,
      final Properties props)
      throws SQLException {
    return this.forceConnect(hostSpec, props, null);
  }

  @Override
  public boolean isNetworkException(final Throwable throwable, @Nullable TargetDriverDialect targetDriverDialect) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isNetworkException(throwable, targetDriverDialect);
    }
    return this.exceptionManager.isNetworkException(this.dialect, throwable, targetDriverDialect);
  }

  @Override
  public boolean isNetworkException(final @Nullable String sqlState) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isNetworkException(sqlState);
    }
    return this.exceptionManager.isNetworkException(this.dialect, sqlState);
  }

  @Override
  public boolean isLoginException(final Throwable throwable, @Nullable TargetDriverDialect targetDriverDialect) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isLoginException(throwable, targetDriverDialect);
    }
    return this.exceptionManager.isLoginException(this.dialect, throwable, targetDriverDialect);
  }

  @Override
  public boolean isLoginException(final @Nullable String sqlState) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isLoginException(sqlState);
    }
    return this.exceptionManager.isLoginException(this.dialect, sqlState);
  }

  @Override
  public boolean isReadOnlyConnectionException(@Nullable String sqlState, @Nullable Integer errorCode) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isReadOnlyConnectionException(sqlState, errorCode);
    }
    return this.exceptionManager.isReadOnlyConnectionException(this.dialect, sqlState, errorCode);
  }

  @Override
  public boolean isReadOnlyConnectionException(Throwable throwable, @Nullable TargetDriverDialect targetDriverDialect) {
    if (this.exceptionHandler != null) {
      return this.exceptionHandler.isReadOnlyConnectionException(throwable, targetDriverDialect);
    }
    return this.exceptionManager.isReadOnlyConnectionException(this.dialect, throwable, targetDriverDialect);
  }

  @Override
  public Dialect getDialect() {
    return this.dialect;
  }

  @Override
  public TargetDriverDialect getTargetDriverDialect() {
    return this.targetDriverDialect;
  }

  @Override
  public HostSpecBuilder getHostSpecBuilder() {
    return new HostSpecBuilder(new HostAvailabilityStrategyFactory().create(this.props));
  }

  @Override
  public Properties getProperties() {
    return this.props;
  }

  public TelemetryFactory getTelemetryFactory() {
    return this.pluginManager.getTelemetryFactory();
  }

  public String getTargetName() {
    return this.pluginManager.getDefaultConnProvider().getTargetName();
  }

  public <T> @Nullable T getPlugin(final Class<T> pluginClazz) {
    for (ConnectionPlugin p : this.pluginManager.plugins) {
      if (pluginClazz.isAssignableFrom(p.getClass())) {
        return pluginClazz.cast(p);
      }
    }
    return null;
  }

  public boolean isPluginInUse(final Class<? extends ConnectionPlugin> pluginClazz) {
    try {
      return this.pluginManager.isWrapperFor(pluginClazz);
    } catch (SQLException e) {
      return false;
    }
  }

  @Override
  public boolean evictConnection(final Connection connection) {
    return this.connectionProviderManager.evictConnection(connection);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    if (iface == PluginService.class) {
      return true;
    }

    return this.pluginManager.isWrapperFor(iface);
  }
}
