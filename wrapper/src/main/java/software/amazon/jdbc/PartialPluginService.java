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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.HostListProviderSupplier;
import software.amazon.jdbc.exceptions.ExceptionManager;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.TrackedConnectionList;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.states.SessionStateService;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.storage.CacheMap;

/**
 * A {@link PluginService} containing some methods that are not intended to be called. This class is intended to be used
 * by monitors, which require a {@link PluginService}, but are not expected to need or use some of the methods defined
 * by the {@link PluginService} interface. The methods that are not expected to be called will log a warning or throw an
 * {@link UnsupportedOperationException} when called.
 */
@SuppressWarnings("deprecation")
public class PartialPluginService extends AbstractPluginService implements PluginService, CanReleaseResources,
    HostListProviderService, PluginManagerService {

  private static final Logger LOGGER = Logger.getLogger(PartialPluginService.class.getName());
  protected static final long DEFAULT_HOST_AVAILABILITY_CACHE_EXPIRE_NANO = TimeUnit.MINUTES.toNanos(5);

  protected static final CacheMap<String, HostAvailability> hostAvailabilityExpiringCache = new CacheMap<>();

  protected HostSpec currentHostSpec;

  // The constructor publishes 'this' to the services container (setHostListProviderService, etc.)
  // before the instance is fully initialized; this is intentional and safe here.
  @SuppressWarnings({"argument", "method.invocation"})
  public PartialPluginService(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull ExceptionManager exceptionManager,
      final @NonNull Properties props,
      final @NonNull String originalUrl,
      final @NonNull String targetDriverProtocol,
      final @NonNull TargetDriverDialect targetDriverDialect,
      final @NonNull Dialect dbDialect,
      final @Nullable ConfigurationProfile configurationProfile) throws SQLException {
    super(
        servicesContainer,
        exceptionManager,
        props,
        originalUrl,
        targetDriverProtocol,
        targetDriverDialect,
        configurationProfile,
        hostAvailabilityExpiringCache);
    this.servicesContainer.setHostListProviderService(this);
    this.servicesContainer.setPluginService(this);
    this.servicesContainer.setPluginManagerService(this);

    this.dialect = dbDialect;

    HostListProviderSupplier supplier = this.dialect.getHostListProviderSupplier();
    this.hostListProvider = supplier.getProvider(this.props, this.originalUrl, this.servicesContainer);
  }

  @Override
  public Connection getCurrentConnection() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getCurrentConnection"}));
  }

  // Utils.getWriter may return null; the null-guards in this method preserve prior behavior. The
  // currentHostSpec field is typed @NonNull, so the possibly-null assignment is suppressed.
  @SuppressWarnings("assignment")
  @Override
  public HostSpec getCurrentHostSpec() {
    if (this.currentHostSpec == null) {
      this.currentHostSpec = this.initialConnectionHostSpec;

      if (this.currentHostSpec == null) {
        if (this.getAllHosts().isEmpty()) {
          throw new RuntimeException(Messages.get("PluginServiceImpl.hostListEmpty"));
        }

        this.currentHostSpec = Utils.getWriter(this.getAllHosts());
        final List<HostSpec> allowedHosts = this.getHosts();
        if (!Utils.containsHostAndPort(allowedHosts, this.currentHostSpec.getHostAndPort())) {
          throw new RuntimeException(
              Messages.get("PluginServiceImpl.currentHostNotAllowed",
                  new Object[] {
                      currentHostSpec == null ? "<null>" : currentHostSpec.getHostAndPort(),
                      LogUtils.logTopology(allowedHosts, "")})
          );
        }

        if (this.currentHostSpec == null) {
          this.currentHostSpec = this.getHosts().get(0);
        }
      }
      if (this.currentHostSpec == null) {
        throw new RuntimeException("Current host is undefined.");
      }
      LOGGER.finest(() -> "Set current host to " + this.currentHostSpec);
    }
    return this.currentHostSpec;
  }

  @Override
  public boolean acceptsStrategy(@Nullable HostRole role, String strategy) throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"acceptsStrategy"}));
  }

  @Override
  public HostSpec getHostSpecByStrategy(@Nullable HostRole role, String strategy) throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getHostSpecByStrategy"}));
  }

  @Override
  public HostSpec getHostSpecByStrategy(List<HostSpec> hosts, @Nullable HostRole role, String strategy)
      throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getHostSpecByStrategy"}));
  }

  @Override
  public void setCurrentConnection(
      final @NonNull Connection connection, final @NonNull HostSpec hostSpec) throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"setCurrentConnection"}));
  }

  @Override
  public EnumSet<NodeChangeOptions> setCurrentConnection(
      final @NonNull Connection connection,
      final @NonNull HostSpec hostSpec,
      final @Nullable ConnectionPlugin skipNotificationForThisPlugin)
      throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"setCurrentConnection"}));
  }

  @Override
  public @Nullable HostSpec getRoutedHostSpec() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getRoutedHostSpec"}));
  }

  @Override
  public void setRoutedHostSpec(final @Nullable HostSpec routedHostSpec) {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"setRoutedHostSpec"}));
  }

  @Override
  public void setAvailability(final @NonNull HostSpec hostSpec, final @NonNull HostAvailability availability) {

    final List<HostSpec> hostsToChange = this.getAllHosts().stream()
        .filter((host) -> Objects.equals(hostSpec.getHostId(), host.getHostId())
            || hostSpec.getHost().equalsIgnoreCase(host.getHost()))
        .distinct()
        .collect(Collectors.toList());

    if (hostsToChange.isEmpty()) {
      return;
    }

    final Map<String, EnumSet<NodeChangeOptions>> changes = new HashMap<>();
    for (final HostSpec host : hostsToChange) {
      final HostAvailability currentAvailability = host.getAvailability();
      host.setAvailability(availability);
      hostAvailabilityExpiringCache.put(host.getUrl(), availability,
          DEFAULT_HOST_AVAILABILITY_CACHE_EXPIRE_NANO);
      if (currentAvailability != availability) {
        final EnumSet<NodeChangeOptions> hostChanges;
        if (availability == HostAvailability.AVAILABLE) {
          hostChanges = EnumSet.of(NodeChangeOptions.WENT_UP, NodeChangeOptions.NODE_CHANGED);
        } else {
          hostChanges = EnumSet.of(NodeChangeOptions.WENT_DOWN, NodeChangeOptions.NODE_CHANGED);
        }
        changes.put(host.getUrl(), hostChanges);
      }
    }

    if (!changes.isEmpty()) {
      this.pluginManager.notifyNodeListChanged(changes);
    }
  }

  @Override
  public @Nullable Boolean isInTransaction() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"isInTransaction"}));
  }

  @Override
  public boolean isXaTransactionActive() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"isXaTransactionActive"}));
  }

  @Override
  public void setXaTransactionActive(final boolean active) {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"setXaTransactionActive"}));
  }

  @Override
  public boolean isDialectConfirmed() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"isDialectConfirmed"}));
  }

  @Override
  public boolean forceRefreshHostList(final boolean verifyTopology, final long timeoutMs)
      throws SQLException {

    final HostListProvider hostListProvider = this.getHostListProvider();
    try {
      final List<HostSpec> updatedHostList = hostListProvider.forceRefresh(verifyTopology, timeoutMs);
      if (updatedHostList != null) {
        updateHostAvailability(updatedHostList);
        setNodeList(this.allHosts, updatedHostList);
        return true;
      }
    } catch (TimeoutException ex) {
      // do nothing.
      LOGGER.finest(() -> Messages.get("PluginServiceImpl.forceRefreshTimeout", new Object[] {timeoutMs}));
    }
    return false;
  }

  @Override
  public Connection connect(final HostSpec hostSpec, final Properties props) throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"connect"}));
  }

  @Override
  public Connection connect(
      final HostSpec hostSpec,
      final Properties props,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"connect"}));
  }

  @Override
  public Connection forceConnect(
      final HostSpec hostSpec,
      final Properties props,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {
    return this.pluginManager.forceConnect(
        this.driverProtocol, hostSpec, props, true, pluginToSkip);
  }

  @Override
  public void releaseResources() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"releaseResources"}));
  }

  @Override
  public void updateDialect(final @NonNull Connection connection) {
    // do nothing. This method is called after connecting in DefaultConnectionPlugin but the dialect passed to the
    // constructor should already be updated and verified.
  }

  @Override
  public @Nullable HostSpec identifyConnection(Connection connection) throws SQLException {
    try {
      final @Nullable Pair<@Nullable String, @Nullable String> instanceIds =
          this.getDialect().getHostId(connection);
      if (instanceIds == null) {
        throw SqlExceptionFactory.create(
            SqlState.GENERAL_ERROR, Messages.get("PluginServiceImpl.errorIdentifyConnection"));
      }

      @Nullable List<HostSpec> topology = this.hostListProvider.refresh();
      boolean isForcedRefresh = false;
      if (topology == null) {
        topology = this.hostListProvider.forceRefresh();
        isForcedRefresh = true;
      }

      if (topology == null) {
        return null;
      }

      final @Nullable String instanceId = instanceIds.getValue1();
      final @Nullable String instanceName = instanceIds.getValue2();
      HostSpec foundHost = topology
          .stream()
          .filter(host -> Objects.equals(instanceId, host.getHostId())
              || Objects.equals(instanceName, host.getHostId())
              || Objects.equals(instanceName, host.getHost()))
          .findAny()
          .orElse(null);

      if (foundHost == null && !isForcedRefresh) {
        topology = this.hostListProvider.forceRefresh();
        if (topology == null) {
          return null;
        }

        foundHost = topology
            .stream()
            .filter(host -> Objects.equals(instanceId, host.getHostId())
                || Objects.equals(instanceName, host.getHostId())
                || Objects.equals(instanceName, host.getHost()))
            .findAny()
            .orElse(null);
      }

      return foundHost;
    } catch (final TimeoutException e) {
      throw SqlExceptionFactory.create(
          SqlState.TIMEOUT_EXPIRED, Messages.get("PluginServiceImpl.errorIdentifyConnection"), e);
    } catch (final SQLException e) {
      throw SqlExceptionFactory.create(
          SqlState.GENERAL_ERROR, Messages.get("PluginServiceImpl.errorIdentifyConnection"), e);
    }
  }

  @Override
  public @NonNull SessionStateService getSessionStateService() {
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getSessionStateService"}));
  }

  @Override
  public Boolean isPooledConnection() {
    // This service implementation doesn't support call context.
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getSessionStateService"}));
  }

  @Override
  public void setIsPooledConnection(@Nullable Boolean pooledConnection) {
    // This service implementation doesn't support call context.
    // Do nothing.
  }

  @Override
  public PluginCallContext getCallContext() {
    // This service implementation is used by monitoring services and doesn't support call context.
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getCallContext"}));
  }

  @Override
  public TrackedConnectionList.@Nullable Node getTrackedConnectionNode() {
    // This service implementation doesn't support connection tracking.
    return null;
  }

  @Override
  public void setTrackedConnectionNode(TrackedConnectionList.@Nullable Node node) {
    // This service implementation doesn't support connection tracking.
    // Do nothing.
  }

  @Override
  public void resetCallContext() {
    // This service implementation doesn't support call context.
    throw new UnsupportedOperationException(
        Messages.get("PartialPluginService.unexpectedMethodCall", new Object[] {"getSessionStateService"}));
  }

  // Class.cast is @Nullable by its null-in/null-out contract, but 'this' is non-null so the cast
  // result is non-null.
  @SuppressWarnings("return")
  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    if (iface == PluginService.class) {
      return iface.cast(this);
    }

    return this.pluginManager.unwrap(iface);
  }

  public static void clearCache() {
    hostAvailabilityExpiringCache.clear();
  }

  @Override
  public @Nullable List<Pair<String, Object>> getSnapshotState() {
    return null;
  }
}
