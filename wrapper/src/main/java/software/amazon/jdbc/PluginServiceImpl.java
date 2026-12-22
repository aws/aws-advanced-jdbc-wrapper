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
import software.amazon.jdbc.dialect.DialectManager;
import software.amazon.jdbc.dialect.DialectProvider;
import software.amazon.jdbc.dialect.HostListProviderSupplier;
import software.amazon.jdbc.exceptions.ExceptionManager;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.hostlistprovider.HostListProvider;
import software.amazon.jdbc.hostlistprovider.HostListProviderService;
import software.amazon.jdbc.plugin.TrackedConnectionList;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.states.SessionStateService;
import software.amazon.jdbc.states.SessionStateServiceImpl;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.ConnectionUrlParser;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.ResourceLock;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.Utils;
import software.amazon.jdbc.util.storage.CacheMap;

public class PluginServiceImpl extends AbstractPluginService implements PluginService, CanReleaseResources,
    HostListProviderService, PluginManagerService, Wrapper {

  private static final Logger LOGGER = Logger.getLogger(PluginServiceImpl.class.getName());
  protected static final long DEFAULT_HOST_AVAILABILITY_CACHE_EXPIRE_NANO = TimeUnit.MINUTES.toNanos(5);

  protected static final CacheMap<String, HostAvailability> hostAvailabilityExpiringCache = new CacheMap<>();

  protected Connection currentConnection;
  protected @Nullable HostSpec currentHostSpec;
  protected @Nullable HostSpec routedHostSpec;
  private volatile boolean isXaTransactionActive;
  private boolean isDialectConfirmed;
  protected final DialectProvider dialectProvider;

  protected final SessionStateService sessionStateService;

  protected final ResourceLock connectionSwitchLock = new ResourceLock();
  protected TrackedConnectionList.@Nullable Node trackedConnectionNode = null;

  // JDBC call context members
  protected @Nullable Boolean pooledConnection = null;
  protected final PluginCallContext callContext = new PluginCallContext();

  public PluginServiceImpl(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull String originalUrl,
      final @NonNull String targetDriverProtocol,
      final @NonNull TargetDriverDialect targetDriverDialect)
      throws SQLException {

    this(
        servicesContainer,
        new ExceptionManager(),
        props,
        originalUrl,
        targetDriverProtocol,
        null,
        targetDriverDialect,
        null,
        null);
  }

  public PluginServiceImpl(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull Properties props,
      final @NonNull String originalUrl,
      final @NonNull String targetDriverProtocol,
      final @NonNull TargetDriverDialect targetDriverDialect,
      final @Nullable ConfigurationProfile configurationProfile) throws SQLException {
    this(
        servicesContainer,
        new ExceptionManager(),
        props,
        originalUrl,
        targetDriverProtocol,
        null,
        targetDriverDialect,
        configurationProfile,
        null);
  }

  // Checker Framework: passes a partially-initialized 'this' to DialectManager and
  // SessionStateServiceImpl, which only store the reference for later use and do not
  // dereference PluginService fields during construction. Safe to suppress here.
  @SuppressWarnings({"argument", "assignment"})
  public PluginServiceImpl(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull ExceptionManager exceptionManager,
      final @NonNull Properties props,
      final @NonNull String originalUrl,
      final @NonNull String targetDriverProtocol,
      final @Nullable DialectProvider dialectProvider,
      final @NonNull TargetDriverDialect targetDriverDialect,
      final @Nullable ConfigurationProfile configurationProfile,
      final @Nullable SessionStateService sessionStateService) throws SQLException {
    super(
        servicesContainer,
        exceptionManager,
        props,
        originalUrl,
        targetDriverProtocol,
        targetDriverDialect,
        configurationProfile,
        hostAvailabilityExpiringCache);
    this.dialectProvider = dialectProvider != null ? dialectProvider : new DialectManager(this);

    this.sessionStateService = sessionStateService != null
        ? sessionStateService
        : new SessionStateServiceImpl(this, this.props);

    final Dialect profileDialect =
        this.configurationProfile != null ? this.configurationProfile.getDialect() : null;
    if (profileDialect != null) {
      this.dialect = profileDialect;
      this.isDialectConfirmed = true;
    } else {
      this.dialect = this.dialectProvider.getDialect(this.driverProtocol, this.originalUrl, this.props);
      this.isDialectConfirmed = this.dialectProvider.isConfirmedDialect();
    }
  }

  @Override
  public Connection getCurrentConnection() {
    return this.currentConnection;
  }

  @Override
  public HostSpec getCurrentHostSpec() {
    if (this.currentHostSpec == null) {
      this.currentHostSpec = this.initialConnectionHostSpec;

      if (this.currentHostSpec == null) {
        final List<HostSpec> allHosts = this.getAllHosts();
        if (allHosts.isEmpty()) {
          throw new RuntimeException(Messages.get("PluginServiceImpl.hostListEmpty"));
        }

        final HostSpec writerHostSpec = Utils.getWriter(allHosts);
        final List<HostSpec> allowedHosts = this.getHosts();
        if (writerHostSpec == null
            || !Utils.containsHostAndPort(allowedHosts, writerHostSpec.getHostAndPort())) {
          throw new RuntimeException(
              Messages.get("PluginServiceImpl.currentHostNotAllowed",
                  new Object[] {
                      writerHostSpec == null ? "<null>" : writerHostSpec.getHostAndPort(),
                      LogUtils.logTopology(allowedHosts, "")})
          );
        }

        this.currentHostSpec = writerHostSpec;
      }
      final HostSpec resolved = this.currentHostSpec;
      if (resolved == null) {
        throw new RuntimeException("Current host is undefined.");
      }
      LOGGER.finest(() -> "Set current host to " + resolved);
      return resolved;
    }
    return this.currentHostSpec;
  }

  @Override
  public boolean acceptsStrategy(@Nullable HostRole role, String strategy) throws SQLException {
    return this.pluginManager.acceptsStrategy(role, strategy);
  }

  @Override
  public HostSpec getHostSpecByStrategy(@Nullable HostRole role, String strategy) throws SQLException {
    return this.pluginManager.getHostSpecByStrategy(role, strategy);
  }

  @Override
  public HostSpec getHostSpecByStrategy(List<HostSpec> hosts, @Nullable HostRole role, String strategy)
      throws SQLException {
    return this.pluginManager.getHostSpecByStrategy(hosts, role, strategy);
  }

  @Override
  public void setCurrentConnection(
      final @NonNull Connection connection, final @NonNull HostSpec hostSpec) throws SQLException {

    setCurrentConnection(connection, hostSpec, null);
  }

  @Override
  public EnumSet<NodeChangeOptions> setCurrentConnection(
      final @NonNull Connection connection,
      final @NonNull HostSpec hostSpec,
      final @Nullable ConnectionPlugin skipNotificationForThisPlugin)
      throws SQLException {

    return this.setCurrentConnectionInternal(connection, hostSpec, skipNotificationForThisPlugin, true);
  }

  @Override
  public void setCurrentConnectionWithoutSessionStateTransfer(
      final @NonNull Connection connection, final @NonNull HostSpec hostSpec) throws SQLException {

    this.setCurrentConnectionInternal(connection, hostSpec, null, false);
  }

  private EnumSet<NodeChangeOptions> setCurrentConnectionInternal(
      final @NonNull Connection connection,
      final @NonNull HostSpec hostSpec,
      final @Nullable ConnectionPlugin skipNotificationForThisPlugin,
      final boolean transferSessionState)
      throws SQLException {

    try (ResourceLock ignored = connectionSwitchLock.obtain()) {

      // Last line of defense for XA correctness: a physical connection enlisted in an active XA
      // transaction branch must not be swapped out from under the transaction manager. Plugins are
      // expected to skip (voluntary switches) or fail fast (failover) before reaching this point;
      // this guard only catches a switch that slipped through. A HostSpec-only update (same
      // connection object) and initial establishment (currentConnection == null) are allowed.
      if (this.isXaTransactionActive
          && this.currentConnection != null
          && connection != this.currentConnection) {
        throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR,
            Messages.get("PluginServiceImpl.connectionSwitchDuringXaTransaction"),
            SqlState.ACTIVE_SQL_TRANSACTION.getState());
      }

      if (this.currentConnection == null) {
        // setting up an initial connection

        this.currentConnection = connection;
        this.currentHostSpec = hostSpec;
        this.sessionStateService.reset();

        this.servicesContainer.getImportantEventService().registerEvent(
            () -> "Current initial connection set to " + connection + ", " + hostSpec);

        final EnumSet<NodeChangeOptions> changes = EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION);
        this.pluginManager.notifyConnectionChanged(changes, skipNotificationForThisPlugin);

        return changes;

      } else {
        // update an existing connection

        // currentHostSpec is always set together with currentConnection (see the
        // initial-connection branch above), so it is non-null here.
        final HostSpec currentHostSpec = this.currentHostSpec;
        if (currentHostSpec == null) {
          throw new IllegalStateException(Messages.get("PluginServiceImpl.hostListEmpty"));
        }
        final EnumSet<NodeChangeOptions> changes = compare(this.currentConnection, currentHostSpec,
            connection, hostSpec);

        if (!changes.isEmpty()) {

          final Connection oldConnection = this.currentConnection;
          final boolean isInTransaction = this.isInTransaction;
          this.sessionStateService.begin();

          try {
            this.currentConnection = connection;
            this.currentHostSpec = hostSpec;
            this.trackedConnectionNode = null;

            this.servicesContainer.getImportantEventService().registerEvent(
                () -> "Current connection set to " + connection + ", " + hostSpec);

            // A HostSpec-only update on the same connection must not re-apply session state: the state
            // is already on that connection, and the transfer may toggle autocommit on it.
            if (changes.contains(NodeChangeOptions.CONNECTION_OBJECT_CHANGED)) {
              if (transferSessionState) {
                this.sessionStateService.applyCurrentSessionState(connection);
              } else {
                this.sessionStateService.onSwitchWithoutSessionStateTransfer(connection);
              }
            }
            this.setInTransaction(false);

            if (isInTransaction && PropertyDefinition.ROLLBACK_ON_SWITCH.getBoolean(this.props)) {
              try {
                oldConnection.rollback();
              } catch (final SQLException e) {
                // Ignore any exception
              }
            }

            final EnumSet<OldConnectionSuggestedAction> pluginOpinions = this.pluginManager.notifyConnectionChanged(
                changes, skipNotificationForThisPlugin);

            final boolean shouldCloseConnection =
                changes.contains(NodeChangeOptions.CONNECTION_OBJECT_CHANGED)
                    && !oldConnection.isClosed()
                    && !pluginOpinions.contains(OldConnectionSuggestedAction.PRESERVE);

            if (shouldCloseConnection) {
              try {
                this.sessionStateService.applyPristineSessionState(oldConnection);
              } catch (final SQLException e) {
                // Ignore any exception
              }

              try {
                oldConnection.close();
              } catch (final SQLException e) {
                // Ignore any exception
              }
            }
          } finally {
            this.sessionStateService.complete();
          }
        }
        return changes;
      }
    }
  }

  @Override
  public @Nullable HostSpec getRoutedHostSpec() {
    return this.routedHostSpec;
  }

  @Override
  public void setRoutedHostSpec(final @Nullable HostSpec routedHostSpec) {
    this.routedHostSpec = routedHostSpec;
  }

  protected EnumSet<NodeChangeOptions> compare(
      final @NonNull Connection connA,
      final @NonNull HostSpec hostSpecA,
      final @NonNull Connection connB,
      final @NonNull HostSpec hostSpecB) {

    final EnumSet<NodeChangeOptions> changes = EnumSet.noneOf(NodeChangeOptions.class);

    if (connA != connB) {
      changes.add(NodeChangeOptions.CONNECTION_OBJECT_CHANGED);
    }

    changes.addAll(compare(hostSpecA, hostSpecB));
    return changes;
  }

  @Override
  public void setAvailability(final @NonNull HostSpec hostSpec, final @NonNull HostAvailability availability) {

    final List<HostSpec> hostsToChange = this.getAllHosts().stream()
        .filter((host) -> {
          final String hostId = hostSpec.getHostId();
          return (hostId != null && hostId.equals(host.getHostId()))
              || (hostSpec.getHost() != null && hostSpec.getHost().equalsIgnoreCase(host.getHost()));
        })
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
    final Connection currentConnection = this.currentConnection;
    if (currentConnection == null) {
      return null;
    }

    final Boolean driverState = this.targetDriverDialect.isInTransaction(currentConnection);
    // A target driver that does not expose its transaction state, or a connection already closed.
    // Fall back to what the wrapper inferred from the SQL and the JDBC calls it has seen.
    return driverState != null ? driverState : this.isInTransaction;
  }

  @Override
  public boolean isXaTransactionActive() {
    return this.isXaTransactionActive;
  }

  @Override
  public void setXaTransactionActive(final boolean active) {
    this.isXaTransactionActive = active;
  }

  @Override
  public boolean isDialectConfirmed() {
    return this.isDialectConfirmed;
  }

  @Override
  public boolean forceRefreshHostList(final boolean verifyTopology, final long timeoutMs)
      throws SQLException {

    final HostListProvider hostListProvider = this.getHostListProvider();
    try {
      final @Nullable List<HostSpec> updatedHostList = hostListProvider.forceRefresh(verifyTopology, timeoutMs);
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
    return this.connect(hostSpec, props, null);
  }

  @Override
  public Connection connect(
      final HostSpec hostSpec,
      final Properties props,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {
    return this.pluginManager.connect(
        this.driverProtocol, hostSpec, props, this.currentConnection == null, pluginToSkip);
  }

  @Override
  public Connection forceConnect(
      final HostSpec hostSpec,
      final Properties props,
      final @Nullable ConnectionPlugin pluginToSkip)
      throws SQLException {
    return this.pluginManager.forceConnect(
        this.driverProtocol, hostSpec, props, this.currentConnection == null, pluginToSkip);
  }

  @Override
  public void releaseResources() {
    LOGGER.finest(() -> Messages.get("PluginServiceImpl.releaseResources"));

    try {
      if (this.currentConnection != null && !this.currentConnection.isClosed()) {
        this.currentConnection.close();
      }
    } catch (final SQLException e) {
      // Ignore an exception
    }

    if (this.hostListProvider != null && this.hostListProvider instanceof CanReleaseResources) {
      final CanReleaseResources canReleaseResourcesObject = (CanReleaseResources) this.hostListProvider;
      canReleaseResourcesObject.releaseResources();
    }
  }

  public void updateDialect(final @NonNull Connection connection) throws SQLException {
    final Dialect originalDialect = this.dialect;
    this.dialect = this.dialectProvider.getDialect(
        this.originalUrl,
        this.initialConnectionHostSpec,
        connection);
    this.isDialectConfirmed = true;
    if (originalDialect == this.dialect) {
      return;
    }

    updateHostListProvider();
  }

  protected void updateHostListProvider() throws SQLException {
    final HostListProviderSupplier supplier = this.dialect.getHostListProviderSupplier();
    this.setHostListProvider(supplier.getProvider(this.props, this.originalUrl, this.servicesContainer));
    this.refreshHostList();
  }

  @Override
  public @Nullable HostSpec identifyConnection(Connection connection) throws SQLException {
    try {
      Pair<@Nullable String, @Nullable String> instanceIds = this.dialect.getHostId(connection);
      if (instanceIds == null) {
        return null;
      }

      @Nullable List<HostSpec> topology = this.hostListProvider.refresh();
      if (topology == null) {
        topology = this.hostListProvider.forceRefresh();
      }

      if (topology == null) {
        return null;
      }

      final @Nullable String instanceId = instanceIds.getValue1();
      final @Nullable String instanceName = instanceIds.getValue2();
      return topology.stream()
          .filter(host -> Objects.equals(instanceId, host.getHostId())
              || Objects.equals(instanceName, host.getHost()))
          .findAny()
          .orElse(null);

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
    return this.sessionStateService;
  }

  @Override
  public PluginCallContext getCallContext() {
    return this.callContext;
  }

  public static void clearCache() {
    hostAvailabilityExpiringCache.clear();
  }

  @Override
  public @Nullable Boolean isPooledConnection() {
    return this.pooledConnection;
  }

  @Override
  public void setIsPooledConnection(@Nullable Boolean isPooledConnection) {
    this.pooledConnection = isPooledConnection;
  }

  @Override
  public TrackedConnectionList.@Nullable Node getTrackedConnectionNode() {
    return this.trackedConnectionNode;
  }

  @Override
  public void setTrackedConnectionNode(TrackedConnectionList.@Nullable Node node) {
    this.trackedConnectionNode = node;
  }

  @Override
  public void resetCallContext() {
    this.pooledConnection = null;
    this.callContext.reset();
  }

  // Checker Framework: overrides java.sql.Wrapper.unwrap (non-null JDK signature) but may
  // return null (delegated from ConnectionPluginManager.unwrap). An override cannot widen
  // the inherited non-null return to @Nullable, so suppress here.
  @Override
  @SuppressWarnings("return")
  public <T> @Nullable T unwrap(Class<T> iface) throws SQLException {
    if (iface == PluginService.class) {
      return iface.cast(this);
    }

    return this.pluginManager.unwrap(iface);
  }

  // Checker Framework: snapshot values are intentionally nullable, but the
  // StateSnapshotProvider contract types them as Pair<String, Object> (non-null Object).
  // Fixing this properly means widening that interface to Pair<String, @Nullable Object>
  // across all ~25 implementers - out of scope for this change. Suppress locally.
  @Override
  @SuppressWarnings("type.arguments.not.inferred")
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    PropertyUtils.addSnapshotState(state, "properties", this.props);
    state.add(Pair.create("originalUrl", ConnectionUrlParser.maskUrlPassword(this.originalUrl)));
    state.add(Pair.create("currentConnection",
        this.currentConnection != null ? this.currentConnection.toString() : null));
    state.add(Pair.create("currentHostSpec",
        this.currentHostSpec != null ? this.currentHostSpec.toString() : null));
    state.add(Pair.create("isInTransaction", this.isInTransaction));
    state.add(Pair.create("isXaTransactionActive", this.isXaTransactionActive));
    state.add(Pair.create("dialect", this.dialect != null ? this.dialect.getClass().getName() : null));
    state.add(Pair.create("pooledConnection", this.pooledConnection));
    return state;
  }
}
