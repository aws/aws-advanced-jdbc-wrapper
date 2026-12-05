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
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionProviderManager.ConnectionInitFunc;
import software.amazon.jdbc.authentication.AwsCredentialsManager;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.DialectManager;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPlugin;
import software.amazon.jdbc.plugin.cache.DataLocalCacheConnectionPlugin;
import software.amazon.jdbc.plugin.customendpoint.CustomEndpointMonitorImpl;
import software.amazon.jdbc.plugin.efm.v3.HostMonitorV3Impl;
import software.amazon.jdbc.plugin.limitless.LimitlessRouterServiceImpl;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.profile.DriverConfigurationProfiles;
import software.amazon.jdbc.states.ResetSessionStateOnCloseCallable;
import software.amazon.jdbc.states.TransferSessionStateOnSwitchCallable;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialectManager;
import software.amazon.jdbc.util.ConnectionUrlParser;
import software.amazon.jdbc.util.CoreServicesContainer;
import software.amazon.jdbc.util.DriverImportantEventService;
import software.amazon.jdbc.util.DriverInfo;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.ServiceUtility;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.events.BatchingEventPublisher;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.monitoring.MonitorService;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.DefaultTelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;
import software.amazon.jdbc.wrapper.ConnectionWrapper;

public class Driver implements java.sql.Driver {

  private static final String PROTOCOL_PREFIX = "jdbc:aws-wrapper:";
  private static final Logger PARENT_LOGGER = Logger.getLogger("software.amazon.jdbc");
  private static final Logger LOGGER = Logger.getLogger("software.amazon.jdbc.Driver");
  private static @Nullable Driver registeredDriver;

  private static final AtomicReference<@Nullable ResetSessionStateOnCloseCallable> resetSessionStateOnCloseCallable =
      new AtomicReference<>(null);
  private static final AtomicReference<@Nullable TransferSessionStateOnSwitchCallable>
      transferSessionStateOnSwitchCallable = new AtomicReference<>(null);

  private static final AtomicReference<@Nullable ExceptionHandler> customExceptionHandler =
      new AtomicReference<>(null);

  private static final AtomicReference<@Nullable Dialect> customDialect =
      new AtomicReference<>(null);

  private static final AtomicReference<@Nullable TargetDriverDialect> customTargetDriverDialect =
      new AtomicReference<>(null);

  private static final AtomicReference<@Nullable ConnectionProvider> customConnectionProvider =
      new AtomicReference<>(null);

  private static final AtomicReference<@Nullable ConnectionInitFunc> connectionInitFunc =
      new AtomicReference<>(null);

  static {
    try {
      register();
    } catch (final SQLException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final StorageService storageService;
  private final MonitorService monitorService;
  private final EventPublisher eventPublisher;
  private final ConnectionUrlParser urlParser = new ConnectionUrlParser();

  public Driver() {
    this(CoreServicesContainer.getInstance());
  }

  public Driver(CoreServicesContainer coreServicesContainer) {
    this.storageService = coreServicesContainer.getStorageService();
    this.monitorService = coreServicesContainer.getMonitorService();
    this.eventPublisher = coreServicesContainer.getEventPublisher();
  }

  public static void register() throws SQLException {
    if (isRegistered()) {
      throw new IllegalStateException(
          Messages.get("Driver.alreadyRegistered"));
    }
    final Driver driver = new Driver();
    DriverManager.registerDriver(driver);
    registeredDriver = driver;
  }

  public static void deregister() throws SQLException {
    if (registeredDriver == null) {
      throw new IllegalStateException(
          Messages.get("Driver.notRegistered"));
    }
    DriverManager.deregisterDriver(registeredDriver);
    registeredDriver = null;
  }

  public static boolean isRegistered() {
    if (registeredDriver != null) {
      final List<java.sql.Driver> registeredDrivers = Collections.list(DriverManager.getDrivers());
      for (final java.sql.Driver d : registeredDrivers) {
        if (d == registeredDriver) {
          return true;
        }
      }

      // Driver isn't registered with DriverManager.
      registeredDriver = null;
    }
    return false;
  }

  // java.sql.Driver.connect returns null when the driver does not understand the URL (per the JDBC
  // contract), but the annotated JDK stub types the return as @NonNull; keep @Nullable here.
  @SuppressWarnings("override.return")
  @Override
  public @Nullable Connection connect(final String url, final Properties info) throws SQLException {
    if (!acceptsURL(url)) {
      return null;
    }

    ConnectionUrlParser.parsePropertiesFromUrl(url, info);
    final Properties props = PropertyUtils.copyProperties(info);

    final String databaseName = ConnectionUrlParser.parseDatabaseFromUrl(url);
    if (!StringUtils.isNullOrEmpty(databaseName)) {
      PropertyDefinition.DATABASE.set(props, databaseName);
    }

    // The requested logger level should be applied before any message is logged below, otherwise
    // the driver's own messages are logged with a level the user hasn't asked for.
    LogUtils.applyLoggerLevel(props);

    LOGGER.finest(() -> Messages.get("Driver.openingConnection",
        new Object[] {ConnectionUrlParser.maskUrlPassword(url)}));

    LOGGER.finest(() -> PropertyUtils.logProperties(
        PropertyUtils.maskProperties(props), "Connecting with properties: \n"));

    final String registerPackageNames = PropertyDefinition.SKIP_WRAPPING_FOR_PACKAGES.getString(props);
    if (!StringUtils.isNullOrEmpty(registerPackageNames)) {
      String[] packages = registerPackageNames.split(",");
      for (String packageName : packages) {
        skipWrappingForPackage(packageName);
      }
    }

    final String profileName = PropertyDefinition.PROFILE_NAME.getString(props);
    ConfigurationProfile configurationProfile = null;
    if (!StringUtils.isNullOrEmpty(profileName)) {
      configurationProfile = DriverConfigurationProfiles.getProfileConfiguration(profileName);
      if (configurationProfile != null) {
        PropertyUtils.addProperties(props, configurationProfile.getProperties());
        // The profile may define its own logger level; re-apply it.
        LogUtils.applyLoggerLevel(props);
        if (configurationProfile.getAwsCredentialsProviderHandler() != null) {
          AwsCredentialsManager.setCustomHandler(configurationProfile.getAwsCredentialsProviderHandler());
        }
      } else {
        throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE,
            Messages.get(
                "Driver.configurationProfileNotFound",
                new Object[] {profileName}));
      }
    }

    TelemetryFactory telemetryFactory = new DefaultTelemetryFactory(props);
    TelemetryContext context = telemetryFactory.openTelemetryContext(
        "software.amazon.jdbc.Driver.connect", TelemetryTraceLevel.TOP_LEVEL);

    FullServicesContainer servicesContainer = null;
    try {
      final String driverUrl = url.replaceFirst(PROTOCOL_PREFIX, "jdbc:");

      TargetDriverHelper helper = new TargetDriverHelper();
      java.sql.Driver driver = helper.getTargetDriver(driverUrl, props);

      TargetDriverDialect targetDriverDialect = configurationProfile == null
          ? null
          : configurationProfile.getTargetDriverDialect();

      if (targetDriverDialect == null) {
        final TargetDriverDialectManager targetDriverDialectManager = new TargetDriverDialectManager();
        targetDriverDialect = targetDriverDialectManager.getDialect(driver, props);
      }

      final ConnectionProvider defaultConnectionProvider = new DriverConnectionProvider(driver);

      ConnectionProvider effectiveConnectionProvider = null;
      if (configurationProfile != null) {
        effectiveConnectionProvider = configurationProfile.getConnectionProvider();
      }

      if (PropertyDefinition.CONNECTION_POOL_TYPE.getString(props) != null) {
        ConnectionProvider connectionPoolProvider =
            InternalConnectionPoolService.getInstance().getEffectiveConnectionProvider(props);
        if (connectionPoolProvider != null) {
          effectiveConnectionProvider = connectionPoolProvider;
        }
      }

      String targetDriverProtocol = urlParser.getProtocol(driverUrl);
      servicesContainer = ServiceUtility.getInstance().createStandardServiceContainer(
          this.storageService,
          this.monitorService,
          this.eventPublisher,
          defaultConnectionProvider,
          effectiveConnectionProvider,
          telemetryFactory,
          driverUrl,
          targetDriverProtocol,
          targetDriverDialect,
          props,
          configurationProfile);

      return new ConnectionWrapper(servicesContainer, props, url, targetDriverProtocol, configurationProfile);
    } catch (RuntimeException ex) {
      if (context != null) {
        context.setException(ex);
        context.setSuccess(false);
      }
      throw ex;
    } catch (Exception ex) {
      if (context != null) {
        context.setException(ex);
        context.setSuccess(false);
      }
      throw WrapperUtils.wrapExceptionIfNeeded(
          SQLException.class,
          WrapperUtils.extendWithContext(ex, servicesContainer));
    } finally {
      if (context != null) {
        context.closeContext();
      }
    }
  }

  @Override
  public boolean acceptsURL(final String url) throws SQLException {
    if (url == null) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, Messages.get("Driver.nullUrl"));
    }

    return url.startsWith(PROTOCOL_PREFIX);
  }

  @Override
  public DriverPropertyInfo[] getPropertyInfo(final String url, final Properties info) {
    final Properties copy = new Properties(info);
    final String databaseName = ConnectionUrlParser.parseDatabaseFromUrl(url);
    if (!StringUtils.isNullOrEmpty(databaseName)) {
      PropertyDefinition.DATABASE.set(copy, databaseName);
    }
    ConnectionUrlParser.parsePropertiesFromUrl(url, copy);

    final Collection<AwsWrapperProperty> knownProperties = PropertyDefinition.allProperties();
    final DriverPropertyInfo[] props = new DriverPropertyInfo[knownProperties.size()];
    int i = 0;
    for (final AwsWrapperProperty prop : knownProperties) {
      props[i++] = prop.toDriverPropertyInfo(copy);
    }

    return props;
  }

  @Override
  public int getMajorVersion() {
    return DriverInfo.MAJOR_VERSION;
  }

  @Override
  public int getMinorVersion() {
    return DriverInfo.MINOR_VERSION;
  }

  @Override
  public boolean jdbcCompliant() {
    return false;
  }

  @Override
  public Logger getParentLogger() {
    return PARENT_LOGGER;
  }

  public static void setResetSessionStateOnCloseFunc(final @NonNull ResetSessionStateOnCloseCallable func) {
    resetSessionStateOnCloseCallable.set(func);
  }

  public static void resetResetSessionStateOnCloseFunc() {
    resetSessionStateOnCloseCallable.set(null);
  }

  public static @Nullable ResetSessionStateOnCloseCallable getResetSessionStateOnCloseFunc() {
    return resetSessionStateOnCloseCallable.get();
  }

  public static void setTransferSessionStateOnSwitchFunc(final @NonNull TransferSessionStateOnSwitchCallable func) {
    transferSessionStateOnSwitchCallable.set(func);
  }

  public static void resetTransferSessionStateOnSwitchFunc() {
    transferSessionStateOnSwitchCallable.set(null);
  }

  public static @Nullable TransferSessionStateOnSwitchCallable getTransferSessionStateOnSwitchFunc() {
    return transferSessionStateOnSwitchCallable.get();
  }

  public static void setPrepareHostFunc(final Function<String, String> func) {
    RdsUtils.setPrepareHostFunc(func);
  }

  public static void resetPrepareHostFunc() {
    RdsUtils.resetPrepareHostFunc();
  }

  public static void setCustomExceptionHandler(final ExceptionHandler exceptionHandler) {
    customExceptionHandler.set(exceptionHandler);
  }

  public static @Nullable ExceptionHandler getCustomExceptionHandler() {
    return customExceptionHandler.get();
  }

  public static void resetCustomExceptionHandler() {
    customExceptionHandler.set(null);
  }

  public static void setCustomDialect(final @NonNull Dialect dialect) {
    customDialect.set(dialect);
  }

  public static @Nullable Dialect getCustomDialect() {
    return customDialect.get();
  }

  public static void resetCustomDialect() {
    customDialect.set(null);
  }

  public static void setCustomTargetDriverDialect(final @NonNull TargetDriverDialect targetDriverDialect) {
    customTargetDriverDialect.set(targetDriverDialect);
  }

  public static @Nullable TargetDriverDialect getCustomTargetDriverDialect() {
    return customTargetDriverDialect.get();
  }

  public static void resetCustomTargetDriverDialect() {
    customTargetDriverDialect.set(null);
  }

  /**
   * Setter that can optionally be called to request a non-default {@link ConnectionProvider}. The
   * requested ConnectionProvider will be used to establish future connections unless it does not
   * support a requested URL, in which case the default ConnectionProvider will be used. See
   * {@link ConnectionProvider#acceptsUrl} for more info.
   *
   * @param connProvider the {@link ConnectionProvider} to use to establish new connections
   */
  public static void setCustomConnectionProvider(ConnectionProvider connProvider) {
    customConnectionProvider.set(connProvider);
  }

  public static @Nullable ConnectionProvider getCustomConnectionProvider() {
    return customConnectionProvider.get();
  }

  /**
   * Clears the non-default {@link ConnectionProvider} if it has been set. The default
   * ConnectionProvider will be used if the non-default ConnectionProvider has not been set or has
   * been cleared.
   */
  public static void resetCustomConnectionProvider() {
    customConnectionProvider.set(null);
  }

  public static void setConnectionInitFunc(final @NonNull ConnectionInitFunc func) {
    connectionInitFunc.set(func);
  }

  public static @Nullable ConnectionInitFunc getConnectionInitFunc() {
    return connectionInitFunc.get();
  }

  public static void resetConnectionInitFunc() {
    connectionInitFunc.set(null);
  }

  public static void clearCaches() {
    CoreServicesContainer.getInstance().getStorageService().clearAll();
    RdsUtils.clearCache();
    PluginServiceImpl.clearCache();
    DialectManager.resetEndpointCache();
    CustomEndpointMonitorImpl.clearCache();
    OpenedConnectionTracker.clearCache();
    DataLocalCacheConnectionPlugin.clearCache();
    LimitlessRouterServiceImpl.clearCache();
    RoundRobinHostSelector.clearCache();
  }

  public static void releaseResources() {
    try {
      BlueGreenConnectionPlugin.releaseResources();
    } catch (Throwable ex) {
      LOGGER.log(Level.WARNING, ex, () -> Messages.get("Driver.errorReleasingBlueGreenResources"));
    }
    CoreServicesContainer.getInstance().getMonitorService().releaseResources();
    StorageService storageService = CoreServicesContainer.getInstance().getStorageService();
    if (storageService instanceof CanReleaseResources) {
      ((CanReleaseResources) storageService).releaseResources();
    }
    BatchingEventPublisher.releaseResources();
    OpenedConnectionTracker.releaseResources();
    HostMonitorV3Impl.releaseAbortExecutor();
    ConnectionProviderManager.releaseResources();
    InternalConnectionPoolService.releaseResources();
    HikariPoolsHolder.closeAllPools();
    AwsCredentialsManager.clearReusableProviders();
    clearCaches();
    DriverImportantEventService.clear();
  }

  public static void skipWrappingForType(Class<?> clazz) {
    if (clazz == null) {
      return;
    }
    WrapperUtils.skipWrappingForClasses.add(clazz);
  }

  public static void skipWrappingForPackage(String packageName) {
    if (packageName == null) {
      return;
    }
    WrapperUtils.skipWrappingForPackages.add(packageName.toLowerCase().trim());
  }
}
