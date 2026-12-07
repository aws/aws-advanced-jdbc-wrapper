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

package software.amazon.jdbc.util.monitoring;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostlistprovider.ClusterTopologyMonitorImpl;
import software.amazon.jdbc.hostlistprovider.Topology;
import software.amazon.jdbc.plugin.strategy.fastestresponse.NodeResponseTimeMonitor;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.ExecutorFactory;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.ServiceUtility;
import software.amazon.jdbc.util.WrapperUtils;
import software.amazon.jdbc.util.events.DataAccessEvent;
import software.amazon.jdbc.util.events.Event;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.events.EventSubscriber;
import software.amazon.jdbc.util.events.MonitorStopEvent;
import software.amazon.jdbc.util.storage.ExternallyManagedCache;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

public class MonitorServiceImpl implements MonitorService, EventSubscriber {
  private static final Logger LOGGER = Logger.getLogger(MonitorServiceImpl.class.getName());
  protected static final long DEFAULT_CLEANUP_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  protected static final int MONITOR_STOP_THREADS = 8;
  protected static final long MONITOR_STOP_TIMEOUT_SEC = 30;
  protected static final Map<Class<? extends Monitor>, Supplier<CacheContainer>> defaultSuppliers;

  static {
    Map<Class<? extends Monitor>, Supplier<CacheContainer>> suppliers = new HashMap<>();
    EnumSet<MonitorErrorResponse> recreateOnError = EnumSet.of(MonitorErrorResponse.RECREATE);
    MonitorSettings defaultSettings = new MonitorSettings(
        TimeUnit.MINUTES.toNanos(15), TimeUnit.MINUTES.toNanos(3), recreateOnError);

    suppliers.put(ClusterTopologyMonitorImpl.class, () -> new CacheContainer(defaultSettings, Topology.class));
    suppliers.put(NodeResponseTimeMonitor.class, () -> new CacheContainer(defaultSettings, null));
    defaultSuppliers = Collections.unmodifiableMap(suppliers);
  }

  protected final EventPublisher publisher;
  protected final Map<Class<? extends Monitor>, CacheContainer> monitorCaches = new ConcurrentHashMap<>();
  protected final ScheduledExecutorService cleanupExecutor =
      ExecutorFactory.newSingleThreadScheduledThreadExecutor("msi");
  protected volatile ExecutorService monitorStopExecutor = newMonitorStopExecutor();

  protected static ExecutorService newMonitorStopExecutor() {
    return ExecutorFactory.newFixedThreadPoolWithIdleTimeout(
        MONITOR_STOP_THREADS, 1, TimeUnit.MINUTES, "monitor-stop");
  }

  protected ExecutorService getMonitorStopExecutor() {
    ExecutorService executor = this.monitorStopExecutor;
    if (!executor.isShutdown()) {
      return executor;
    }
    synchronized (this) {
      executor = this.monitorStopExecutor;
      if (executor.isShutdown()) {
        executor = newMonitorStopExecutor();
        this.monitorStopExecutor = executor;
      }
      return executor;
    }
  }

  protected void shutdownMonitorStopExecutor() {
    synchronized (this) {
      this.monitorStopExecutor.shutdownNow();
    }
  }

  public MonitorServiceImpl(EventPublisher publisher) {
    this(DEFAULT_CLEANUP_INTERVAL_NANOS, publisher);
  }

  /**
   * Constructs a MonitorServiceImpl instance, subscribes to the given publisher's data access events, and submits a
   * cleanup thread to supervise submitted monitors.
   *
   * @param cleanupIntervalNanos the interval at which the cleanup thread should check on submitted monitors, in
   *                             nanoseconds.
   * @param publisher            the publisher to subscribe to for data access events.
   */
  // Subscribing this as an event subscriber and scheduling the cleanup task are both safe to do
  // here: the subscriber callbacks and the cleanup task only run after construction completes. The
  // checker cannot see this, hence the localized suppression of the under-initialization warnings.
  @SuppressWarnings({"method.invocation", "argument"})
  public MonitorServiceImpl(long cleanupIntervalNanos, EventPublisher publisher) {
    this.publisher = publisher;
    this.publisher.subscribe(this,
        new HashSet<>(Arrays.asList(DataAccessEvent.class, MonitorStopEvent.class)));
    initCleanupThread(cleanupIntervalNanos);
  }

  protected void initCleanupThread(long cleanupIntervalNanos) {
    cleanupExecutor.scheduleAtFixedRate(
        this::checkMonitors, cleanupIntervalNanos, cleanupIntervalNanos, TimeUnit.NANOSECONDS);
  }

  protected void checkMonitors() {
    // This method runs on a scheduleAtFixedRate task, and such tasks are silently cancelled when
    // they throw. Swallowing errors here keeps monitor supervision alive: without it, a single
    // unexpected exception would permanently stop stuck/expired monitor detection for every monitor
    // type, letting a broken monitor stay in the cache and accumulate state indefinitely.
    try {
      this.checkMonitorsInternal();
    } catch (final Throwable throwable) {
      LOGGER.log(Level.WARNING, Messages.get("MonitorServiceImpl.errorCheckingMonitors"), throwable);
    }
  }

  protected void checkMonitorsInternal() {
    LOGGER.finest(Messages.get("MonitorServiceImpl.checkingMonitors"));
    for (CacheContainer container : monitorCaches.values()) {
      ExternallyManagedCache<Object, MonitorItem> cache = container.getCache();
      // Note: the map returned by getEntries is a copy of the ExternallyManagedCache map
      for (Map.Entry<Object, MonitorItem> entry : cache.getEntries().entrySet()) {
        Object key = entry.getKey();
        MonitorItem removedItem = cache.removeIf(key, mi -> mi.getMonitor().getState() == MonitorState.STOPPED);
        if (removedItem != null) {
          this.submitMonitorStop(removedItem.getMonitor());
          continue;
        }

        MonitorSettings monitorSettings = container.getSettings();
        removedItem = cache.removeIf(key, mi -> mi.getMonitor().getState() == MonitorState.ERROR);
        if (removedItem != null) {
          LOGGER.finest(
              Messages.get("MonitorServiceImpl.removedErrorMonitor", new Object[] {removedItem.getMonitor()}));
          handleMonitorError(container, key, removedItem);
          continue;
        }

        long inactiveTimeoutNanos = monitorSettings.getInactiveTimeoutNanos();
        removedItem = cache.removeIf(
            key, mi -> System.nanoTime() - mi.getMonitor().getLastActivityTimestampNanos() > inactiveTimeoutNanos);
        if (removedItem != null) {
          // Monitor has been inactive for longer than the inactive timeout and is considered stuck.
          LOGGER.fine(
              Messages.get("MonitorServiceImpl.monitorStuck",
                  new Object[] {removedItem.getMonitor(), TimeUnit.NANOSECONDS.toMillis(inactiveTimeoutNanos)}));
          handleMonitorError(container, key, removedItem);
          continue;
        }

        removedItem = cache.removeExpiredIf(key, mi -> mi.getMonitor().canDispose());
        if (removedItem != null) {
          LOGGER.fine(
              Messages.get("MonitorServiceImpl.removedExpiredMonitor", new Object[] {removedItem.getMonitor()}));
          this.submitMonitorStop(removedItem.getMonitor());
        }
      }
    }
  }

  protected void handleMonitorError(
      CacheContainer cacheContainer,
      Object key,
      MonitorItem errorMonitorItem) {
    final Monitor monitor = errorMonitorItem.getMonitor();
    final EnumSet<MonitorErrorResponse> errorResponses = cacheContainer.getSettings().getErrorResponses();
    final boolean recreate = errorResponses != null && errorResponses.contains(MonitorErrorResponse.RECREATE);
    final long stopGeneration = cacheContainer.getStopGeneration();
    // Keep stop-before-recreate ordering: an old monitor's close() may clear state shared by its
    // replacement. The whole sequence runs off the one cleanup thread so a stuck stop does not
    // suspend supervision for every other monitor.
    this.submitMonitorStop(monitor, recreate ? () -> {
      synchronized (cacheContainer) {
        // A bulk stop increments the generation while holding the same lock. It invalidates this
        // pending recreation so stopAndRemoveMonitors/All cannot miss a late replacement.
        if (cacheContainer.getStopGeneration() != stopGeneration) {
          return;
        }
        cacheContainer.getCache().computeIfAbsent(key, k -> {
          LOGGER.fine(Messages.get("MonitorServiceImpl.recreatingMonitor", new Object[] {monitor}));
          final MonitorItem newMonitorItem = new MonitorItem(errorMonitorItem.getMonitorSupplier());
          newMonitorItem.getMonitor().start();
          return newMonitorItem;
        });
      }
    } : null);
  }

  @Override
  public <T extends Monitor> void registerMonitorTypeIfAbsent(
      Class<T> monitorClass,
      long expirationTimeoutNanos,
      long heartbeatTimeoutNanos,
      EnumSet<MonitorErrorResponse> errorResponses,
      @Nullable Class<?> producedDataClass) {
    monitorCaches.computeIfAbsent(
        monitorClass,
        mc -> new CacheContainer(
            new MonitorSettings(expirationTimeoutNanos, heartbeatTimeoutNanos, errorResponses),
            producedDataClass));
  }

  @Override
  public <T extends Monitor> T runIfAbsent(
      Class<T> monitorClass,
      Object key,
      FullServicesContainer servicesContainer,
      Properties originalProps,
      MonitorInitializer initializer) throws SQLException {
    return this.runIfAbsent(
        monitorClass,
        key,
        servicesContainer.getStorageService(),
        servicesContainer.getEventPublisher(),
        servicesContainer.getTelemetryFactory(),
        servicesContainer.getDefaultConnectionProvider(),
        servicesContainer.getPluginService().getOriginalUrl(),
        servicesContainer.getPluginService().getDriverProtocol(),
        servicesContainer.getPluginService().getTargetDriverDialect(),
        servicesContainer.getPluginService().getDialect(),
        originalProps,
        servicesContainer.getConfigurationProfile(),
        initializer
    );
  }

  // The computeIfAbsent lambda intentionally returns null when monitor creation throws; the
  // exception is captured in exceptionList and rethrown immediately after, so the null value is
  // never observed by callers. The checker cannot see this, hence the localized suppression.
  @SuppressWarnings("return")
  @Override
  public <T extends Monitor> T runIfAbsent(
      Class<T> monitorClass,
      Object key,
      StorageService storageService,
      EventPublisher eventPublisher,
      TelemetryFactory telemetryFactory,
      ConnectionProvider defaultConnectionProvider,
      String originalUrl,
      String driverProtocol,
      TargetDriverDialect driverDialect,
      Dialect dbDialect,
      Properties originalProps,
      @Nullable ConfigurationProfile configurationProfile,
      MonitorInitializer initializer) throws SQLException {
    CacheContainer cacheContainer = monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      Supplier<CacheContainer> supplier = defaultSuppliers.get(monitorClass);
      if (supplier == null) {
        throw new IllegalStateException(
            Messages.get("MonitorServiceImpl.monitorTypeNotRegistered", new Object[] {monitorClass}));
      }

      cacheContainer = monitorCaches.computeIfAbsent(monitorClass, k -> supplier.get());
    }

    // Lambdas require references to outer variables to be final. We use this variable to check whether a SQLException
    // occurred while attempting to create the monitor.
    final List<SQLException> exceptionList = new ArrayList<>(1);
    MonitorItem monitorItem = cacheContainer.getCache().computeIfAbsent(key, k -> {
      try {
        final FullServicesContainer servicesContainer = newServicesContainer(
            storageService,
            eventPublisher,
            defaultConnectionProvider,
            telemetryFactory,
            originalUrl,
            driverProtocol,
            driverDialect,
            dbDialect,
            originalProps,
            configurationProfile);
        final MonitorItem monitorItemInner = new MonitorItem(() -> initializer.createMonitor(servicesContainer));
        monitorItemInner.getMonitor().start();
        return monitorItemInner;
      } catch (SQLException e) {
        exceptionList.add(e);
        return null;
      }
    });

    if (!exceptionList.isEmpty()) {
      throw exceptionList.get(0);
    }

    Monitor monitor = monitorItem.getMonitor();
    if (monitorClass.isInstance(monitor)) {
      return monitorClass.cast(monitor);
    }

    throw new IllegalStateException(
        Messages.get("MonitorServiceImpl.unexpectedMonitorClass", new Object[] {monitorClass, monitor}));
  }

  protected FullServicesContainer newServicesContainer(
      StorageService storageService,
      EventPublisher eventPublisher,
      ConnectionProvider connectionProvider,
      TelemetryFactory telemetryFactory,
      String originalUrl,
      String driverProtocol,
      TargetDriverDialect driverDialect,
      Dialect dbDialect,
      Properties originalProps,
      @Nullable ConfigurationProfile configurationProfile) throws SQLException {
    final Properties propsCopy = PropertyUtils.copyProperties(originalProps);
    return ServiceUtility.getInstance().createMinimalServiceContainer(
        storageService,
        this,
        eventPublisher,
        connectionProvider,
        telemetryFactory,
        originalUrl,
        driverProtocol,
        driverDialect,
        dbDialect,
        propsCopy,
        configurationProfile
    );
  }

  @Override
  public @Nullable <T extends Monitor> T get(Class<T> monitorClass, @NonNull Object key) {
    CacheContainer cacheContainer = monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      return null;
    }

    MonitorItem item = cacheContainer.getCache().get(key);
    if (item == null) {
      return null;
    }

    Monitor monitor = item.getMonitor();
    if (monitorClass.isInstance(monitor)) {
      return monitorClass.cast(monitor);
    }

    LOGGER.fine(
        Messages.get(
            "MonitorServiceImpl.monitorClassMismatch",
            new Object[]{key, monitorClass, monitor, monitor.getClass()}));
    return null;
  }

  @Override
  public <T extends Monitor> @Nullable T remove(Class<T> monitorClass, Object key) {
    CacheContainer cacheContainer = monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      return null;
    }

    MonitorItem item = cacheContainer.getCache().removeIf(
        key, monitorItem -> monitorClass.isInstance(monitorItem.getMonitor()));
    if (item == null) {
      return null;
    }

    return monitorClass.cast(item.getMonitor());
  }

  /**
   * Stops a monitor away from the single cleanup thread. A stuck monitor may wait for its own
   * termination timeout, and that must not delay supervision of every other monitor.
   */
  protected void submitMonitorStop(final Monitor monitor) {
    this.submitMonitorStop(monitor, null);
  }

  protected void submitMonitorStop(final Monitor monitor, final @Nullable Runnable afterStop) {
    final Runnable stopTask = () -> {
      this.safeStop(monitor);
      if (afterStop != null) {
        try {
          afterStop.run();
        } catch (Throwable throwable) {
          LOGGER.log(Level.WARNING,
              Messages.get("MonitorServiceImpl.errorAfterStoppingMonitor", new Object[] {monitor}), throwable);
        }
      }
    };
    try {
      this.getMonitorStopExecutor().submit(stopTask);
    } catch (RejectedExecutionException ex) {
      // releaseResources() is terminal, but a racing removal should still stop its monitor.
      stopTask.run();
    }
  }

  protected void safeStop(final Monitor monitor) {
    try {
      monitor.stop();
    } catch (Throwable throwable) {
      LOGGER.log(Level.WARNING, Messages.get("MonitorServiceImpl.errorStoppingMonitor", new Object[] {monitor}),
          throwable);
    }
  }

  /** Stops all monitors in parallel, with one deadline for the whole group rather than one deadline per monitor. */
  protected void stopMonitorsAndWait(final List<Monitor> monitors) {
    if (monitors.isEmpty()) {
      return;
    }
    final List<Callable<Void>> stopTasks = monitors.stream()
        .map(monitor -> (Callable<Void>) () -> {
          this.safeStop(monitor);
          return null;
        })
        .collect(java.util.stream.Collectors.toList());
    try {
      final List<Future<Void>> results =
          this.getMonitorStopExecutor().invokeAll(stopTasks, MONITOR_STOP_TIMEOUT_SEC, TimeUnit.SECONDS);
      final long timedOut = results.stream().filter(Future::isCancelled).count();
      if (timedOut > 0) {
        LOGGER.warning(Messages.get(
            "MonitorServiceImpl.monitorStopTimeout",
            new Object[] {timedOut, monitors.size(), MONITOR_STOP_TIMEOUT_SEC}));
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }

  protected <T extends Monitor> List<Monitor> removeMonitors(final Class<T> monitorClass) {
    final CacheContainer cacheContainer = this.monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      return Collections.emptyList();
    }
    synchronized (cacheContainer) {
      cacheContainer.incrementStopGeneration();
      final List<Monitor> removed = new ArrayList<>();
      final ExternallyManagedCache<Object, MonitorItem> cache = cacheContainer.getCache();
      for (final Map.Entry<Object, MonitorItem> entry : cache.getEntries().entrySet()) {
        final MonitorItem monitorItem = cache.remove(entry.getKey());
        if (monitorItem != null) {
          removed.add(monitorItem.getMonitor());
        }
      }
      return removed;
    }
  }

  @Override
  public <T extends Monitor> void stopAndRemove(Class<T> monitorClass, Object key) {
    CacheContainer cacheContainer = monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      LOGGER.fine(Messages.get("MonitorServiceImpl.stopAndRemoveMissingMonitorType", new Object[] {monitorClass, key}));
      return;
    }

    MonitorItem monitorItem = cacheContainer.getCache().remove(key);
    if (monitorItem != null) {
      monitorItem.getMonitor().stop();
    }
  }

  @Override
  public <T extends Monitor> boolean stopAndRemove(
      Class<T> monitorClass, Object key, Monitor expectedMonitor) {
    CacheContainer cacheContainer = monitorCaches.get(monitorClass);
    if (cacheContainer == null) {
      return false;
    }

    MonitorItem monitorItem = cacheContainer.getCache().removeIf(key, item -> item.getMonitor() == expectedMonitor);
    if (monitorItem == null) {
      return false;
    }
    monitorItem.getMonitor().stop();
    return true;
  }

  @Override
  public <T extends Monitor> void stopAndRemoveMonitors(Class<T> monitorClass) {
    if (!this.monitorCaches.containsKey(monitorClass)) {
      LOGGER.fine(Messages.get("MonitorServiceImpl.stopAndRemoveMonitorsMissingType", new Object[] {monitorClass}));
      return;
    }
    this.stopMonitorsAndWait(this.removeMonitors(monitorClass));
  }

  @Override
  public void stopAndRemoveAll() {
    final List<Monitor> removed = new ArrayList<>();
    for (final Class<? extends Monitor> monitorClass : new ArrayList<>(this.monitorCaches.keySet())) {
      removed.addAll(this.removeMonitors(monitorClass));
    }
    this.stopMonitorsAndWait(removed);
  }

  @Override
  public void releaseResources() {
    this.cleanupExecutor.shutdownNow();
    this.stopAndRemoveAll();
    this.shutdownMonitorStopExecutor();
  }

  @Override
  public void processEvent(Event event) {
    if (event instanceof DataAccessEvent) {
      DataAccessEvent accessEvent = (DataAccessEvent) event;
      for (CacheContainer container : this.monitorCaches.values()) {
        if (container.getProducedDataClass() == null
            || !accessEvent.getDataClass().equals(container.getProducedDataClass())) {
          continue;
        }

        // The data produced by the monitor in this cache with this key has been accessed recently, so we extend the
        // monitor's expiration.
        container.getCache().extendExpiration(accessEvent.getKey());
      }
      return;
    }

    if (event instanceof MonitorStopEvent) {
      MonitorStopEvent stopEvent = (MonitorStopEvent) event;
      this.stopAndRemove(stopEvent.getMonitorClass(), stopEvent.getKey());
      return;
    }

    // Other event types should be propagated to monitors
    for (CacheContainer container : this.monitorCaches.values()) {
      for (MonitorItem item : container.getCache().getEntries().values()) {
        final Monitor monitor = item.getMonitor();
        if (monitor instanceof EventSubscriber) {
          ((EventSubscriber) monitor).processEvent(event);
        }
      }
    }
  }

  @Override
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    List<Pair<String, Object>> cachesState = new ArrayList<>();
    monitorCaches.forEach((monitorClass, cacheContainer) -> {
      List<Pair<String, Object>> cacheState = new ArrayList<>();
      List<Pair<String, Object>> monitorsState = new ArrayList<>();
      cacheContainer.getCache().getEntries().forEach((key, monitorItem) -> {
        Monitor monitor = monitorItem.getMonitor();
        WrapperUtils.addSnapshotState(monitorsState, key.toString(), monitor);
      });
      cacheState.add(Pair.create("monitors", monitorsState));
      cachesState.add(Pair.create(monitorClass.getName(), cacheState));
    });
    state.add(Pair.create("monitorCaches", cachesState));
    return state;
  }

  /**
   * A container that holds a cache of monitors of a given type with the related settings and info for that type.
   */
  protected static class CacheContainer {
    private final @NonNull MonitorSettings settings;
    private final @NonNull ExternallyManagedCache<Object, MonitorItem> cache;
    private final @Nullable Class<?> producedDataClass;
    private final AtomicLong stopGeneration = new AtomicLong();

    /**
     * Constructs a CacheContainer instance. As part of the constructor, a new cache will be created based on the given
     * settings.
     *
     * @param settings          the settings for the cache and monitor type.
     * @param producedDataClass the class of the data produced by the monitor type, if it produces any data.
     */
    public CacheContainer(final @NonNull MonitorSettings settings, @Nullable Class<?> producedDataClass) {
      this.settings = settings;
      this.cache = new ExternallyManagedCache<>(settings.getExpirationTimeoutNanos());
      this.producedDataClass = producedDataClass;
    }

    public @NonNull MonitorSettings getSettings() {
      return settings;
    }

    public @NonNull ExternallyManagedCache<Object, MonitorItem> getCache() {
      return cache;
    }

    public @Nullable Class<?> getProducedDataClass() {
      return producedDataClass;
    }

    long getStopGeneration() {
      return this.stopGeneration.get();
    }

    void incrementStopGeneration() {
      this.stopGeneration.incrementAndGet();
    }
  }

  /**
   * A container object that holds a monitor together with the supplier used to generate the monitor. The supplier can
   * be used to recreate the monitor if it encounters an error or becomes stuck.
   */
  protected static class MonitorItem {
    private final @NonNull Supplier<? extends Monitor> monitorSupplier;
    private final @NonNull Monitor monitor;

    /**
     * Constructs a MonitorItem instance. As part of the constructor, a new monitor will be created using the given
     * monitor supplier.
     *
     * @param monitorSupplier a supplier lambda that produces a monitor.
     */
    protected MonitorItem(@NonNull Supplier<? extends Monitor> monitorSupplier) {
      this.monitorSupplier = monitorSupplier;
      this.monitor = monitorSupplier.get();
    }

    public @NonNull Supplier<? extends Monitor> getMonitorSupplier() {
      return monitorSupplier;
    }

    public @NonNull Monitor getMonitor() {
      return monitor;
    }
  }
}
