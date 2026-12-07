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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.sql.SQLException;
import java.util.EnumSet;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.plugin.customendpoint.CustomEndpointMonitorImpl;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

class MonitorServiceImplTest {
  @Mock StorageService mockStorageService;
  @Mock EventPublisher mockEventPublisher;
  @Mock FullServicesContainer mockContainer;
  @Mock ConnectionProvider mockConnectionProvider;
  @Mock TelemetryFactory mockTelemetryFactory;
  @Mock TargetDriverDialect mockTargetDriverDialect;
  @Mock Dialect mockDbDialect;
  @Mock EventPublisher mockPublisher;
  MonitorServiceImpl spyMonitorService;
  private AutoCloseable closeable;

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
    spyMonitorService = spy(new MonitorServiceImpl(mockPublisher));
    doNothing().when(spyMonitorService).initCleanupThread(anyInt());

    try {
      doReturn(mockContainer).when(spyMonitorService)
          .newServicesContainer(any(), any(), any(), any(), any(), any(), any(), any(), any(), any());
    } catch (SQLException e) {
      Assertions.fail(
          "Encountered exception while stubbing MonitorServiceImpl#getConnectionService: " + e.getMessage());
    }
  }

  @AfterEach
  void tearDown() throws Exception {
    closeable.close();
    spyMonitorService.releaseResources();
  }

  @Test
  public void testMonitorError_monitorReCreated() throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        TimeUnit.MINUTES.toNanos(1),
        EnumSet.of(MonitorErrorResponse.RECREATE),
        null
    );
    String key = "testMonitor";
    NoOpMonitor monitor = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );

    Monitor storedMonitor = spyMonitorService.get(NoOpMonitor.class, key);
    assertNotNull(storedMonitor);
    assertEquals(monitor, storedMonitor);
    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, monitor.getState());

    monitor.state.set(MonitorState.ERROR);
    spyMonitorService.checkMonitors();

    awaitMonitorState(monitor, MonitorState.STOPPED);

    Monitor newMonitor = awaitReplacement(spyMonitorService, NoOpMonitor.class, key, monitor);
    assertNotNull(newMonitor);
    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, newMonitor.getState());
  }

  @Test
  public void testStopAndRemove_withExpectedMonitor_removesOnlyThatInstance()
      throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        TimeUnit.MINUTES.toNanos(1),
        EnumSet.noneOf(MonitorErrorResponse.class),
        null
    );
    String key = "testMonitor";
    NoOpMonitor first = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );

    // A caller holding a stale reference must not remove a replacement installed by someone else.
    assertTrue(spyMonitorService.stopAndRemove(NoOpMonitor.class, key, first));
    NoOpMonitor replacement = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );
    assertNotEquals(first, replacement);

    assertFalse(spyMonitorService.stopAndRemove(NoOpMonitor.class, key, first));
    assertEquals(replacement, spyMonitorService.get(NoOpMonitor.class, key));
    assertEquals(MonitorState.STOPPED, first.getState());
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, replacement.getState());
  }

  @Test
  public void testMonitorStuck_monitorReCreated() throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        1, // heartbeat times out immediately
        EnumSet.of(MonitorErrorResponse.RECREATE),
        null
    );
    String key = "testMonitor";
    NoOpMonitor monitor = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );

    Monitor storedMonitor = spyMonitorService.get(NoOpMonitor.class, key);
    assertNotNull(storedMonitor);
    assertEquals(monitor, storedMonitor);
    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, monitor.getState());

    // checkMonitors() should detect the heartbeat/inactivity timeout, stop the monitor, and re-create a new one.
    spyMonitorService.checkMonitors();

    awaitMonitorState(monitor, MonitorState.STOPPED);

    Monitor newMonitor = awaitReplacement(spyMonitorService, NoOpMonitor.class, key, monitor);
    assertNotNull(newMonitor);
    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, newMonitor.getState());
  }

  @Test
  public void testMonitorExpired() throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MILLISECONDS.toNanos(200), // monitor expires after 200ms
        TimeUnit.MINUTES.toNanos(1),
        // even though we pass a re-create policy, we should not re-create it if the monitor is expired since this
        // indicates it is not being used.
        EnumSet.of(MonitorErrorResponse.RECREATE),
        null
    );
    String key = "testMonitor";
    NoOpMonitor monitor = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );

    Monitor storedMonitor = spyMonitorService.get(NoOpMonitor.class, key);
    assertNotNull(storedMonitor);
    assertEquals(monitor, storedMonitor);
    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    assertEquals(MonitorState.RUNNING, monitor.getState());

    // checkMonitors() should detect the expiration timeout and stop/remove the monitor.
    spyMonitorService.checkMonitors();

    awaitMonitorState(monitor, MonitorState.STOPPED);

    Monitor newMonitor = spyMonitorService.get(NoOpMonitor.class, key);
    // monitor should have been removed when checkMonitors() was called.
    assertNull(newMonitor);
  }

  @Test
  public void testMonitorMismatch() {
    assertThrows(IllegalStateException.class, () -> spyMonitorService.runIfAbsent(
        CustomEndpointMonitorImpl.class,
        "testMonitor",
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        // indicated monitor class is CustomEndpointMonitorImpl, but actual monitor is NoOpMonitor. The monitor
        // service should detect this and throw an exception.
        (serviceContainer) -> new NoOpMonitor(30)
    ));
  }

  @Test
  public void testRemove() throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        TimeUnit.MINUTES.toNanos(1),
        // even though we pass a re-create policy, we should not re-create it if the monitor is expired since this
        // indicates it is not being used.
        EnumSet.of(MonitorErrorResponse.RECREATE),
        null
    );

    String key = "testMonitor";
    NoOpMonitor monitor = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );
    assertNotNull(monitor);

    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    Monitor removedMonitor = spyMonitorService.remove(NoOpMonitor.class, key);
    assertEquals(monitor, removedMonitor);
    assertEquals(MonitorState.RUNNING, monitor.getState());
  }

  @Test
  public void testStopAndRemove() throws SQLException, InterruptedException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        NoOpMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        TimeUnit.MINUTES.toNanos(1),
        // even though we pass a re-create policy, we should not re-create it if the monitor is expired since this
        // indicates it is not being used.
        EnumSet.of(MonitorErrorResponse.RECREATE),
        null
    );

    String key = "testMonitor";
    NoOpMonitor monitor = spyMonitorService.runIfAbsent(
        NoOpMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new NoOpMonitor(30)
    );
    assertNotNull(monitor);

    // need to wait to give time for the monitor executor to start the monitor thread.
    TimeUnit.MILLISECONDS.sleep(250);
    spyMonitorService.stopAndRemove(NoOpMonitor.class, key);
    assertNull(spyMonitorService.get(NoOpMonitor.class, key));
    awaitMonitorState(monitor, MonitorState.STOPPED);
  }

  /** A stuck monitor must not block the one cleanup thread while stop waits for its termination timeout. */
  @Test
  void testStuckMonitorStopsOffTheCleanupThreadAndReplacementStartsImmediately() throws Exception {
    final CountDownLatch stopStarted = new CountDownLatch(1);
    final CountDownLatch releaseStop = new CountDownLatch(1);
    final BlockingStopMonitor stuck = new BlockingStopMonitor(stopStarted, releaseStop);
    final BlockingStopMonitor replacement =
        new BlockingStopMonitor(new CountDownLatch(0), releaseStop);
    final AtomicInteger supplierCalls = new AtomicInteger();
    final MonitorSettings settings = new MonitorSettings(
        TimeUnit.MINUTES.toNanos(1), 1, EnumSet.of(MonitorErrorResponse.RECREATE));
    final MonitorServiceImpl.CacheContainer container = new MonitorServiceImpl.CacheContainer(settings, null);
    container.getCache().put("stuck", new MonitorServiceImpl.MonitorItem(
        () -> supplierCalls.getAndIncrement() == 0 ? stuck : replacement));
    spyMonitorService.monitorCaches.put(BlockingStopMonitor.class, container);

    final long startNanos = System.nanoTime();
    spyMonitorService.checkMonitors();
    final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

    assertTrue(elapsedMs < 500, "cleanup blocked for " + elapsedMs + " ms");
    assertTrue(stopStarted.await(1, TimeUnit.SECONDS));
    assertNull(spyMonitorService.get(BlockingStopMonitor.class, "stuck"),
        "the replacement must not start before the old monitor has finished closing");
    releaseStop.countDown();
    awaitMonitorState(stuck, MonitorState.STOPPED);
    assertEquals(replacement,
        awaitReplacement(spyMonitorService, BlockingStopMonitor.class, "stuck", stuck));
  }

  /** A bulk stop invalidates a pending recreate so the replacement cannot appear after the cache was emptied. */
  @Test
  void testStopAndRemoveMonitorsPreventsPendingRecreation() throws Exception {
    final CountDownLatch stopStarted = new CountDownLatch(1);
    final CountDownLatch releaseStop = new CountDownLatch(1);
    final BlockingStopMonitor failed = new BlockingStopMonitor(stopStarted, releaseStop);
    final BlockingStopMonitor replacement =
        new BlockingStopMonitor(new CountDownLatch(0), new CountDownLatch(0));
    final AtomicInteger supplierCalls = new AtomicInteger();
    final MonitorSettings settings = new MonitorSettings(
        TimeUnit.MINUTES.toNanos(1), 1, EnumSet.of(MonitorErrorResponse.RECREATE));
    final MonitorServiceImpl.CacheContainer container = new MonitorServiceImpl.CacheContainer(settings, null);
    container.getCache().put("failed", new MonitorServiceImpl.MonitorItem(
        () -> supplierCalls.getAndIncrement() == 0 ? failed : replacement));
    spyMonitorService.monitorCaches.put(BlockingStopMonitor.class, container);

    spyMonitorService.checkMonitors();
    assertTrue(stopStarted.await(1, TimeUnit.SECONDS));
    spyMonitorService.stopAndRemoveMonitors(BlockingStopMonitor.class);
    releaseStop.countDown();
    awaitMonitorState(failed, MonitorState.STOPPED);
    TimeUnit.MILLISECONDS.sleep(100);

    assertNull(spyMonitorService.get(BlockingStopMonitor.class, "failed"));
    assertEquals(1, supplierCalls.get(), "the replacement supplier must not run after the bulk stop");
  }

  /**
   * Integration tests release resources between cases and may create monitors again; repeated release
   * must still stop them.
   */
  @Test
  void testRepeatedReleaseRecreatesTheStopPool() {
    spyMonitorService.releaseResources();
    assertTrue(spyMonitorService.monitorStopExecutor.isShutdown());

    final CountDownLatch stopStarted = new CountDownLatch(1);
    final BlockingStopMonitor monitor = new BlockingStopMonitor(stopStarted, new CountDownLatch(0));
    final MonitorSettings settings = new MonitorSettings(
        TimeUnit.MINUTES.toNanos(1), TimeUnit.MINUTES.toNanos(1),
        EnumSet.noneOf(MonitorErrorResponse.class));
    final MonitorServiceImpl.CacheContainer container = new MonitorServiceImpl.CacheContainer(settings, null);
    container.getCache().put("after-release", new MonitorServiceImpl.MonitorItem(() -> monitor));
    spyMonitorService.monitorCaches.put(BlockingStopMonitor.class, container);

    assertDoesNotThrow(spyMonitorService::releaseResources);

    assertEquals(0, stopStarted.getCount());
    assertEquals(MonitorState.STOPPED, monitor.getState());
    assertTrue(spyMonitorService.monitorStopExecutor.isShutdown());
  }

  /** stopAndRemoveAll starts monitor stops together instead of spending one timeout per monitor. */
  @Test
  void testStopAndRemoveAllStopsMonitorsConcurrently() throws Exception {
    final int monitorCount = 3;
    final CountDownLatch allStopsStarted = new CountDownLatch(monitorCount);
    final CountDownLatch releaseStops = new CountDownLatch(1);
    final MonitorSettings settings = new MonitorSettings(
        TimeUnit.MINUTES.toNanos(1), TimeUnit.MINUTES.toNanos(1),
        EnumSet.noneOf(MonitorErrorResponse.class));
    final MonitorServiceImpl.CacheContainer container = new MonitorServiceImpl.CacheContainer(settings, null);
    for (int i = 0; i < monitorCount; i++) {
      final BlockingStopMonitor monitor = new BlockingStopMonitor(allStopsStarted, releaseStops);
      container.getCache().put("monitor-" + i, new MonitorServiceImpl.MonitorItem(() -> monitor));
    }
    spyMonitorService.monitorCaches.put(BlockingStopMonitor.class, container);
    final ExecutorService caller = Executors.newSingleThreadExecutor();
    try {
      final Future<?> stopAll = caller.submit(spyMonitorService::stopAndRemoveAll);
      assertTrue(allStopsStarted.await(1, TimeUnit.SECONDS),
          "all monitor stops should start before any one stop completes");
      releaseStops.countDown();
      stopAll.get(2, TimeUnit.SECONDS);
      assertTrue(container.getCache().getEntries().isEmpty());
    } finally {
      releaseStops.countDown();
      caller.shutdownNow();
    }
  }

  /** AbstractMonitor closes its socket/resource before waiting, so the close can unblock the monitor loop. */
  @Test
  void testStopClosesResourcesBeforeAwaitingTermination() throws Exception {
    final CloseUnblocksMonitor monitor = new CloseUnblocksMonitor(5);
    monitor.start();
    assertTrue(monitor.started.await(1, TimeUnit.SECONDS));

    final long startNanos = System.nanoTime();
    monitor.stop();
    final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

    assertTrue(elapsedMs < 1000, "stop waited for the five-second timeout: " + elapsedMs + " ms");
    assertEquals(1, monitor.closeCalls.get(), "the stop thread and monitor thread must not close concurrently");
    assertEquals(MonitorState.STOPPED, monitor.getState());
  }

  @Test
  void testStopContinuesWhenCloseThrows() {
    final ThrowingCloseMonitor monitor = new ThrowingCloseMonitor();

    assertDoesNotThrow(monitor::stop);

    assertEquals(MonitorState.STOPPED, monitor.getState());
    assertTrue(monitor.monitorExecutor.isShutdown());
  }

  @Test
  public void testCheckMonitors_unexpectedErrorDoesNotStopSupervision() throws SQLException {
    spyMonitorService.registerMonitorTypeIfAbsent(
        ThrowingMonitor.class,
        TimeUnit.MINUTES.toNanos(1),
        TimeUnit.MINUTES.toNanos(1),
        EnumSet.noneOf(MonitorErrorResponse.class),
        null
    );

    String key = "throwingMonitor";
    ThrowingMonitor monitor = spyMonitorService.runIfAbsent(
        ThrowingMonitor.class,
        key,
        mockStorageService,
        mockEventPublisher,
        mockTelemetryFactory,
        mockConnectionProvider,
        "jdbc:postgresql://somehost/somedb",
        "someProtocol",
        mockTargetDriverDialect,
        mockDbDialect,
        new Properties(),
        null,
        (serviceContainer) -> new ThrowingMonitor(30)
    );
    assertNotNull(monitor);

    // checkMonitors() runs on a scheduleAtFixedRate task, and such tasks are silently cancelled if they throw. An
    // unexpected error from a single monitor must not escape, otherwise stuck/expired monitor detection stops for
    // every monitor type for the lifetime of the JVM.
    assertDoesNotThrow(() -> spyMonitorService.checkMonitors());

    // A second pass must still run, proving supervision was not left in a broken state.
    assertDoesNotThrow(() -> spyMonitorService.checkMonitors());
  }

  private static <T extends Monitor> T awaitReplacement(
      final MonitorServiceImpl service,
      final Class<T> monitorClass,
      final Object key,
      final Monitor oldMonitor) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    T current = service.get(monitorClass, key);
    while ((current == null || current == oldMonitor) && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(10);
      current = service.get(monitorClass, key);
    }
    assertNotNull(current);
    assertNotEquals(oldMonitor, current);
    return current;
  }

  private static void awaitMonitorState(final Monitor monitor, final MonitorState expected)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (monitor.getState() != expected && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(10);
    }
    assertEquals(expected, monitor.getState());
  }

  static class BlockingStopMonitor implements Monitor {
    private final CountDownLatch stopStarted;
    private final CountDownLatch releaseStop;
    private volatile MonitorState state = MonitorState.RUNNING;

    BlockingStopMonitor(final CountDownLatch stopStarted, final CountDownLatch releaseStop) {
      this.stopStarted = stopStarted;
      this.releaseStop = releaseStop;
    }

    @Override
    public void start() {
      this.state = MonitorState.RUNNING;
    }

    @Override
    public void monitor() {
      // Not used: this test monitor starts in RUNNING state.
    }

    @Override
    public void stop() {
      this.stopStarted.countDown();
      try {
        this.releaseStop.await();
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      } finally {
        this.state = MonitorState.STOPPED;
      }
    }

    @Override
    public void close() {
      // Nothing to close.
    }

    @Override
    public long getLastActivityTimestampNanos() {
      return 0;
    }

    @Override
    public MonitorState getState() {
      return this.state;
    }

    @Override
    public boolean canDispose() {
      return true;
    }
  }

  static class CloseUnblocksMonitor extends AbstractMonitor {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch closed = new CountDownLatch(1);
    final AtomicInteger closeCalls = new AtomicInteger();

    CloseUnblocksMonitor(final long terminationTimeoutSec) {
      super(terminationTimeoutSec);
    }

    @Override
    public void monitor() throws InterruptedException {
      this.started.countDown();
      this.closed.await();
    }

    @Override
    public void close() {
      this.closeCalls.incrementAndGet();
      this.closed.countDown();
    }
  }

  static class ThrowingCloseMonitor extends AbstractMonitor {
    ThrowingCloseMonitor() {
      super(1);
    }

    @Override
    public void monitor() {
      // Not started in this test.
    }

    @Override
    public void close() {
      throw new IllegalStateException("simulated close failure");
    }
  }

  static class NoOpMonitor extends AbstractMonitor {
    protected NoOpMonitor(
        long terminationTimeoutSec) {
      super(terminationTimeoutSec);
    }

    @Override
    public void monitor() {
      // do nothing.
    }
  }

  static class ThrowingMonitor extends AbstractMonitor {
    protected ThrowingMonitor(
        long terminationTimeoutSec) {
      super(terminationTimeoutSec);
    }

    @Override
    public MonitorState getState() {
      throw new RuntimeException("simulated failure while inspecting the monitor state");
    }

    @Override
    public void monitor() {
      // do nothing.
    }
  }
}
