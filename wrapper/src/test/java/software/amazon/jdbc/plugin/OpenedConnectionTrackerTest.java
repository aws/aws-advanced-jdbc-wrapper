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

package software.amazon.jdbc.plugin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

class OpenedConnectionTrackerTest {

  private static final Logger TRACKER_LOGGER = Logger.getLogger(OpenedConnectionTracker.class.getName());

  private AutoCloseable closeable;

  @Mock private PluginService mockPluginService;
  @Mock private TelemetryFactory mockTelemetryFactory;
  @Mock private TelemetryContext mockTelemetryContext;
  @Mock private Connection mockConnection;

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
    when(mockPluginService.getTelemetryFactory()).thenReturn(mockTelemetryFactory);
    when(mockTelemetryFactory.openTelemetryContext(any(), any())).thenReturn(mockTelemetryContext);
  }

  @AfterEach
  void tearDown() throws Exception {
    OpenedConnectionTracker.clearCache();
    closeable.close();
  }

  @Test
  void graceStartsWithoutWaitingForTheConnectionListAndUsesTheOriginalCutoff() throws Exception {
    final OpenedConnectionTracker tracker = OpenedConnectionTracker.forBlueGreen(mockPluginService);
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue.example.com").build();
    final TrackedConnectionList.Node node = tracker.populateOpenedConnectionQueue(host, mockConnection, true);
    assertNotNull(node);
    final Field lockField = TrackedConnectionList.class.getDeclaredField("lock");
    lockField.setAccessible(true);
    final ReentrantLock listLock = (ReentrantLock) lockField.get(node.ownerList);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    listLock.lock();
    try {
      final Future<?> start = executor.submit(() -> tracker.startBlueGreenGrace(
          "nonblocking", 2000, Collections.singletonList(host)));
      start.get(1, TimeUnit.SECONDS);
      assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(mockConnection, "nonblocking"));
      assertTrue(OpenedConnectionTracker.isInGracePeriod(node, mockConnection, "nonblocking"));

      final Connection laterConnection = mock(Connection.class);
      tracker.populateOpenedConnectionQueue(host, laterConnection);
      assertFalse(OpenedConnectionTracker.isBlueGreenCaptured(laterConnection, "nonblocking"));

      final AtomicBoolean closed = new AtomicBoolean();
      tracker.closeTrackedConnection(mockConnection, () -> {
        closed.set(true);
        return null;
      }, new ArrayList<>(Collections.singletonList(node)), "nonblocking", SQLException.class);
      assertTrue(closed.get());
      verify(mockConnection).abort(any());
    } finally {
      listLock.unlock();
      executor.shutdownNow();
    }
  }

  @Test
  void closingDuringGraceRemovesAllGraceIndexes() throws Exception {
    final OpenedConnectionTracker tracker = OpenedConnectionTracker.forBlueGreen(mockPluginService);
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("db").hostId("id").build();
    tracker.populateOpenedConnectionQueue(host, mockConnection, false, "deployment");
    tracker.startBlueGreenGrace("deployment", 10000, Collections.singletonList(host));
    assertTrue(OpenedConnectionTracker.isBlueGreenCaptured(mockConnection, "deployment"));

    OpenedConnectionTracker.closeConnection(mockConnection);
    for (String index : Arrays.asList("gracePeriods", "graceHashes", "graceConnections")) {
      final Field field = OpenedConnectionTracker.class.getDeclaredField(index);
      field.setAccessible(true);
      assertTrue(((Map<?, ?>) field.get(null)).isEmpty(), index);
    }
  }

  @Test
  void queuedAbortsStayWithinWorkerAndCallerTimeLimits() throws Exception {
    final OpenedConnectionTracker tracker = OpenedConnectionTracker.forBlueGreen(mockPluginService);
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("db").hostId("id").build();
    final int limit = OpenedConnectionTracker.MAX_BLUE_GREEN_WORKERS;
    final CountDownLatch occupied = new CountDownLatch(limit);
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch finished = new CountDownLatch(limit * 2);
    final AtomicInteger running = new AtomicInteger();
    final AtomicInteger peak = new AtomicInteger();
    final List<Connection> connections = new ArrayList<>();
    final Set<Connection> started = ConcurrentHashMap.newKeySet();
    for (int i = 0; i < limit * 2; i++) {
      final Connection conn = mock(Connection.class);
      connections.add(conn);
      doAnswer(invocation -> {
        peak.accumulateAndGet(running.incrementAndGet(), Math::max);
        started.add(conn);
        occupied.countDown();
        try {
          release.await(10, TimeUnit.SECONDS);
        } finally {
          running.decrementAndGet();
          finished.countDown();
        }
        return null;
      }).when(conn).abort(any());
      tracker.populateOpenedConnectionQueue(host, conn, false, "deployment");
    }
    tracker.startBlueGreenGrace("deployment", 50, Collections.singletonList(host));
    try {
      assertTrue(occupied.await(3, TimeUnit.SECONDS));
      final Connection queued = connections.stream().filter(conn -> !started.contains(conn)).findFirst().get();
      assertTimeoutPreemptively(Duration.ofSeconds(2), () ->
          assertFalse(OpenedConnectionTracker.awaitBlueGreenCleanup(queued, "deployment", 100)));
    } finally {
      release.countDown();
    }
    assertTrue(finished.await(5, TimeUnit.SECONDS));
    assertEquals(limit, peak.get());
  }

  @Test
  void testReleaseResources_shutsDownExecutors() {
    final HostSpec hostSpec = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("instance1.cluster-xyz.us-east-1.rds.amazonaws.com")
        .build();

    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);

    // Track a connection to trigger executor creation
    tracker.populateOpenedConnectionQueue(hostSpec, mockConnection);
    assertFalse(OpenedConnectionTracker.openedConnections.isEmpty());

    // Release resources should clear connections
    OpenedConnectionTracker.releaseResources();
    assertTrue(OpenedConnectionTracker.openedConnections.isEmpty());
  }

  @Test
  void testExecutorsRecreatedAfterReleaseResources() {
    final HostSpec hostSpec = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("instance1.cluster-xyz.us-east-1.rds.amazonaws.com")
        .build();

    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);

    // Track a connection to trigger executor creation
    tracker.populateOpenedConnectionQueue(hostSpec, mockConnection);
    assertFalse(OpenedConnectionTracker.openedConnections.isEmpty());

    // Release resources - shuts down executors
    OpenedConnectionTracker.releaseResources();
    assertTrue(OpenedConnectionTracker.openedConnections.isEmpty());

    // Track again after release - executors should be recreated
    tracker.populateOpenedConnectionQueue(hostSpec, mockConnection);
    assertFalse(OpenedConnectionTracker.openedConnections.isEmpty());
  }

  @Test
  void testInvalidateConnectionsAfterReleaseResources() throws SQLException, InterruptedException {
    final HostSpec hostSpec = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("instance1.cluster-xyz.us-east-1.rds.amazonaws.com")
        .build();

    final AtomicBoolean aborted = new AtomicBoolean(false);
    final Connection abortableConnection = mock(Connection.class);
    doAnswer(invocation -> {
      aborted.set(true);
      return null;
    }).when(abortableConnection).abort(any());

    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);

    // Track a connection
    tracker.populateOpenedConnectionQueue(hostSpec, abortableConnection);

    // Release resources - shuts down executors
    OpenedConnectionTracker.releaseResources();

    // Track a new connection after release
    tracker.populateOpenedConnectionQueue(hostSpec, abortableConnection);

    // Invalidate connections - this should recreate the invalidate executor
    tracker.invalidateAllConnections(hostSpec);

    // Wait for async invalidation to complete
    TimeUnit.MILLISECONDS.sleep(500);

    // Connection should have been aborted
    assertTrue(aborted.get());
  }

  @Test
  void ordinaryTrackerRemovesOnlyTheRequestedAlias() {
    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue.example.com").hostId("blue-instance").build();
    final TrackedConnectionList.Node node = tracker.populateOpenedConnectionQueue(host, mockConnection);
    tracker.removeConnectionTracking(node);
    assertTrue(OpenedConnectionTracker.openedConnections.get(host.getHostAndPort()).isEmpty());
    assertEquals(Collections.singletonList(mockConnection),
        OpenedConnectionTracker.openedConnections.get(host.getHostId()).drainAll());
  }

  @Test
  void gracePeriodAbortsOnlyCapturedConnectionsStillTracked() throws SQLException {
    final OpenedConnectionTracker tracker = spy(new OpenedConnectionTracker(mockPluginService));
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue.example.com").hostId("blue-instance").build();
    final HostSpec otherHost = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue-reader.example.com").hostId("blue-reader").build();
    final Connection failing = mock(Connection.class);
    final Connection closed = mock(Connection.class);
    final Connection green = mock(Connection.class);
    tracker.populateOpenedConnectionQueue(host, mockConnection);
    tracker.populateOpenedConnectionQueue(otherHost, mockConnection);
    tracker.populateOpenedConnectionQueue(host, failing);
    final TrackedConnectionList.Node closingNode = tracker.populateOpenedConnectionQueue(otherHost, closed);
    doThrow(new SQLException("abort failed")).when(failing).abort(any());

    final ArgumentCaptor<Runnable> timer = ArgumentCaptor.forClass(Runnable.class);
    doNothing().when(tracker).scheduleInvalidation(timer.capture(), eq(5000L));
    tracker.scheduleInvalidation(Arrays.asList(host, otherHost), 5000);
    verify(mockConnection, never()).abort(any());

    closed.close();
    tracker.removeConnectionTracking(closingNode);
    tracker.populateOpenedConnectionQueue(host, green);

    final Level previousLevel = TRACKER_LOGGER.getLevel();
    final Handler handler = mock(Handler.class);
    TRACKER_LOGGER.addHandler(handler);
    try {
      TRACKER_LOGGER.setLevel(Level.FINEST);
      timer.getValue().run();
    } finally {
      TRACKER_LOGGER.removeHandler(handler);
      TRACKER_LOGGER.setLevel(previousLevel);
    }

    final String expectedMessage = Messages.get("OpenedConnectionTracker.invalidatingSnapshot", new Object[] {2});
    final InOrder events = inOrder(handler, mockConnection);
    events.verify(handler).publish(argThat(record ->
        record.getLevel() == Level.FINEST && expectedMessage.equals(record.getMessage())));
    events.verify(mockConnection).abort(any());
    verify(failing).abort(any());
    verify(closed, never()).abort(any());
    verify(green, never()).abort(any());
    assertEquals(2, OpenedConnectionTracker.openedConnections.get(host.getHostAndPort()).size());
  }

  @Test
  void clearingCacheDuringGracePeriodDiscardsCapturedConnections() throws SQLException {
    final OpenedConnectionTracker tracker = spy(new OpenedConnectionTracker(mockPluginService));
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("blue.example.com").build();
    tracker.populateOpenedConnectionQueue(host, mockConnection);
    final ArgumentCaptor<Runnable> timer = ArgumentCaptor.forClass(Runnable.class);
    doNothing().when(tracker).scheduleInvalidation(timer.capture(), eq(200L));

    tracker.scheduleInvalidation(Collections.singletonList(host), 200);
    OpenedConnectionTracker.clearCache();
    tracker.populateOpenedConnectionQueue(host, mockConnection);
    timer.getValue().run();

    verify(mockConnection, never()).abort(any());
    assertEquals(1, OpenedConnectionTracker.openedConnections.get(host.getHostAndPort()).size());
  }

  @Test
  void graceEndsOnTimeEvenWhenCleanupHasNotRun() throws InterruptedException {
    final OpenedConnectionTracker tracker = spy(new OpenedConnectionTracker(mockPluginService));
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("blue.example.com").hostId("blue-instance").build();
    final TrackedConnectionList.Node node = tracker.populateOpenedConnectionQueue(host, mockConnection);
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.getTrackedConnectionNode()).thenReturn(node);
    doNothing().when(tracker).scheduleInvalidation(any(Runnable.class), eq(100L));
    tracker.scheduleInvalidation(Collections.singletonList(host), 100, "deployment");
    assertTrue(OpenedConnectionTracker.isInGracePeriod(mockPluginService, "deployment"));
    Thread.sleep(150);
    assertFalse(OpenedConnectionTracker.isInGracePeriod(mockPluginService, "deployment"));
  }

  @Test
  void scheduledInvalidationWaitsForGracePeriod() throws SQLException, InterruptedException {
    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("blue.example.com").build();
    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);
    tracker.populateOpenedConnectionQueue(host, mockConnection);
    final CountDownLatch aborted = new CountDownLatch(1);
    final AtomicLong abortTime = new AtomicLong();
    doAnswer(invocation -> {
      abortTime.set(System.nanoTime());
      aborted.countDown();
      return null;
    }).when(mockConnection).abort(any());

    final long start = System.nanoTime();
    tracker.scheduleInvalidation(Collections.singletonList(host), 50);
    assertTrue(aborted.await(5, TimeUnit.SECONDS));
    assertTrue(abortTime.get() - start >= TimeUnit.MILLISECONDS.toNanos(50));
  }

  @Test
  void testMultipleReleaseResourcesCalls() {
    // Calling releaseResources multiple times should not throw
    OpenedConnectionTracker.releaseResources();
    OpenedConnectionTracker.releaseResources();
    OpenedConnectionTracker.releaseResources();

    // Should still be able to track connections after multiple releases
    final HostSpec hostSpec = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host("instance1.cluster-xyz.us-east-1.rds.amazonaws.com")
        .build();

    final OpenedConnectionTracker tracker = new OpenedConnectionTracker(mockPluginService);
    TrackedConnectionList.Node node = tracker.populateOpenedConnectionQueue(hostSpec, mockConnection);
    assertNotNull(node);
    assertFalse(OpenedConnectionTracker.openedConnections.isEmpty());
  }
}
