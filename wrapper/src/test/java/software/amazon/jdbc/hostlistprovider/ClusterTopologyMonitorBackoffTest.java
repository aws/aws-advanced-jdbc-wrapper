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

package software.amazon.jdbc.hostlistprovider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.exceptions.MySQLExceptionHandler;
import software.amazon.jdbc.exceptions.PgExceptionHandler;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.storage.TestStorageServiceImpl;

/**
 * Covers how {@link ClusterTopologyMonitorImpl} retries while the server rejects the topology query and the monitor
 * has never fetched a topology, for example a server that reports the Aurora markers but has no topology function.
 *
 * <p>The monitor runs its real loop, connection handler and topology cache, and the real PostgreSQL and MySQL
 * exception handlers decide what counts as a network error. Only the database is replaced: the errors below are the
 * ones a plain PostgreSQL 16 server and a plain MySQL 8.4 server return for the Aurora topology queries.
 */
class ClusterTopologyMonitorBackoffTest {

  private static final long HIGH_REFRESH_RATE_MS = 100;
  // How long forceRefresh lets a caller wait when the test expects an answer, not a timeout.
  private static final long CALLER_TIMEOUT_MS = 5000;
  // A short caller timeout, for checks that the caller waited for all of it.
  private static final long SHORT_TIMEOUT_MS = 600;
  // Margin for the timer when checking that a wait lasted its whole length.
  private static final long TIMER_SLACK_MS = 50;
  // A caller that fails fast returns well within this.
  private static final long FAST_FAILURE_MS = 500;
  // A wait of 10 s that something ends returns well within this.
  private static final long ENDED_WAIT_MS = 3000;

  // psql: ERROR:  42883: function pg_catalog.aurora_replica_status() does not exist
  // TopologyUtils asks the dialect and throws TopologyUnavailableSQLException, which keeps the server's SQLState.
  private static final SQLException PG_UNDEFINED_FUNCTION = new TopologyUnavailableSQLException(
      new SQLException("ERROR: function pg_catalog.aurora_replica_status() does not exist", "42883"));
  // mysql: ERROR 1109 (42S02): Unknown table 'REPLICA_HOST_STATUS' in information_schema
  private static final SQLSyntaxErrorException MYSQL_SERVER_UNKNOWN_TABLE =
      new SQLSyntaxErrorException("Unknown table 'REPLICA_HOST_STATUS' in information_schema", "42S02", 1109);
  // TopologyUtils still shows the MySQL syntax error as HY000 and keeps 42S02 as the server's SQLState.
  private static final SQLException MYSQL_UNKNOWN_TABLE = new TopologyUnavailableSQLException(
      Messages.get("TopologyUtils.invalidQuery", new Object[] {MYSQL_SERVER_UNKNOWN_TABLE.getMessage()}),
      "HY000",
      MYSQL_SERVER_UNKNOWN_TABLE);
  private static final SQLException PG_INSUFFICIENT_PRIVILEGE =
      new SQLException("ERROR: permission denied for function aurora_replica_status", "42501");
  private static final SQLException PG_CONNECTION_FAILURE =
      new SQLException("An I/O error occurred while sending to the backend.", "08006");
  private static final SQLException MYSQL_COMMUNICATION_FAILURE =
      new SQLException("Communications link failure", "08S01");

  private final PluginService pluginService = mock(PluginService.class);
  private final TopologyUtils topologyUtils = mock(TopologyUtils.class);
  private final StorageService storageService = new TestStorageServiceImpl(mock(EventPublisher.class));
  private final AtomicInteger opens = new AtomicInteger();
  private final List<Integer> backoffAttempts = new CopyOnWriteArrayList<>();
  private volatile Runnable beforeWait = () -> { };
  private final AtomicReference<@Nullable SQLException> connectError = new AtomicReference<>(null);
  private final AtomicReference<@Nullable SQLException> queryError = new AtomicReference<>(null);
  private final HostSpec initialHost = host("db.example.internal", HostRole.WRITER);
  private @Nullable ClusterTopologyMonitorImpl runningMonitor;
  private @Nullable Thread monitorThread;

  @AfterEach
  void stopRunningMonitor() throws InterruptedException {
    final ClusterTopologyMonitorImpl monitor = runningMonitor;
    final Thread thread = monitorThread;
    if (monitor != null && thread != null) {
      stopMonitor(monitor, thread);
    }
  }

  static Stream<Arguments> sqlErrors() {
    return Stream.of(
        Arguments.of("PostgreSQL 42883", new PgExceptionHandler(), PG_UNDEFINED_FUNCTION, "42883"),
        Arguments.of("MySQL 42S02", new MySQLExceptionHandler(), MYSQL_UNKNOWN_TABLE, "42S02"));
  }

  static Stream<Arguments> networkErrors() {
    return Stream.of(
        Arguments.of("PostgreSQL 08006", new PgExceptionHandler(), PG_CONNECTION_FAILURE),
        Arguments.of("MySQL 08S01", new MySQLExceptionHandler(), MYSQL_COMMUNICATION_FAILURE));
  }

  private static HostSpec host(final String name, final HostRole role) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host(name).port(5432).role(role).build();
  }

  private ClusterTopologyMonitorImpl newMonitor(final ExceptionHandler handler, final long fixedBackoffMs)
      throws SQLException {
    final FullServicesContainer services = mock(FullServicesContainer.class);
    final TargetDriverDialect targetDriverDialect = mock(TargetDriverDialect.class);
    when(services.getPluginService()).thenReturn(pluginService);
    when(services.getStorageService()).thenReturn(storageService);
    when(services.getEventPublisher()).thenReturn(mock(EventPublisher.class));
    when(pluginService.getTargetDriverDialect()).thenReturn(targetDriverDialect);
    when(pluginService.isNetworkException(any(Throwable.class), any()))
        .thenAnswer(invocation ->
            handler.isNetworkException((Throwable) invocation.getArgument(0), targetDriverDialect));
    when(pluginService.forceConnect(any(), any())).thenAnswer(invocation -> {
      opens.incrementAndGet();
      final SQLException error = connectError.get();
      if (error != null) {
        throw error;
      }
      return mock(Connection.class);
    });
    when(topologyUtils.queryForTopology(any(), any(), any())).thenAnswer(invocation -> {
      final SQLException error = queryError.get();
      if (error != null) {
        throw error;
      }
      return Collections.singletonList(host("instance-1.xyz.us-east-2.rds.amazonaws.com", HostRole.WRITER));
    });

    return new ClusterTopologyMonitorImpl(
        services,
        topologyUtils,
        "cluster-id",
        initialHost,
        new Properties(),
        host("?", HostRole.UNKNOWN),
        TimeUnit.SECONDS.toNanos(30),
        TimeUnit.MILLISECONDS.toNanos(HIGH_REFRESH_RATE_MS)) {
      @Override
      protected long calculateBackoffWithJitter(final int attempt) {
        backoffAttempts.add(attempt);
        beforeWait.run();
        return fixedBackoffMs >= 0 ? fixedBackoffMs : super.calculateBackoffWithJitter(attempt);
      }
    };
  }

  private ClusterTopologyMonitorImpl newMonitor(final ExceptionHandler handler) throws SQLException {
    return newMonitor(handler, -1);
  }

  private ClusterTopologyMonitorImpl newMonitorWithBackoff(final long fixedBackoffMs) throws SQLException {
    return newMonitor(new PgExceptionHandler(), fixedBackoffMs);
  }

  @FunctionalInterface
  private interface Condition {
    boolean isMet() throws Exception;
  }

  /** Checks the condition every 10 ms until it is met or the time is up, and returns whether it was met. */
  private static boolean pollUntil(final Condition condition, final long timeoutMs) throws Exception {
    final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (System.nanoTime() < end) {
      if (condition.isMet()) {
        return true;
      }
      TimeUnit.MILLISECONDS.sleep(10);
    }
    return condition.isMet();
  }

  private void awaitOpens(final int count, final long timeoutMs) throws Exception {
    pollUntil(() -> opens.get() >= count, timeoutMs);
  }

  /** Runs the monitor loop on its own thread. The monitor is stopped after the test unless the test stops it. */
  private Thread runMonitor(final ClusterTopologyMonitorImpl monitor) {
    final Thread thread = new Thread(() -> {
      try {
        monitor.monitor();
      } catch (Exception ex) {
        // The monitor ends through stop().
      }
    });
    thread.setDaemon(true);
    thread.start();
    runningMonitor = monitor;
    monitorThread = thread;
    return thread;
  }

  @FunctionalInterface
  private interface Action {
    void run() throws Exception;
  }

  /** Returns the messages of the warnings that the monitor logged while the action ran. */
  private static List<String> warningsLoggedDuring(final Action action) throws Exception {
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final Logger logger = Logger.getLogger(ClusterTopologyMonitorImpl.class.getName());
    final Handler logHandler = new Handler() {
      @Override
      public void publish(final LogRecord record) {
        if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
          warnings.add(record.getMessage());
        }
      }

      @Override
      public void flush() {
      }

      @Override
      public void close() {
      }
    };
    logger.addHandler(logHandler);
    try {
      action.run();
    } finally {
      logger.removeHandler(logHandler);
    }
    return warnings;
  }

  private void assertKeepsExistingRetryRate(final ClusterTopologyMonitorImpl monitor) throws Exception {
    final Thread thread = runMonitor(monitor);
    awaitOpens(3, 10_000);
    stopMonitor(monitor, thread);

    assertTrue(opens.get() >= 3, "opens: " + opens.get());
    assertEquals(Collections.emptyList(), backoffAttempts);
  }

  private long timeBackOff(final ClusterTopologyMonitorImpl monitor) throws InterruptedException {
    final long start = System.nanoTime();
    monitor.backOffAfterTopologyQueryFailure(PG_UNDEFINED_FUNCTION, "42883");
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
  }

  private void stopMonitor(final ClusterTopologyMonitorImpl monitor, final Thread thread) throws InterruptedException {
    monitor.stop();
    thread.join(5000);
    assertFalse(thread.isAlive());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlErrors")
  void sqlErrorRetriesOnGrowingDelayAndWarnsOnce(
      final String name, final ExceptionHandler handler, final SQLException error, final String serverSqlState)
      throws Exception {
    queryError.set(error);
    final ClusterTopologyMonitorImpl monitor = newMonitor(handler);
    // A caller waiting for the topology has requested an update and has since given up.
    monitor.requestToUpdateTopology.set(true);

    final List<String> warnings = warningsLoggedDuring(() -> {
      final Thread thread = runMonitor(monitor);
      awaitOpens(1, 5000);
      TimeUnit.MILLISECONDS.sleep(1500);
      stopMonitor(monitor, thread);
    });

    // The delays are at least 100, 100, 200, 400 and 800 ms (the first ones are lifted to the high refresh rate), so
    // at most 6 attempts fit in 1.5 s.
    assertTrue(opens.get() >= 1, "opens: " + opens.get());
    assertTrue(opens.get() <= 6, "opens: " + opens.get());
    assertEquals(1, warnings.size(), "warnings: " + warnings);
    assertTrue(warnings.get(0).contains(error.getMessage()), warnings.get(0));
    assertTrue(warnings.get(0).contains("SQLState: " + serverSqlState), warnings.get(0));
    assertTrue(warnings.get(0).contains("wrapperDialect"), warnings.get(0));
  }

  /** A network failure is what a failover looks like, so the existing retry rate is kept. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("networkErrors")
  void networkErrorKeepsTheExistingRetryRate(
      final String name, final ExceptionHandler handler, final SQLException error) throws Exception {
    queryError.set(error);
    assertKeepsExistingRetryRate(newMonitor(handler));
  }

  @Test
  void connectionFailureKeepsTheExistingRetryRate() throws Exception {
    connectError.set(new SQLException("Connection refused", "08001"));

    assertKeepsExistingRetryRate(newMonitor(new PgExceptionHandler()));
  }

  /** The reset stands for a Blue/Green switchover, where a MonitorResetEvent clears the topology cache. */
  @Test
  void monitorThatFetchedATopologyBeforeKeepsTheExistingRetryRate() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    assertNotNull(monitor.fetchTopologyAndUpdateCache(mock(Connection.class)));
    assertNotNull(storageService.get(Topology.class, "cluster-id"));
    monitor.reset();
    assertNull(storageService.get(Topology.class, "cluster-id"));
    queryError.set(PG_UNDEFINED_FUNCTION);

    assertKeepsExistingRetryRate(monitor);
  }

  @Test
  void configuredHighRefreshRateIsTheMinimumDelay() throws Exception {
    final long elapsedMs = timeBackOff(newMonitorWithBackoff(10));

    assertTrue(elapsedMs >= HIGH_REFRESH_RATE_MS - 10, "elapsed: " + elapsedMs);
  }

  @Test
  void requestMadeBeforeTheFailedAttemptDoesNotEndTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(400);
    monitor.requestToUpdateTopology.set(true);

    final long elapsedMs = timeBackOff(monitor);

    assertTrue(elapsedMs >= 400 - TIMER_SLACK_MS, "elapsed: " + elapsedMs);
    assertFalse(monitor.requestToUpdateTopology.get());
  }

  @Test
  void newRequestEndsTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(10_000);
    // The backoff is computed after the stale request was consumed, so a request made after this point is a new one.
    final CountDownLatch waitStarting = new CountDownLatch(1);
    beforeWait = waitStarting::countDown;

    final Thread requester = new Thread(() -> {
      try {
        waitStarting.await();
        monitor.wakeUpMonitoringLoop();
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
    });
    requester.start();

    final long elapsedMs = timeBackOff(monitor);
    requester.join();

    assertTrue(elapsedMs < ENDED_WAIT_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void stopEndsTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(10_000);
    monitor.stop();

    final long elapsedMs = timeBackOff(monitor);

    assertTrue(elapsedMs < ENDED_WAIT_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void delayGrowsWithEveryRejectedAttemptAndStartsOverAfterReset() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);

    timeBackOff(monitor);
    timeBackOff(monitor);
    monitor.reset();
    timeBackOff(monitor);

    assertEquals(Arrays.asList(0, 1, 0), backoffAttempts);
  }

  private long timeForceRefresh(final ClusterTopologyMonitorImpl monitor, final long timeoutMs) throws Exception {
    final long start = System.nanoTime();
    assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, timeoutMs));
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
  }

  private static void assertWaitedTheWholeTimeout(final long elapsedMs) {
    assertTrue(elapsedMs >= SHORT_TIMEOUT_MS - TIMER_SLACK_MS, "elapsed: " + elapsedMs);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlErrors")
  void callerFailsFastWhenTheServerHasNoTopology(
      final String name, final ExceptionHandler handler, final SQLException error, final String serverSqlState)
      throws Exception {
    queryError.set(error);
    final ClusterTopologyMonitorImpl monitor = newMonitor(handler);
    runMonitor(monitor);

    final long start = System.nanoTime();
    final TimeoutException first =
        assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, CALLER_TIMEOUT_MS));
    final long firstMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    final long secondMs = timeForceRefresh(monitor, CALLER_TIMEOUT_MS);

    // The first caller is woken by the monitor, not by its own polling interval of 1 s.
    assertTrue(firstMs < 800, "first caller: " + firstMs);
    assertTrue(secondMs < FAST_FAILURE_MS, "second caller: " + secondMs);
    assertTrue(first.getMessage().contains(serverSqlState), first.getMessage());
  }

  @Test
  void callersThatFailFastDoNotEndTheBackoff() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler(), 2000);
    runMonitor(monitor);

    timeForceRefresh(monitor, CALLER_TIMEOUT_MS);
    final int opensAfterFirstRejection = opens.get();

    // The monitor checks for a request every 50 ms, so the callers keep calling for longer than that.
    final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
    while (System.nanoTime() < end) {
      assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, CALLER_TIMEOUT_MS));
      Thread.sleep(10);
    }

    // One open is allowed: a caller that read the state just before it was published can still make a request.
    assertTrue(opens.get() - opensAfterFirstRejection <= 1, "opens: " + opens.get());
  }

  @Test
  void callerGetsTheTopologyOnceTheServerCanAnswer() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    runMonitor(monitor);
    timeForceRefresh(monitor, CALLER_TIMEOUT_MS);

    queryError.set(null);
    final AtomicReference<@Nullable List<HostSpec>> hosts = new AtomicReference<>(null);
    pollUntil(() -> {
      try {
        hosts.set(monitor.forceRefresh(false, CALLER_TIMEOUT_MS));
      } catch (TimeoutException ex) {
        // The monitor has not retried yet.
      }
      return hosts.get() != null;
    }, 10_000);

    assertNotNull(hosts.get());
    assertFalse(hosts.get().isEmpty());
    // A caller that arrives later is not failed any more.
    assertNotNull(monitor.forceRefresh(false, CALLER_TIMEOUT_MS));
  }

  @Test
  void callerKeepsWaitingForOtherSqlErrors() throws Exception {
    queryError.set(PG_INSUFFICIENT_PRIVILEGE);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    runMonitor(monitor);

    assertWaitedTheWholeTimeout(timeForceRefresh(monitor, SHORT_TIMEOUT_MS));
  }

  @Test
  void callerWaitsAgainWhenALaterAttemptFailsDifferently() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    runMonitor(monitor);
    timeForceRefresh(monitor, CALLER_TIMEOUT_MS);

    queryError.set(PG_CONNECTION_FAILURE);

    // Callers fail fast until the monitor's next attempt fails differently, then they wait again.
    assertTrue(pollUntil(() -> timeForceRefresh(monitor, SHORT_TIMEOUT_MS) >= SHORT_TIMEOUT_MS - TIMER_SLACK_MS,
        10_000));
  }

  /**
   * The monitor publishes the rejection while the caller is still on its way to the wait, so the caller never gets the
   * wake-up. It must still fail fast instead of sleeping until its next check.
   */
  @Test
  void callerThatMissesTheWakeUpStillFailsFast() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    final AtomicReference<@Nullable Throwable> callerResult = new AtomicReference<>(null);
    final Thread caller = new Thread(() -> {
      try {
        monitor.forceRefresh(false, CALLER_TIMEOUT_MS);
      } catch (Throwable ex) {
        callerResult.set(ex);
      }
    });
    caller.setDaemon(true);

    final long releasedAt;
    // Holding the lock stops the caller before its wait while the monitor publishes the rejection and notifies.
    synchronized (monitor.topologyUpdated) {
      caller.start();
      assertTrue(pollUntil(() -> caller.getState() == Thread.State.BLOCKED, CALLER_TIMEOUT_MS));
      timeBackOff(monitor);
      releasedAt = System.nanoTime();
    }
    caller.join(CALLER_TIMEOUT_MS);
    final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releasedAt);

    assertFalse(caller.isAlive(), "the caller is still waiting");
    assertInstanceOf(TimeoutException.class, callerResult.get());
    assertTrue(callerResult.get().getMessage().contains("42883"), String.valueOf(callerResult.get()));
    assertTrue(elapsedMs < FAST_FAILURE_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void storedTopologyEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    timeBackOff(monitor);
    assertTrue(timeForceRefresh(monitor, CALLER_TIMEOUT_MS) < FAST_FAILURE_MS);

    monitor.updateTopologyCache(Collections.singletonList(host("instance-1.xyz.rds.amazonaws.com", HostRole.WRITER)));

    // No new topology arrives, so the caller waits for its whole timeout instead of failing fast.
    assertWaitedTheWholeTimeout(timeForceRefresh(monitor, SHORT_TIMEOUT_MS));
  }

  @Test
  void resetEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    timeBackOff(monitor);
    assertTrue(timeForceRefresh(monitor, CALLER_TIMEOUT_MS) < FAST_FAILURE_MS);

    monitor.reset();

    assertWaitedTheWholeTimeout(timeForceRefresh(monitor, SHORT_TIMEOUT_MS));
  }
}
