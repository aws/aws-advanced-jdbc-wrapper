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
import java.util.ArrayList;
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

  private static final String CLUSTER_ID = "cluster-id";
  private static final long HIGH_REFRESH_RATE_MS = 100;

  // --- Timing. Every bound below leaves room for a slow build machine. ---

  // How long forceRefresh lets a caller wait when the test expects an answer, not a timeout.
  private static final long CALLER_TIMEOUT_MS = 5000;
  // A short caller timeout, for checks that the caller waited for all of it.
  private static final long SHORT_TIMEOUT_MS = 600;
  // Margin for the timer when checking that a wait lasted its whole length.
  private static final long TIMER_SLACK_MS = 50;
  // A caller that fails fast returns well within this.
  private static final long FAST_FAILURE_MS = 500;
  // A caller woken by the monitor returns before its own 1 s polling interval would have ended its wait.
  private static final long WOKEN_BY_MONITOR_MS = 800;
  // A wait of 10 s that something ends returns well within this.
  private static final long ENDED_WAIT_MS = 3000;
  // A backoff long enough that nothing in the test ends it by itself.
  private static final long LONG_BACKOFF_MS = 10_000;
  // Upper bound for conditions the test polls for.
  private static final long POLL_TIMEOUT_MS = 10_000;

  // --- Errors, as the servers return them. ---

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

  // --- The fake database and what the test observes. ---

  private final PluginService pluginService = mock(PluginService.class);
  private final TopologyUtils topologyUtils = mock(TopologyUtils.class);
  private final StorageService storageService = new TestStorageServiceImpl(mock(EventPublisher.class));
  private final HostSpec initialHost = host("db.example.internal", HostRole.WRITER);

  // What the next connection attempt and topology query fail with; null means they succeed.
  private final AtomicReference<@Nullable SQLException> connectError = new AtomicReference<>(null);
  private final AtomicReference<@Nullable SQLException> queryError = new AtomicReference<>(null);
  // Runs each time the monitor opens a connection, before the attempt succeeds or fails.
  private volatile Runnable beforeConnect = () -> { };
  // Runs each time the monitor computes a backoff, just before it starts waiting.
  private volatile Runnable beforeBackoffWait = () -> { };

  private final AtomicInteger opens = new AtomicInteger();
  private final List<Integer> backoffAttempts = new CopyOnWriteArrayList<>();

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

  // ===== The monitor backs off =====

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlErrors")
  void sqlErrorRetriesOnGrowingDelayAndWarnsOnce(
      final String name, final ExceptionHandler handler, final SQLException error, final String serverSqlState)
      throws Exception {
    queryError.set(error);
    final ClusterTopologyMonitorImpl monitor = newMonitor(handler);
    // A caller waiting for the topology has requested an update and has since given up.
    monitor.requestToUpdateTopology.set(true);
    final long observationMs = 1500;

    final List<String> warnings = warningsLoggedDuring(() -> {
      final Thread thread = runMonitor(monitor);
      awaitOpens(1);
      TimeUnit.MILLISECONDS.sleep(observationMs);
      stopMonitor(monitor, thread);
    });

    // The delays are at least 100, 100, 200, 400 and 800 ms (the first ones are lifted to the high refresh rate), so
    // at most 6 attempts fit in 1.5 s.
    assertTrue(opens.get() >= 1, "opens: " + opens.get());
    assertTrue(opens.get() <= 6, "opens: " + opens.get());
    assertEquals(1, warnings.size(), "warnings: " + warnings);
    final String warning = warnings.get(0);
    assertTrue(warning.contains(error.getMessage()), warning);
    assertTrue(warning.contains("SQLState: " + serverSqlState), warning);
    assertTrue(warning.contains("wrapperDialect"), warning);
  }

  /** The dialect does not recognize this error, so TopologyUtils wraps it as a plain HY000. */
  @Test
  void warningNamesTheServerSqlStateOfAnUnrecognizedMysqlError() throws Exception {
    final SQLException serverError = new SQLSyntaxErrorException("SELECT command denied", "42000", 1142);
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);

    final List<String> warnings = warningsLoggedDuring(() ->
        monitor.backOffAfterTopologyQueryFailure(new SQLException("Invalid query", "HY000", serverError), null));

    assertEquals(1, warnings.size(), "warnings: " + warnings);
    assertTrue(warnings.get(0).contains("SQLState: 42000"), warnings.get(0));
  }

  @Test
  void configuredHighRefreshRateIsTheMinimumDelay() throws Exception {
    final long elapsedMs = millisToBackOffOnce(newMonitorWithBackoff(10));

    assertTrue(elapsedMs >= HIGH_REFRESH_RATE_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void requestMadeBeforeTheFailedAttemptDoesNotEndTheWait() throws Exception {
    final long backoffMs = 400;
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(backoffMs);
    monitor.requestToUpdateTopology.set(true);

    final long elapsedMs = millisToBackOffOnce(monitor);

    assertTrue(elapsedMs >= backoffMs - TIMER_SLACK_MS, "elapsed: " + elapsedMs);
    assertFalse(monitor.requestToUpdateTopology.get());
  }

  @Test
  void newRequestEndsTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(LONG_BACKOFF_MS);
    // The backoff is computed after the stale request was consumed, so a request made after this point is a new one.
    final CountDownLatch waitStarting = new CountDownLatch(1);
    beforeBackoffWait = waitStarting::countDown;
    final Thread requester = startDaemon(() -> {
      waitStarting.await();
      monitor.wakeUpMonitoringLoop();
    });

    final long elapsedMs = millisToBackOffOnce(monitor);
    requester.join();

    assertTrue(elapsedMs < ENDED_WAIT_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void stopEndsTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(LONG_BACKOFF_MS);
    monitor.stop();

    final long elapsedMs = millisToBackOffOnce(monitor);

    assertTrue(elapsedMs < ENDED_WAIT_MS, "elapsed: " + elapsedMs);
  }

  @Test
  void delayGrowsWithEveryRejectedAttemptAndStartsOverAfterReset() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);

    millisToBackOffOnce(monitor);
    millisToBackOffOnce(monitor);
    monitor.reset();
    millisToBackOffOnce(monitor);

    assertEquals(Arrays.asList(0, 1, 0), backoffAttempts);
  }

  // ===== The monitor keeps the existing retry rate =====

  /** A network failure is what a failover looks like, so the existing retry rate is kept. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("networkErrors")
  void networkErrorKeepsTheExistingRetryRate(
      final String name, final ExceptionHandler handler, final SQLException error) throws Exception {
    queryError.set(error);

    assertKeepsTheExistingRetryRate(newMonitor(handler));
  }

  @Test
  void connectionFailureKeepsTheExistingRetryRate() throws Exception {
    connectError.set(new SQLException("Connection refused", "08001"));

    assertKeepsTheExistingRetryRate(newMonitor(new PgExceptionHandler()));
  }

  /** A node monitor queries over its own connection, so its error says nothing about the main loop's attempt. */
  @Test
  void rejectionOnAnotherConnectionKeepsTheExistingRetryRate() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    queryError.set(PG_UNDEFINED_FUNCTION);
    connectError.set(new SQLException("Connection refused", "08001"));
    beforeConnect = () -> monitor.fetchTopologyAndUpdateCache(mock(Connection.class), new ArrayList<>());

    assertKeepsTheExistingRetryRate(monitor);
  }

  /** The reset stands for a Blue/Green switchover, where a MonitorResetEvent clears the topology cache. */
  @Test
  void monitorThatFetchedATopologyBeforeKeepsTheExistingRetryRate() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    assertNotNull(monitor.fetchTopologyAndUpdateCache(mock(Connection.class), new ArrayList<>()));
    assertNotNull(storedTopology());
    monitor.reset();
    assertNull(storedTopology());
    queryError.set(PG_UNDEFINED_FUNCTION);

    assertKeepsTheExistingRetryRate(monitor);
  }

  // ===== Callers fail fast when the server has no topology =====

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
    final long firstMs = millisSince(start);
    final long secondMs = millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS);

    assertTrue(firstMs < WOKEN_BY_MONITOR_MS, "first caller: " + firstMs);
    assertTrue(secondMs < FAST_FAILURE_MS, "second caller: " + secondMs);
    assertTrue(first.getMessage().contains(serverSqlState), first.getMessage());
  }

  /** A dialect can recognize an error by its error code alone, so the SQLState may be missing. */
  @Test
  void callerFailsFastWhenTheServerErrorHasNoSqlState() throws Exception {
    queryError.set(new TopologyUnavailableSQLException(new SQLException("not supported", null, 1235)));
    final ClusterTopologyMonitorImpl monitor = newMonitor(new MySQLExceptionHandler());
    runMonitor(monitor);

    assertTrue(millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS) < WOKEN_BY_MONITOR_MS);
  }

  @Test
  void callersThatFailFastDoNotEndTheBackoff() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler(), 2000L);
    runMonitor(monitor);
    millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS);
    final int opensAfterFirstRejection = opens.get();

    // The monitor checks for a request every 50 ms, so the callers keep calling for longer than that.
    final long callingPeriodMs = 300;
    final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(callingPeriodMs);
    while (System.nanoTime() < end) {
      millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS);
      TimeUnit.MILLISECONDS.sleep(10);
    }

    // One open is allowed: a caller that read the state just before it was published can still make a request.
    assertTrue(opens.get() - opensAfterFirstRejection <= 1, "opens: " + opens.get());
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
      millisToBackOffOnce(monitor);
      releasedAt = System.nanoTime();
    }
    caller.join(CALLER_TIMEOUT_MS);
    final long elapsedMs = millisSince(releasedAt);

    assertFalse(caller.isAlive(), "the caller is still waiting");
    assertInstanceOf(TimeoutException.class, callerResult.get());
    assertTrue(callerResult.get().getMessage().contains("42883"), String.valueOf(callerResult.get()));
    assertTrue(elapsedMs < FAST_FAILURE_MS, "elapsed: " + elapsedMs);
  }

  // ===== Callers wait for a topology again =====

  @Test
  void callerGetsTheTopologyOnceTheServerCanAnswer() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    runMonitor(monitor);
    millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS);

    queryError.set(null);
    final AtomicReference<@Nullable List<HostSpec>> hosts = new AtomicReference<>(null);
    pollUntil(() -> {
      try {
        hosts.set(monitor.forceRefresh(false, CALLER_TIMEOUT_MS));
      } catch (TimeoutException ex) {
        // The monitor has not retried yet.
      }
      return hosts.get() != null;
    }, POLL_TIMEOUT_MS);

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

    assertWaitedTheWholeShortTimeout(millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS));
  }

  @Test
  void callerWaitsAgainWhenALaterAttemptFailsDifferently() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    runMonitor(monitor);
    millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS);

    queryError.set(PG_CONNECTION_FAILURE);

    // Callers fail fast until the monitor's next attempt fails differently, then they wait again.
    assertTrue(pollUntil(
        () -> millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS) >= SHORT_TIMEOUT_MS - TIMER_SLACK_MS,
        POLL_TIMEOUT_MS));
  }

  @Test
  void storedTopologyEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    millisToBackOffOnce(monitor);
    assertTrue(millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS) < FAST_FAILURE_MS);

    monitor.updateTopologyCache(Collections.singletonList(host("instance-1.xyz.rds.amazonaws.com", HostRole.WRITER)));

    // No new topology arrives, so the caller waits for its whole timeout instead of failing fast.
    assertWaitedTheWholeShortTimeout(millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS));
  }

  /** The query failed first, but another connection stored a topology before the monitor recorded the failure. */
  @Test
  void rejectionRecordedAfterAStoredTopologyDoesNotFailCallers() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    monitor.updateTopologyCache(Collections.singletonList(host("instance-1.xyz.rds.amazonaws.com", HostRole.WRITER)));

    millisToBackOffOnce(monitor);

    assertWaitedTheWholeShortTimeout(millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS));
  }

  @Test
  void resetEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    millisToBackOffOnce(monitor);
    assertTrue(millisUntilForceRefreshTimesOut(monitor, CALLER_TIMEOUT_MS) < FAST_FAILURE_MS);

    monitor.reset();

    assertWaitedTheWholeShortTimeout(millisUntilForceRefreshTimesOut(monitor, SHORT_TIMEOUT_MS));
  }

  // ===== Monitor setup =====

  /** A monitor that waits the real, jittered backoff. */
  private ClusterTopologyMonitorImpl newMonitor(final ExceptionHandler handler) throws SQLException {
    return newMonitor(handler, null);
  }

  private ClusterTopologyMonitorImpl newMonitor(final ExceptionHandler handler, final @Nullable Long fixedBackoffMs)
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
      beforeConnect.run();
      throwIfSet(connectError);
      return mock(Connection.class);
    });
    when(topologyUtils.queryForTopology(any(), any(), any())).thenAnswer(invocation -> {
      throwIfSet(queryError);
      return Collections.singletonList(host("instance-1.xyz.us-east-2.rds.amazonaws.com", HostRole.WRITER));
    });

    return new ClusterTopologyMonitorImpl(
        services,
        topologyUtils,
        CLUSTER_ID,
        initialHost,
        new Properties(),
        host("?", HostRole.UNKNOWN),
        TimeUnit.SECONDS.toNanos(30),
        TimeUnit.MILLISECONDS.toNanos(HIGH_REFRESH_RATE_MS)) {
      @Override
      long calculateBackoffWithJitter(final int attempt) {
        backoffAttempts.add(attempt);
        beforeBackoffWait.run();
        return fixedBackoffMs != null ? fixedBackoffMs : super.calculateBackoffWithJitter(attempt);
      }
    };
  }

  /** A PostgreSQL monitor that waits the given backoff instead of the jittered one. */
  private ClusterTopologyMonitorImpl newMonitorWithBackoff(final long backoffMs) throws SQLException {
    return newMonitor(new PgExceptionHandler(), backoffMs);
  }

  /** Runs the monitor loop on its own thread. The monitor is stopped after the test unless the test stops it. */
  private Thread runMonitor(final ClusterTopologyMonitorImpl monitor) {
    final Thread thread = startDaemon(monitor::monitor);
    runningMonitor = monitor;
    monitorThread = thread;
    return thread;
  }

  private static void stopMonitor(final ClusterTopologyMonitorImpl monitor, final Thread thread)
      throws InterruptedException {
    monitor.stop();
    thread.join(5000);
    assertFalse(thread.isAlive());
  }

  // ===== Measurements =====

  private static long millisToBackOffOnce(final ClusterTopologyMonitorImpl monitor) throws InterruptedException {
    final long start = System.nanoTime();
    monitor.backOffAfterTopologyQueryFailure(PG_UNDEFINED_FUNCTION, "42883");
    return millisSince(start);
  }

  /** Calls forceRefresh, which must time out, and returns how long the call took. */
  private static long millisUntilForceRefreshTimesOut(final ClusterTopologyMonitorImpl monitor, final long timeoutMs) {
    final long start = System.nanoTime();
    assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, timeoutMs));
    return millisSince(start);
  }

  private void awaitOpens(final int count) throws Exception {
    pollUntil(() -> opens.get() >= count, CALLER_TIMEOUT_MS);
  }

  private @Nullable Topology storedTopology() {
    return storageService.get(Topology.class, CLUSTER_ID);
  }

  // ===== Assertions =====

  private void assertKeepsTheExistingRetryRate(final ClusterTopologyMonitorImpl monitor) throws Exception {
    final Thread thread = runMonitor(monitor);
    pollUntil(() -> opens.get() >= 3, POLL_TIMEOUT_MS);
    stopMonitor(monitor, thread);

    assertTrue(opens.get() >= 3, "opens: " + opens.get());
    assertEquals(Collections.emptyList(), backoffAttempts, "the monitor backed off");
  }

  private static void assertWaitedTheWholeShortTimeout(final long elapsedMs) {
    assertTrue(elapsedMs >= SHORT_TIMEOUT_MS - TIMER_SLACK_MS, "elapsed: " + elapsedMs);
  }

  // ===== Plumbing =====

  @FunctionalInterface
  private interface Action {
    void run() throws Exception;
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

  /** Starts a daemon thread. An exception ends the thread; a monitor, for example, ends through stop(). */
  private static Thread startDaemon(final Action action) {
    final Thread thread = new Thread(() -> {
      try {
        action.run();
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      } catch (Exception ex) {
        // Ends the thread.
      }
    });
    thread.setDaemon(true);
    thread.start();
    return thread;
  }

  private static void throwIfSet(final AtomicReference<@Nullable SQLException> error) throws SQLException {
    final SQLException ex = error.get();
    if (ex != null) {
      throw ex;
    }
  }

  private static long millisSince(final long startNanos) {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
  }

  private static HostSpec host(final String name, final HostRole role) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host(name).port(5432).role(role).build();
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
}
