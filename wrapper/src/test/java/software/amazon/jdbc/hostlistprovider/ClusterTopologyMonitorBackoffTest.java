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
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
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

  // psql: ERROR:  42883: function pg_catalog.aurora_replica_status() does not exist
  private static final SQLException PG_UNDEFINED_FUNCTION =
      new SQLException("ERROR: function pg_catalog.aurora_replica_status() does not exist", "42883");
  // mysql: ERROR 1109 (42S02): Unknown table 'REPLICA_HOST_STATUS' in information_schema
  // TopologyUtils wraps the MySQL syntax error as HY000 and keeps the original as the cause.
  private static final SQLException MYSQL_UNKNOWN_TABLE = SqlExceptionFactory.create(
      SqlState.GENERAL_ERROR,
      "The topology query is invalid: Unknown table 'REPLICA_HOST_STATUS' in information_schema",
      new SQLSyntaxErrorException("Unknown table 'REPLICA_HOST_STATUS' in information_schema", "42S02", 1109));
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

  private void awaitOpens(final int count, final long timeoutMs) throws InterruptedException {
    final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (opens.get() < count && System.nanoTime() < end) {
      TimeUnit.MILLISECONDS.sleep(10);
    }
  }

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
    return thread;
  }

  private void assertKeepsExistingRetryRate(final ClusterTopologyMonitorImpl monitor) throws InterruptedException {
    final Thread thread = runMonitor(monitor);
    awaitOpens(3, 10_000);
    stopMonitor(monitor, thread);

    assertTrue(opens.get() >= 3, "opens: " + opens.get());
    assertEquals(Collections.emptyList(), backoffAttempts);
  }

  private long timeBackOff(final ClusterTopologyMonitorImpl monitor) throws InterruptedException {
    final long start = System.nanoTime();
    monitor.backOffAfterTopologyQueryFailure(PG_UNDEFINED_FUNCTION);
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
      final String name, final ExceptionHandler handler, final SQLException error, final String rootSqlState)
      throws Exception {
    queryError.set(error);
    final ClusterTopologyMonitorImpl monitor = newMonitor(handler);
    // A caller waiting for the topology has requested an update and has since given up.
    monitor.requestToUpdateTopology.set(true);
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
      final Thread thread = runMonitor(monitor);
      awaitOpens(1, 5000);
      TimeUnit.MILLISECONDS.sleep(1500);
      stopMonitor(monitor, thread);
    } finally {
      logger.removeHandler(logHandler);
    }

    // The delays are at least 100, 100, 200, 400 and 800 ms (the first ones are lifted to the high refresh rate), so
    // at most 6 attempts fit in 1.5 s.
    assertTrue(opens.get() >= 1, "opens: " + opens.get());
    assertTrue(opens.get() <= 6, "opens: " + opens.get());
    assertEquals(1, warnings.size(), "warnings: " + warnings);
    assertTrue(warnings.get(0).contains(error.getMessage()), warnings.get(0));
    assertTrue(warnings.get(0).contains("SQLState: " + rootSqlState), warnings.get(0));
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

    assertTrue(elapsedMs >= 350, "elapsed: " + elapsedMs);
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

    assertTrue(elapsedMs < 3000, "elapsed: " + elapsedMs);
  }

  @Test
  void stopEndsTheWait() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(10_000);
    monitor.stop();

    final long elapsedMs = timeBackOff(monitor);

    assertTrue(elapsedMs < 3000, "elapsed: " + elapsedMs);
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

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlErrors")
  void callerFailsFastWhenTheServerHasNoTopologyFunction(
      final String name, final ExceptionHandler handler, final SQLException error, final String rootSqlState)
      throws Exception {
    queryError.set(error);
    final ClusterTopologyMonitorImpl monitor = newMonitor(handler);
    final Thread thread = runMonitor(monitor);

    try {
      final long start = System.nanoTime();
      final TimeoutException first = assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, 5000));
      final long firstMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      final long secondMs = timeForceRefresh(monitor, 5000);

      // The first caller is woken by the monitor, not by its own polling interval of 1 s.
      assertTrue(firstMs < 800, "first caller: " + firstMs);
      assertTrue(secondMs < 500, "second caller: " + secondMs);
      assertTrue(first.getMessage().contains(rootSqlState), first.getMessage());
    } finally {
      stopMonitor(monitor, thread);
    }
  }

  @Test
  void callersThatFailFastDoNotEndTheBackoff() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    final Thread thread = runMonitor(monitor);

    try {
      timeForceRefresh(monitor, 5000);
      final int opensAfterFirstRejection = opens.get();

      for (int i = 0; i < 20; i++) {
        assertThrows(TimeoutException.class, () -> monitor.forceRefresh(false, 5000));
      }

      // The delay after the second rejection is at least 100 ms, longer than the 20 calls take.
      assertTrue(opens.get() - opensAfterFirstRejection <= 1, "opens: " + opens.get());
    } finally {
      stopMonitor(monitor, thread);
    }
  }

  @Test
  void callerGetsTheTopologyOnceTheServerCanAnswer() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    final Thread thread = runMonitor(monitor);

    try {
      timeForceRefresh(monitor, 5000);
      queryError.set(null);

      List<?> hosts = null;
      final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (hosts == null && System.nanoTime() < end) {
        try {
          hosts = monitor.forceRefresh(false, 5000);
        } catch (TimeoutException ex) {
          // The monitor has not retried yet.
          TimeUnit.MILLISECONDS.sleep(50);
        }
      }

      assertNotNull(hosts);
      assertFalse(hosts.isEmpty());
      // A caller that arrives later is not failed any more.
      assertNotNull(monitor.forceRefresh(false, 5000));
    } finally {
      stopMonitor(monitor, thread);
    }
  }

  @Test
  void callerKeepsWaitingForOtherSqlErrors() throws Exception {
    queryError.set(PG_INSUFFICIENT_PRIVILEGE);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    final Thread thread = runMonitor(monitor);

    try {
      // Failing fast takes well under 500 ms, so a full second shows that the caller waited.
      final long elapsedMs = timeForceRefresh(monitor, 1000);

      assertTrue(elapsedMs >= 900, "elapsed: " + elapsedMs);
    } finally {
      stopMonitor(monitor, thread);
    }
  }

  @Test
  void callerWaitsAgainWhenALaterAttemptFailsDifferently() throws Exception {
    queryError.set(PG_UNDEFINED_FUNCTION);
    final ClusterTopologyMonitorImpl monitor = newMonitor(new PgExceptionHandler());
    final Thread thread = runMonitor(monitor);

    try {
      timeForceRefresh(monitor, 5000);
      queryError.set(PG_CONNECTION_FAILURE);

      long elapsedMs = 0;
      final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (elapsedMs < 500 && System.nanoTime() < end) {
        elapsedMs = timeForceRefresh(monitor, 600);
      }

      assertTrue(elapsedMs >= 500, "elapsed: " + elapsedMs);
    } finally {
      stopMonitor(monitor, thread);
    }
  }

  @Test
  void storedTopologyEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    timeBackOff(monitor);
    assertTrue(timeForceRefresh(monitor, 5000) < 500);

    monitor.updateTopologyCache(Collections.singletonList(host("instance-1.xyz.rds.amazonaws.com", HostRole.WRITER)));

    // No new topology arrives, so the caller waits for its whole timeout instead of failing fast.
    assertTrue(timeForceRefresh(monitor, 600) >= 550);
  }

  @Test
  void resetEndsTheFastFailure() throws Exception {
    final ClusterTopologyMonitorImpl monitor = newMonitorWithBackoff(1);
    timeBackOff(monitor);
    assertTrue(timeForceRefresh(monitor, 5000) < 500);

    monitor.reset();

    assertTrue(timeForceRefresh(monitor, 600) >= 550);
  }
}
