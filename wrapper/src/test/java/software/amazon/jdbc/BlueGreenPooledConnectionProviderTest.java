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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mchange.v2.c3p0.ComboPooledDataSource;
import com.mchange.v2.c3p0.WrapperConnectionPoolDataSource;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.plugin.OpenedConnectionTracker;
import software.amazon.jdbc.plugin.OpenedConnectionTracker.BlueGreenRoutingUpdate;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPools;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;

class BlueGreenPooledConnectionProviderTest {

  @ParameterizedTest
  @ValueSource(strings = {"hikari", "c3p0"})
  void switchoverDrainsIdleSessionsAndPreservesCheckedOutTransactions(final String providerName) throws Exception {
    final Connection active = physicalConnection();
    final Connection idle = physicalConnection();
    final Connection green = physicalConnection();
    final DataSource oldSource = mock(DataSource.class);
    final DataSource newSource = mock(DataSource.class);
    when(oldSource.getConnection()).thenReturn(active, idle);
    when(newSource.getConnection()).thenReturn(green);
    final PooledConnectionProvider provider;
    if ("hikari".equals(providerName)) {
      final HikariPooledConnectionProvider hikari = spy(new HikariPooledConnectionProvider());
      doReturn(hikariPool(oldSource), hikariPool(newSource))
          .when(hikari).createHikariDataSource(any(), any(), any(), any());
      provider = hikari;
    } else {
      final C3P0PooledConnectionProvider c3p0 = spy(new C3P0PooledConnectionProvider());
      doReturn(c3p0Pool(oldSource), c3p0Pool(newSource))
          .when(c3p0).createDataSource(any(), any(), any(), any());
      provider = c3p0;
    }

    final HostSpec host = new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host("orders.example").build();
    final Dialect dialect = mock(Dialect.class);
    final TargetDriverDialect driver = mock(TargetDriverDialect.class);
    final JdbcCallable<Connection, SQLException> checkout = () ->
        provider.connect("jdbc:postgresql:", dialect, driver, host, new Properties()).getConnection();
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    final BlueGreenConnectionPools before = OpenedConnectionTracker.awaitBlueGreenRouting("orders", deadline);
    try (Connection transaction = BlueGreenConnectionPools.borrow(before, checkout)) {
      transaction.setAutoCommit(false);
      BlueGreenConnectionPools.borrow(before, checkout).close();
      OpenedConnectionTracker.forBlueGreen(mock(PluginService.class))
          .startBlueGreenGrace("orders", 200, Collections.singletonList(host));
      OpenedConnectionTracker.publishBlueGreenRouting("orders", BlueGreenRoutingUpdate.ROUTING_ONLY,
          Collections.emptyList(), () -> { });
      final BlueGreenConnectionPools after = OpenedConnectionTracker.awaitBlueGreenRouting("orders", deadline);

      verify(idle, timeout(5000)).close();
      assertThrows(SQLException.class, () -> BlueGreenConnectionPools.borrow(before, checkout));
      try (Connection replacement = BlueGreenConnectionPools.borrow(after, checkout)) {
        assertFalse(replacement.isClosed());
        verify(newSource).getConnection();
        transaction.commit();
        verify(active).commit();
      }
      transaction.close();
      verify(active, timeout(5000)).close();
    } finally {
      ((CanReleaseResources) provider).releaseResources();
      OpenedConnectionTracker.releaseResources();
    }
  }

  @Test
  void poolRegisteredByAnOutstandingCheckoutIsDrainedOnlyForItsDeployment() throws Exception {
    final CountDownLatch checkoutStarted = new CountDownLatch(1);
    final CountDownLatch finishCheckout = new CountDownLatch(1);
    final CountDownLatch drained = new CountDownLatch(1);
    final CountDownLatch otherDrained = new CountDownLatch(1);
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    final BlueGreenConnectionPools orders = OpenedConnectionTracker.awaitBlueGreenRouting("orders", deadline);
    final BlueGreenConnectionPools billing = OpenedConnectionTracker.awaitBlueGreenRouting("billing", deadline);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      // The in-flight checkout can still create a native pool after the monitor rotates the generation.
      final Future<Boolean> checkout = executor.submit(() -> BlueGreenConnectionPools.borrow(orders, () -> {
        checkoutStarted.countDown();
        try {
          assertTrue(finishCheckout.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException ex) {
          throw new SQLException(ex);
        }
        BlueGreenConnectionPools.track(CountDownLatch.class, drained, CountDownLatch::countDown);
        return true;
      }));
      BlueGreenConnectionPools.borrow(billing, () -> {
        BlueGreenConnectionPools.track(CountDownLatch.class, otherDrained, CountDownLatch::countDown);
        return true;
      });
      assertTrue(checkoutStarted.await(5, TimeUnit.SECONDS));
      OpenedConnectionTracker.forBlueGreen(mock(PluginService.class))
          .startBlueGreenGrace("orders", 200, Collections.emptyList());
      assertThrows(SQLException.class, () -> BlueGreenConnectionPools.borrow(orders, () -> true));
      finishCheckout.countDown();
      assertTrue(checkout.get(5, TimeUnit.SECONDS));
      assertTrue(drained.await(5, TimeUnit.SECONDS));
      assertEquals(1, otherDrained.getCount());
      assertTrue(BlueGreenConnectionPools.borrow(billing, () -> true));
    } finally {
      finishCheckout.countDown();
      executor.shutdownNow();
      OpenedConnectionTracker.releaseResources();
    }
  }

  private static Connection physicalConnection() throws SQLException {
    final Connection connection = mock(Connection.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(connection.isValid(anyInt())).thenReturn(true);
    return connection;
  }

  private static HikariDataSource hikariPool(final DataSource source) {
    final HikariConfig config = new HikariConfig();
    config.setDataSource(source);
    config.setMinimumIdle(0);
    config.setMaximumPoolSize(2);
    config.setInitializationFailTimeout(-1);
    return new HikariDataSource(config);
  }

  private static ComboPooledDataSource c3p0Pool(final DataSource source) {
    final ComboPooledDataSource pool = new ComboPooledDataSource();
    pool.setMinPoolSize(0);
    pool.setInitialPoolSize(0);
    pool.setMaxPoolSize(2);
    pool.setAcquireIncrement(1);
    pool.setAcquireRetryAttempts(1);
    pool.setCheckoutTimeout(3000);
    ((WrapperConnectionPoolDataSource) pool.getConnectionPoolDataSource()).setNestedDataSource(source);
    return pool;
  }
}
