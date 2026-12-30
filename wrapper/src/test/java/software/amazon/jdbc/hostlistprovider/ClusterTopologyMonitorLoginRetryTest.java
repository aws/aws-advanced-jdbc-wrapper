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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.jdbc.ConnectionInfo;
import software.amazon.jdbc.ConnectionProvider;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.exceptions.PgExceptionHandler;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.events.EventPublisher;
import software.amazon.jdbc.util.monitoring.MonitorService;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;

/**
 * An instance can reject logins for a short time while it is coming back. A node monitoring worker has to survive
 * that, because the monitor never submits a second worker for the same host while it is in panic mode.
 */
class ClusterTopologyMonitorLoginRetryTest {

  private static final long TIMEOUT_MS = 10000;
  private static final HostSpec WRITER = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
      .host("instance-1.xyz.us-east-2.rds.amazonaws.com").hostId("instance-1").port(5432).role(HostRole.WRITER)
      .build();
  private static final HostSpec INSTANCE_TEMPLATE = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
      .host("?.xyz.us-east-2.rds.amazonaws.com").build();

  private final AtomicInteger loginAttempts = new AtomicInteger();
  private volatile int rejectedLogins;
  private volatile String rejectionSqlState = "28P01";
  private TestMonitor monitor;
  private Thread monitorThread;

  @BeforeEach
  void setUp() throws SQLException {
    final Connection connection = mock(Connection.class);

    final ConnectionProvider connectionProvider = mock(ConnectionProvider.class);
    when(connectionProvider.connect(any(), any(), any(), any(), any())).thenAnswer(invocation -> {
      if (this.loginAttempts.incrementAndGet() <= this.rejectedLogins) {
        throw new SQLException("login rejected", this.rejectionSqlState);
      }
      return new ConnectionInfo(connection, false);
    });

    final Dialect dialect = mock(Dialect.class);
    when(dialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(dialect.getHostListProviderSupplier()).thenReturn((props, url, services) -> mock(HostListProvider.class));
    when(dialect.getHostRole(connection)).thenReturn(HostRole.WRITER);

    final TopologyUtils topologyUtils = mock(TopologyUtils.class);
    when(topologyUtils.isWriterInstance(connection)).thenReturn(true);
    when(topologyUtils.queryForTopology(any(), any(), any())).thenReturn(Collections.singletonList(WRITER));

    this.monitor = new TestMonitor(services(connectionProvider, dialect), topologyUtils);
    this.monitorThread = new Thread(() -> {
      try {
        this.monitor.monitor();
      } catch (Exception e) {
        // The assertions on the monitor state report the failure.
      }
    });
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    this.monitor.requestStop();
    this.monitorThread.join(TIMEOUT_MS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"28000", "28P01"})
  void leavesPanicModeOnceLoginsSucceedAgain(final String sqlState) throws InterruptedException {
    this.rejectionSqlState = sqlState;
    this.rejectedLogins = 2;

    this.monitorThread.start();

    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
    while (this.monitor.isInPanicMode() && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(10);
    }
    assertEquals(3, this.loginAttempts.get(), "login attempts");
    assertFalse(this.monitor.isInPanicMode(), "the monitor is still in panic mode");
  }

  @Test
  void backsOffWhileLoginsKeepFailing() throws InterruptedException {
    this.rejectedLogins = Integer.MAX_VALUE;

    this.monitorThread.start();
    TimeUnit.MILLISECONDS.sleep(1500);

    // The shortest possible delays are 50, 100, 200, 400 and 800 ms, so a sixth attempt needs at least 1550 ms.
    // Retrying every 100 ms, as after a network error, would make about 15 attempts.
    final int attempts = this.loginAttempts.get();
    assertTrue(attempts >= 2 && attempts <= 6, "login attempts: " + attempts);
  }

  private static FullServicesContainer services(final ConnectionProvider connectionProvider, final Dialect dialect) {
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getDefaultConnectionProvider()).thenReturn(connectionProvider);
    when(pluginService.getDialect()).thenReturn(dialect);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    when(pluginService.getOriginalUrl()).thenReturn("jdbc:aws-wrapper:postgresql://" + WRITER.getHost() + "/db");
    when(pluginService.getDriverProtocol()).thenReturn("jdbc:postgresql://");

    final FullServicesContainer services = mock(FullServicesContainer.class);
    when(services.getPluginService()).thenReturn(pluginService);
    when(services.getStorageService()).thenReturn(mock(StorageService.class));
    when(services.getMonitorService()).thenReturn(mock(MonitorService.class));
    when(services.getEventPublisher()).thenReturn(mock(EventPublisher.class));
    when(services.getTelemetryFactory()).thenReturn(mock(TelemetryFactory.class));
    return services;
  }

  private static Properties properties() {
    final Properties properties = new Properties();
    PropertyDefinition.PLUGINS.set(properties, "");
    return properties;
  }

  /** Runs the real monitoring loop and the real node workers on a topology that is already known. */
  private static final class TestMonitor extends ClusterTopologyMonitorImpl {

    TestMonitor(final FullServicesContainer services, final TopologyUtils topologyUtils) {
      super(services, topologyUtils, "cluster-id", WRITER, properties(), INSTANCE_TEMPLATE,
          TimeUnit.SECONDS.toNanos(30), TimeUnit.MILLISECONDS.toNanos(10));
    }

    void requestStop() {
      this.stop.set(true);
      this.nodeThreadsStop.set(true);
    }

    @Override
    protected List<HostSpec> getStoredHosts() {
      return Collections.singletonList(WRITER);
    }
  }
}
