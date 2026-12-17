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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.events.EventPublisher;

/**
 * In panic mode the monitor probes the instances of the stored topology. When none of them can be reached, it must
 * eventually go back to the initial host, which may know about instances the stored topology does not.
 */
class ClusterTopologyMonitorPanicFallbackTest {

  private static final long RETRY_DELAY_MS = 400;
  private static final long ATTEMPT_TIMEOUT_MS = 5000;

  private static final HostSpec INITIAL_HOST = host("my-cluster.cluster-ro-xyz.us-east-2.rds.amazonaws.com", null,
      HostRole.READER);
  private static final HostSpec INSTANCE_TEMPLATE = host("?.xyz.us-east-2.rds.amazonaws.com", null, HostRole.WRITER);
  // Renamed since the topology was stored, so its endpoint no longer resolves.
  private static final HostSpec RENAMED_INSTANCE = host("my-instance-tmp.xyz.us-east-2.rds.amazonaws.com",
      "my-instance-tmp", HostRole.WRITER);
  private static final HostSpec READER_INSTANCE = host("my-instance-1.xyz.us-east-2.rds.amazonaws.com",
      "my-instance-1", HostRole.READER);

  private @Nullable TestMonitor monitor;
  private @Nullable Thread monitorThread;
  private volatile @Nullable Throwable monitorFailure;

  @AfterEach
  void stopMonitor() throws InterruptedException {
    if (this.monitorThread != null) {
      this.monitor.requestStop();
      this.monitorThread.join(TimeUnit.SECONDS.toMillis(10));
    }
    // A monitor that died would make the "does not try the initial host" tests pass for the wrong reason.
    assertNull(this.monitorFailure, "the monitoring loop failed");
  }

  @Test
  void triesInitialHostWhenStoredInstanceIsUnreachableNoSoonerThanTheRetryDelay() throws InterruptedException {
    startMonitor(unreachable(RENAMED_INSTANCE));

    final List<Long> attempts = awaitInitialHostAttempts(2);

    assertTrue(attempts.size() >= 2, "expected a second attempt, got " + attempts.size());
    final long gapMs = TimeUnit.NANOSECONDS.toMillis(attempts.get(1) - attempts.get(0));
    assertTrue(gapMs >= RETRY_DELAY_MS, "the retry came after " + gapMs + " ms");
  }

  @Test
  void doesNotTryInitialHostWhileAReaderIsConnected() throws InterruptedException {
    startMonitor(connectedReader(READER_INSTANCE));

    assertNoInitialHostAttemptAfterTheRetryDelay();
  }

  @Test
  void doesNotTryInitialHostAfterAConfigurationError() throws InterruptedException {
    final TestMonitor monitor = unreachable(RENAMED_INSTANCE);
    monitor.recordFatalError(new SQLException("misconfigured"));
    startMonitor(monitor);

    assertNoInitialHostAttemptAfterTheRetryDelay();
  }

  @Test
  void doesNotTryInitialHostWhenTheRetryIsNotAllowed() throws InterruptedException {
    final TestMonitor monitor = unreachable(RENAMED_INSTANCE);
    monitor.initialHostRetryAllowed = false;
    startMonitor(monitor);

    assertNoInitialHostAttemptAfterTheRetryDelay();
  }

  private static TestMonitor unreachable(final HostSpec... storedHosts) {
    return new TestMonitor(Arrays.asList(storedHosts), false);
  }

  private static TestMonitor connectedReader(final HostSpec reader) {
    return new TestMonitor(Collections.singletonList(reader), true);
  }

  private void startMonitor(final TestMonitor monitor) {
    this.monitor = monitor;
    this.monitorThread = new Thread(() -> {
      try {
        monitor.monitor();
      } catch (Exception e) {
        this.monitorFailure = e;
      }
    });
    this.monitorThread.start();
  }

  private List<Long> awaitInitialHostAttempts(final int attempts) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ATTEMPT_TIMEOUT_MS);
    while (this.monitor.initialHostAttemptNanos.size() < attempts && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(10);
    }
    return new ArrayList<>(this.monitor.initialHostAttemptNanos);
  }

  private void assertNoInitialHostAttemptAfterTheRetryDelay() throws InterruptedException {
    TimeUnit.MILLISECONDS.sleep(RETRY_DELAY_MS * 2);
    assertEquals(0, this.monitor.initialHostAttemptNanos.size());
  }

  private static HostSpec host(final String host, final @Nullable String hostId, final HostRole role) {
    final HostSpecBuilder builder = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host(host).port(5432).role(role);
    if (hostId != null) {
      builder.hostId(hostId);
    }
    return builder.build();
  }

  private static FullServicesContainer services() {
    final FullServicesContainer services = mock(FullServicesContainer.class);
    final PluginService pluginService = mock(PluginService.class);
    when(services.getPluginService()).thenReturn(pluginService);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    when(services.getEventPublisher()).thenReturn(mock(EventPublisher.class));
    return services;
  }

  /** Runs the real monitoring loop. Only the I/O edges are replaced. */
  private static final class TestMonitor extends ClusterTopologyMonitorImpl {
    final List<HostSpec> storedHosts;
    final boolean nodesConnected;
    final List<Long> initialHostAttemptNanos = new CopyOnWriteArrayList<>();
    volatile boolean initialHostRetryAllowed = true;

    TestMonitor(final List<HostSpec> storedHosts, final boolean nodesConnected) {
      super(services(), mock(TopologyUtils.class), "my-cluster", INITIAL_HOST, new Properties(),
          INSTANCE_TEMPLATE, TimeUnit.SECONDS.toNanos(30), TimeUnit.MILLISECONDS.toNanos(10));
      this.storedHosts = storedHosts;
      this.nodesConnected = nodesConnected;
    }

    void requestStop() {
      this.stop.set(true);
    }

    @Override
    long getInitialHostRetryDelayNano() {
      return TimeUnit.MILLISECONDS.toNanos(RETRY_DELAY_MS);
    }

    @Override
    boolean canRetryInitialHost() {
      return this.initialHostRetryAllowed;
    }

    @Override
    protected @Nullable List<HostSpec> getStoredHosts() {
      return this.storedHosts;
    }

    @Override
    protected @Nullable List<HostSpec> openAnyConnectionAndUpdateTopology() {
      // The initial host is unreachable too.
      this.initialHostAttemptNanos.add(System.nanoTime());
      return null;
    }

    @Override
    protected Runnable getNodeMonitoringWorker(
        final HostSpec hostSpec, final @Nullable HostSpec writerHostSpec, final boolean someRegionsInaccessible) {
      if (this.nodesConnected && hostSpec.getHostId() != null) {
        // Published here, on the monitoring thread, so the monitor never sees the connected node as missing.
        this.readerTopologiesById.put(hostSpec.getHostId(), Collections.singletonList(hostSpec));
      }
      // An unreachable host fails every connect, so the worker retries until it is stopped.
      return () -> {
        while (!this.nodeThreadsStop.get() && !this.stop.get()) {
          try {
            TimeUnit.MILLISECONDS.sleep(10);
          } catch (InterruptedException e) {
            return;
          }
        }
      };
    }
  }
}
