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

package software.amazon.jdbc.plugin.strategy.fastestresponse;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AtomicConnection;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.events.Event;
import software.amazon.jdbc.util.events.EventSubscriber;
import software.amazon.jdbc.util.events.MonitorResetEvent;
import software.amazon.jdbc.util.monitoring.AbstractMonitor;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryGauge;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

public class NodeResponseTimeMonitor extends AbstractMonitor implements EventSubscriber, StateSnapshotProvider {

  private static final Logger LOGGER =
      Logger.getLogger(NodeResponseTimeMonitor.class.getName());

  private static final String MONITORING_PROPERTY_PREFIX = "frt-";
  private static final int TERMINATION_TIMEOUT_SEC = 5;
  private static final int NUM_OF_MEASURES = 5;
  protected static final int DEFAULT_CONNECT_TIMEOUT_MS = 5000;
  protected static final int DEFAULT_SOCKET_TIMEOUT_MS = 5000;

  private final int intervalMs;
  private final int responseMeasurementTimeoutSec;
  private final @NonNull HostSpec hostSpec;

  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private final AtomicInteger responseTime = new AtomicInteger(Integer.MAX_VALUE);
  // getCurrentTime() is overridable only for testing and simply returns a timestamp with no dependency on
  // subclass state, so invoking it during field initialization is safe.
  @SuppressWarnings("method.invocation")
  private final AtomicLong checkTimestamp = new AtomicLong(this.getCurrentTime());

  private final @NonNull Properties props;
  private final @NonNull Properties monitoringConnProperties;
  private final @NonNull PluginService pluginService;
  private final @NonNull FullServicesContainer servicesContainer;

  private final TelemetryFactory telemetryFactory;
  private final @Nullable TelemetryGauge responseTimeMsGauge;

  private AtomicConnection monitoringConn;

  // The monitor publishes itself to the AtomicConnection it owns (this-publication), which the checker flags
  // as passing/assigning a not-yet-fully-initialized 'this'. This is safe here because AtomicConnection only
  // stores the reference. Nullable telemetry/property values assigned in this constructor are guarded elsewhere.
  @SuppressWarnings({"argument", "assignment"})
  public NodeResponseTimeMonitor(
      final @NonNull FullServicesContainer servicesContainer,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props,
      int intervalMs) {
    super(TERMINATION_TIMEOUT_SEC);

    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.hostSpec = hostSpec;
    this.props = props;
    this.intervalMs = intervalMs;
    final int responseMeasurementTimeoutMs =
        FastestResponseStrategyPlugin.RESPONSE_MEASUREMENT_TIMEOUT_MILLIS.getInteger(props);
    this.responseMeasurementTimeoutSec = responseMeasurementTimeoutMs == 0
        ? 0
        : Math.max(1, (int) TimeUnit.MILLISECONDS.toSeconds(responseMeasurementTimeoutMs));
    this.telemetryFactory = this.pluginService.getTelemetryFactory();
    this.monitoringConn = new AtomicConnection(
        this, PropertyDefinition.LOG_UNCLOSED_CONNECTIONS.getBoolean(props));

    final String nodeId = StringUtils.isNullOrEmpty(this.hostSpec.getHostId())
        ? this.hostSpec.getHost()
        : this.hostSpec.getHostId();

    this.monitoringConnProperties = PropertyUtils.copyProperties(this.props);

    // Drop inherited restrictions before the monitoring overrides are applied, so an explicit
    // '<prefix>' value below still takes effect. Response time is measured against one specific node,
    // usually a reader, so a target driver setting that rejects read-only servers would stop this
    // monitor from connecting.
    PropertyUtils.removeHostSelectionProperties(
        this.monitoringConnProperties, this.pluginService.getTargetDriverDialect());

    this.props.stringPropertyNames().stream()
        .filter(p -> p.startsWith(MONITORING_PROPERTY_PREFIX))
        .forEach(
            p -> {
              monitoringConnProperties.put(
                  p.substring(MONITORING_PROPERTY_PREFIX.length()),
                  this.props.getProperty(p));
              monitoringConnProperties.remove(p);
            });

    // The monitoring connection is not watched by any failure-detection plugin, so without these a
    // node that stops answering blocks this monitor for the OS TCP timeout. Same defaults as the
    // topology monitor; explicit values, including 'frt-' prefixed ones, take precedence.
    if (PropertyDefinition.SOCKET_TIMEOUT.getString(this.monitoringConnProperties) == null) {
      PropertyDefinition.SOCKET_TIMEOUT.set(
          this.monitoringConnProperties, String.valueOf(DEFAULT_SOCKET_TIMEOUT_MS));
    }
    if (PropertyDefinition.CONNECT_TIMEOUT.getString(this.monitoringConnProperties) == null) {
      PropertyDefinition.CONNECT_TIMEOUT.set(
          this.monitoringConnProperties, String.valueOf(DEFAULT_CONNECT_TIMEOUT_MS));
    }

    // Report current response time (in milliseconds) to telemetry engine.
    // Report -1 if response time couldn't be measured.
    this.responseTimeMsGauge = telemetryFactory.createGauge(
        String.format("frt.response.time.%s", nodeId),
        () -> this.responseTime.get() == Integer.MAX_VALUE
            ? -1
            : TimeUnit.MICROSECONDS.toMillis(this.responseTime.get()));
  }

  // Return node response time in microseconds.
  public int getResponseTime() {
    return this.responseTime.get();
  }

  public @NonNull HostSpec getHostSpec() {
    return this.hostSpec;
  }

  // For testing purposes.
  @NonNull Properties getMonitoringConnProperties() {
    return this.monitoringConnProperties;
  }

  // For testing purposes.
  void setMonitoringConnection(final @NonNull Connection connection) {
    this.monitoringConn.set(connection);
  }

  // For testing purposes.
  @Nullable Connection getMonitoringConnection() {
    return this.monitoringConn.get();
  }

  // The method is for testing purposes.
  protected long getCurrentTime() {
    return System.nanoTime();
  }

  @Override
  public void monitor() {
    TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
        "node response time thread", TelemetryTraceLevel.TOP_LEVEL);
    if (telemetryContext != null) {
      telemetryContext.setAttribute("url", hostSpec.getUrl());
    }

    try {
      while (!this.stopped.get()) {
        this.lastActivityTimestampNanos.set(System.nanoTime());
        this.openConnection();

        final Connection copyConnection = this.monitoringConn.get();
        if (copyConnection != null) {
          this.measureResponseTime(copyConnection);
        }

        TimeUnit.MILLISECONDS.sleep(this.intervalMs);
      }
    } catch (final InterruptedException intEx) {
      // exit thread
      LOGGER.finest(
          () -> Messages.get(
              "NodeResponseTimeMonitor.interruptedExceptionDuringMonitoring",
              new Object[] {this.hostSpec.getHost()}));
    } catch (final Exception ex) {
      // this should not be reached; log and exit thread
      if (LOGGER.isLoggable(Level.FINEST)) {
        LOGGER.log(
            Level.FINEST,
            Messages.get(
                "NodeResponseTimeMonitor.exceptionDuringMonitoringStop",
                new Object[]{this.hostSpec.getHost()}),
            ex); // We want to print full trace stack of the exception.
      }
    } finally {
      this.stopped.set(true);
      this.monitoringConn.clean();
      if (telemetryContext != null) {
        telemetryContext.closeContext();
      }
    }
  }

  void measureResponseTime(final @NonNull Connection connection) {
    long responseTimeSum = 0;
    int count = 0;
    boolean measurementFailed = false;

    for (int i = 0; i < NUM_OF_MEASURES; i++) {
      if (this.stopped.get()) {
        break;
      }

      final long startTime = this.getCurrentTime();
      if (!this.pluginService.getTargetDriverDialect().ping(
          connection, this.responseMeasurementTimeoutSec)) {
        measurementFailed = true;
        this.monitoringConn.compareAndSet(connection, null);
        break;
      }

      responseTimeSum += this.getCurrentTime() - startTime;
      count++;
    }

    if (!measurementFailed && count > 0) {
      // Microseconds, so that hosts answering within the same millisecond are still ordered;
      // Integer.MAX_VALUE is reserved for "not measured".
      this.responseTime.set((int) Math.min(
          Integer.MAX_VALUE - 1L, TimeUnit.NANOSECONDS.toMicros(responseTimeSum / count)));
      this.servicesContainer.getStorageService().set(
          this.hostSpec.getUrl(),
          new ResponseTimeHolder(this.hostSpec.getUrl(), this.responseTime.get()));
    } else {
      this.responseTime.set(Integer.MAX_VALUE);
      this.servicesContainer.getStorageService().remove(
          ResponseTimeHolder.class, this.hostSpec.getUrl());
    }
    this.checkTimestamp.set(this.getCurrentTime());

    LOGGER.finest(() -> Messages.get(
        "NodeResponseTimeMonitor.responseTime",
        new Object[] {this.hostSpec.getHost(), this.responseTime.get()}));
  }

  private void openConnection() {
    try {
      final Connection copyConnection = this.monitoringConn.get();
      if (copyConnection == null || copyConnection.isClosed()) {
        // open a new connection

        LOGGER.finest(() -> Messages.get(
                "NodeResponseTimeMonitor.openingConnection",
                new Object[] {this.hostSpec.getUrl()}));
        this.monitoringConn.set(this.pluginService.forceConnect(this.hostSpec, this.monitoringConnProperties));
        LOGGER.finest(() -> Messages.get(
            "NodeResponseTimeMonitor.openedConnection",
            new Object[] {this.monitoringConn.get()}));
      }
    } catch (SQLException ex) {
      this.monitoringConn.set(null);
    }
  }

  @Override
  public void close() {
    this.monitoringConn.clean();
  }

  protected void reset() {
    LOGGER.finest("Reset: " + this.hostSpec.getHost());
    this.monitoringConn.set(null);
    this.responseTime.set(Integer.MAX_VALUE);
    this.servicesContainer.getStorageService().remove(ResponseTimeHolder.class, this.hostSpec.getUrl());
    this.checkTimestamp.set(this.getCurrentTime());
  }

  @Override
  public void processEvent(Event event) {
    if (event instanceof MonitorResetEvent) {
      LOGGER.finest("MonitorResetEvent received");
      final MonitorResetEvent resetEvent = (MonitorResetEvent) event;
      if (resetEvent.getEndpoints().contains(this.hostSpec.getHost())) {
        this.reset();
      }
    }
  }

  // Checker Framework: snapshot values are intentionally nullable, but the StateSnapshotProvider contract
  // types them as Pair<String, Object> (non-null Object). Widening that interface is out of scope, so the
  // nullable value inference is suppressed locally.
  @Override
  @SuppressWarnings("type.arguments.not.inferred")
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    PropertyUtils.addSnapshotState(state, "monitoringConnProperties", this.monitoringConnProperties);
    state.add(Pair.create("intervalMs", this.intervalMs));
    state.add(Pair.create("responseMeasurementTimeoutSec", this.responseMeasurementTimeoutSec));
    state.add(Pair.create("stopped", this.stopped.get()));
    state.add(Pair.create("responseTimeMicros", this.responseTime.get()));
    Connection conn = this.monitoringConn.get();
    state.add(Pair.create("monitoringConn", conn != null ? conn.toString() : null));
    return state;
  }
}
