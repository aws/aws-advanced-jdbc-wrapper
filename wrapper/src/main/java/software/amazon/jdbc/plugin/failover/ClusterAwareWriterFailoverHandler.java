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

package software.amazon.jdbc.plugin.failover;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.util.ExecutorFactory;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.LogUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.ServiceUtility;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.Utils;

/**
 * An implementation of WriterFailoverHandler.
 *
 * <p>Writer Failover Process goal is to re-establish connection to a writer. Connection to a writer
 * may be disrupted either by temporary network issue, or due to writer host unavailability during
 * cluster failover. This handler tries both approaches in parallel: 1) try to re-connect to the
 * same writer host, 2) try to update cluster topology and connect to a newly elected writer.
 */
public class ClusterAwareWriterFailoverHandler implements WriterFailoverHandler {
  private static final Logger LOGGER = Logger.getLogger(ClusterAwareWriterFailoverHandler.class.getName());
  protected static final WriterFailoverResult DEFAULT_RESULT =
      new WriterFailoverResult(false, false, null, null, "None");

  protected final Properties initialConnectionProps;
  protected final FullServicesContainer servicesContainer;
  protected final PluginService pluginService;
  protected final ReaderFailoverHandler readerFailoverHandler;
  protected final Map<String, HostAvailability> hostAvailabilityMap = new ConcurrentHashMap<>();
  protected int maxFailoverTimeoutMs = 60000; // 60 sec
  protected int readTopologyIntervalMs = 5000; // 5 sec
  protected int reconnectWriterIntervalMs = 5000; // 5 sec

  public ClusterAwareWriterFailoverHandler(
      final FullServicesContainer servicesContainer,
      final ReaderFailoverHandler readerFailoverHandler,
      final Properties initialConnectionProps) {
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.readerFailoverHandler = readerFailoverHandler;
    this.initialConnectionProps = initialConnectionProps;
  }

  public ClusterAwareWriterFailoverHandler(
      final FullServicesContainer servicesContainer,
      final ReaderFailoverHandler readerFailoverHandler,
      final Properties initialConnectionProps,
      final int failoverTimeoutMs,
      final int readTopologyIntervalMs,
      final int reconnectWriterIntervalMs) {
    this(
        servicesContainer,
        readerFailoverHandler,
        initialConnectionProps);
    this.maxFailoverTimeoutMs = failoverTimeoutMs;
    this.readTopologyIntervalMs = readTopologyIntervalMs;
    this.reconnectWriterIntervalMs = reconnectWriterIntervalMs;
  }

  @Override
  public Map<String, HostAvailability> getHostAvailabilityMap() {
    return this.hostAvailabilityMap;
  }

  @Override
  public WriterFailoverResult failover(final List<HostSpec> currentTopology) throws SQLException {
    if (Utils.isNullOrEmpty(currentTopology)) {
      LOGGER.severe(() -> Messages.get("ClusterAwareWriterFailoverHandler.failoverCalledWithInvalidTopology"));
      return DEFAULT_RESULT;
    }

    final boolean singleTask =
        this.pluginService.getDialect().getFailoverRestrictions().contains(FailoverRestriction.DISABLE_TASK_A);

    final ExecutorService executorService =
        ExecutorFactory.newFixedThreadPool(2, "failover");
    final CompletionService<WriterFailoverResult> completionService = new ExecutorCompletionService<>(executorService);
    submitTasks(currentTopology, executorService, completionService, singleTask);

    try {
      final long startTimeNano = System.nanoTime();
      WriterFailoverResult result = getNextResult(executorService, completionService, this.maxFailoverTimeoutMs);
      if (result.isConnected() || result.getException() != null || singleTask) {
        return result;
      }

      final long endTimeNano = System.nanoTime();
      final long durationMs = TimeUnit.NANOSECONDS.toMillis(endTimeNano - startTimeNano);
      final long remainingTimeMs = this.maxFailoverTimeoutMs - durationMs;

      if (remainingTimeMs > 0) {
        result = getNextResult(executorService, completionService, remainingTimeMs);
        if (result.isConnected() || result.getException() != null) {
          return result;
        }
      }

      LOGGER.fine(() -> Messages.get("ClusterAwareWriterFailoverHandler.failedToConnectToWriterInstance"));
      return DEFAULT_RESULT;
    } finally {
      if (!executorService.isTerminated()) {
        executorService.shutdownNow(); // terminate all remaining tasks
      }
    }
  }

  private void submitTasks(
      final List<HostSpec> currentTopology,
      final ExecutorService executorService,
      final CompletionService<WriterFailoverResult> completionService,
      final boolean singleTask) throws SQLException {
    final HostSpec writerHost = Utils.getWriter(currentTopology);
    // Each task should get its own service container since they execute concurrently and PluginService was not
    // designed to be thread-safe
    if (!singleTask) {
      completionService.submit(
          new ReconnectToWriterHandler(
              this.newServicesContainer(),
              this.hostAvailabilityMap,
              writerHost,
              this.initialConnectionProps,
              this.reconnectWriterIntervalMs));
    }

    completionService.submit(
        new WaitForNewWriterHandler(
            this.newServicesContainer(),
            this.hostAvailabilityMap,
            this.readerFailoverHandler,
            writerHost,
            this.initialConnectionProps,
            this.readTopologyIntervalMs,
            currentTopology));

    executorService.shutdown();
  }

  protected FullServicesContainer newServicesContainer() throws SQLException {
    FullServicesContainer fullServicesContainer = ServiceUtility.getInstance().createMinimalServiceContainer(
        this.servicesContainer, this.initialConnectionProps);
    fullServicesContainer.getHostListProviderService().setInitialConnectionHostSpec(
        this.pluginService.getInitialConnectionHostSpec());
    return fullServicesContainer;
  }

  private WriterFailoverResult getNextResult(
      final ExecutorService executorService,
      final CompletionService<WriterFailoverResult> completionService,
      final long timeoutMs) throws SQLException {
    try {
      final Future<WriterFailoverResult> firstCompleted = completionService.poll(
          timeoutMs, TimeUnit.MILLISECONDS);
      if (firstCompleted == null) {
        // The task was unsuccessful and we have timed out
        return DEFAULT_RESULT;
      }
      final WriterFailoverResult result = firstCompleted.get();
      if (result.isConnected()) {
        executorService.shutdownNow();
        logTaskSuccess(result);
        return result;
      }

      if (result.getException() != null) {
        executorService.shutdownNow();
        return result;
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw createInterruptedException(e);
    } catch (final ExecutionException e) {
      // return failure below
    }
    return DEFAULT_RESULT;
  }

  private void logTaskSuccess(final WriterFailoverResult result) {
    final @Nullable List<HostSpec> topology = result.getTopology();
    if (Utils.isNullOrEmpty(topology)) {
      final String taskName = result.getTaskName() == null ? "None" : result.getTaskName();
      LOGGER.severe(
          () -> Messages.get(
              "ClusterAwareWriterFailoverHandler.successfulConnectionInvalidTopology",
              new Object[] {taskName}));
      return;
    }

    if (!LOGGER.isLoggable(Level.FINE)) {
      return;
    }

    final HostSpec writerHost = Utils.getWriter(topology);
    final String newWriterHost = writerHost == null ? null : writerHost.getUrl();
    if (result.isNewHost()) {
      LOGGER.fine(
          () -> Messages.get(
              "ClusterAwareWriterFailoverHandler.successfullyConnectedToNewWriterInstance",
              new Object[] {newWriterHost}));
    } else {
      LOGGER.fine(
          () -> Messages.get(
              "ClusterAwareWriterFailoverHandler.successfullyReconnectedToWriterInstance",
              new Object[] {newWriterHost}));
    }
  }

  private SQLException createInterruptedException(final InterruptedException e) {
    // "Thread was interrupted"
    return SqlExceptionFactory.create(SqlState.GENERAL_ERROR,
        Messages.get("ClusterAwareWriterFailoverHandler.interruptedThread"),
        "70100",
        e);
  }

  /**
   * Internal class responsible for re-connecting to the current writer (aka TaskA).
   */
  private static class ReconnectToWriterHandler implements Callable<WriterFailoverResult> {
    private final PluginService taskAPluginService;
    private final Map<String, HostAvailability> availabilityMap;
    private final @Nullable HostSpec originalWriterHost;
    private final Properties props;
    private final int reconnectWriterIntervalMs;

    public ReconnectToWriterHandler(
        final FullServicesContainer servicesContainer,
        final Map<String, HostAvailability> availabilityMap,
        final @Nullable HostSpec originalWriterHost,
        final Properties props,
        final int reconnectWriterIntervalMs) {
      this.taskAPluginService = servicesContainer.getPluginService();
      this.availabilityMap = availabilityMap;
      this.originalWriterHost = originalWriterHost;
      this.props = props;
      this.reconnectWriterIntervalMs = reconnectWriterIntervalMs;
    }

    public WriterFailoverResult call() {
      final HostSpec originalWriterHost = this.originalWriterHost;
      if (originalWriterHost == null) {
        // No writer host is known for the current topology, so there is nothing to reconnect to.
        // This guard is unreachable on normal paths (writer failover always has a known writer host);
        // it mirrors the failed-result semantics used elsewhere in this task instead of throwing an NPE.
        return new WriterFailoverResult(false, false, null, null, "TaskA");
      }
      LOGGER.fine(
          () -> Messages.get(
              "ClusterAwareWriterFailoverHandler.taskAAttemptReconnectToWriterInstance",
              new Object[] {originalWriterHost.getUrl(), PropertyUtils.maskProperties(this.props)}));

      Connection conn = null;
      List<HostSpec> latestTopology = null;
      boolean success = false;

      try {
        while (Utils.isNullOrEmpty(latestTopology)) {
          try {
            if (conn != null && !conn.isClosed()) {
              conn.close();
            }

            conn = this.taskAPluginService.forceConnect(originalWriterHost, this.props);
            HostSpec initialHostSpec = this.taskAPluginService.getInitialConnectionHostSpec();
            latestTopology = this.taskAPluginService.getHostListProvider().getCurrentTopology(conn, initialHostSpec);
          } catch (final SQLException exception) {
            // Propagate exceptions that are not caused by network errors.
            if (!taskAPluginService.isNetworkException(exception, taskAPluginService.getTargetDriverDialect())) {
              LOGGER.finer(
                  () -> Messages.get(
                      "ClusterAwareWriterFailoverHandler.taskAEncounteredException",
                      new Object[] {exception}));
              return new WriterFailoverResult(false, false, null, null, "TaskA", exception);
            }
          }

          if (Utils.isNullOrEmpty(latestTopology)) {
            try {
              TimeUnit.MILLISECONDS.sleep(reconnectWriterIntervalMs);
            } catch (final InterruptedException exception) {
              Thread.currentThread().interrupt();
              return new WriterFailoverResult(false, false, latestTopology, null, "TaskA");
            }
          }
        }

        success = isCurrentHostWriter(originalWriterHost, latestTopology);
        LOGGER.finest("[TaskA] success: " + success);
        this.availabilityMap.put(originalWriterHost.getHost(), HostAvailability.AVAILABLE);
        return new WriterFailoverResult(success, false, latestTopology, success ? conn : null, "TaskA");
      } catch (final Exception ex) {
        LOGGER.severe(() -> String.valueOf(ex.getMessage()));
        return new WriterFailoverResult(false, false, null, null, "TaskA");
      } finally {
        try {
          if (conn != null && !success && !conn.isClosed()) {
            conn.close();
          }
        } catch (final Exception ex) {
          // ignore
        }
        LOGGER.finer(Messages.get("ClusterAwareWriterFailoverHandler.taskAFinished"));
      }
    }

    private boolean isCurrentHostWriter(final HostSpec originalWriterHost, final List<HostSpec> latestTopology) {
      final HostSpec latestWriter = Utils.getWriter(latestTopology);
      if (latestWriter == null) {
        return false;
      }

      final String latestWriterHostId = latestWriter.getHostId();
      return latestWriterHostId != null
            && latestWriterHostId.equals(originalWriterHost.getHostId())
          || latestWriter.getHostAndPort() != null
            && latestWriter.getHostAndPort().equalsIgnoreCase(originalWriterHost.getHostAndPort());
    }
  }

  /**
   * Internal class responsible for getting the latest cluster topology and connecting to a newly
   * elected writer (aka TaskB).
   */
  private static class WaitForNewWriterHandler implements Callable<WriterFailoverResult> {
    private final PluginService taskBPluginService;
    private final Map<String, HostAvailability> availabilityMap;
    private final ReaderFailoverHandler readerFailoverHandler;
    private final @Nullable HostSpec originalWriterHost;
    private final Properties props;
    private final int readTopologyIntervalMs;
    private @Nullable Connection currentConnection = null;
    private List<HostSpec> currentTopology;
    private @Nullable HostSpec currentReaderHost;
    private @Nullable Connection currentReaderConnection;

    public WaitForNewWriterHandler(
        final FullServicesContainer servicesContainer,
        final Map<String, HostAvailability> availabilityMap,
        final ReaderFailoverHandler readerFailoverHandler,
        final @Nullable HostSpec originalWriterHost,
        final Properties props,
        final int readTopologyIntervalMs,
        final List<HostSpec> currentTopology) {
      this.taskBPluginService = servicesContainer.getPluginService();
      this.availabilityMap = availabilityMap;
      this.readerFailoverHandler = readerFailoverHandler;
      this.originalWriterHost = originalWriterHost;
      this.props = props;
      this.readTopologyIntervalMs = readTopologyIntervalMs;
      this.currentTopology = currentTopology;
    }

    public WriterFailoverResult call() {
      LOGGER.finer(
          () -> Messages.get(
              "ClusterAwareWriterFailoverHandler.taskBAttemptConnectionToNewWriterInstance",
              new Object[] {PropertyUtils.maskProperties(this.props)}));

      try {
        boolean success = false;
        while (!success) {
          connectToReader();
          success = refreshTopologyAndConnectToNewWriter();
          if (!success) {
            closeReaderConnection();
          }
        }
        return new WriterFailoverResult(
            true,
            true,
            this.currentTopology,
            this.currentConnection,
            "TaskB");
      } catch (final InterruptedException exception) {
        Thread.currentThread().interrupt();
        return new WriterFailoverResult(false, false, null, null, "TaskB");
      } catch (final Exception ex) {
        LOGGER.severe(
            () -> Messages.get(
                "ClusterAwareWriterFailoverHandler.taskBEncounteredException",
                new Object[] {ex.getMessage()}));
        throw ex;
      } finally {
        performFinalCleanup();
        LOGGER.finer(Messages.get("ClusterAwareWriterFailoverHandler.taskBFinished"));
      }
    }

    private void connectToReader() throws InterruptedException {
      while (true) {
        try {
          final ReaderFailoverResult connResult =
              readerFailoverHandler.getReaderConnection(this.currentTopology);
          final Connection readerConnection = connResult.getConnection();
          final HostSpec readerHost = connResult.getHost();
          if (connResult.isConnected() && readerConnection != null && readerHost != null) {
            this.currentReaderConnection = readerConnection;
            this.currentReaderHost = readerHost;
            final String readerUrl = readerHost.getUrl();
            LOGGER.fine(
                () -> Messages.get(
                    "ClusterAwareWriterFailoverHandler.taskBConnectedToReader",
                    new Object[] {readerUrl}));
            break;
          }
        } catch (final SQLException e) {
          // ignore
        }
        LOGGER.fine(() -> Messages.get("ClusterAwareWriterFailoverHandler.taskBFailedToConnectToAnyReader"));
        TimeUnit.SECONDS.sleep(1);
      }
    }

    /**
     * Re-read topology and wait for a new writer.
     *
     * @return Returns true if successful.
     */
    private boolean refreshTopologyAndConnectToNewWriter() throws InterruptedException {
      boolean allowOldWriter = this.taskBPluginService.getDialect()
          .getFailoverRestrictions()
          .contains(FailoverRestriction.ENABLE_WRITER_IN_TASK_B);

      while (true) {
        try {
          // On normal paths connectToReader() has already established a reader connection; the null-guard
          // preserves behavior (no topology read without a reader connection) while satisfying null-safety.
          final Connection readerConnection = this.currentReaderConnection;
          if (readerConnection != null) {
            HostSpec initialHostSpec = this.taskBPluginService.getInitialConnectionHostSpec();
            final List<HostSpec> topology = this.taskBPluginService.getHostListProvider()
                .getCurrentTopology(readerConnection, initialHostSpec);
            if (!Utils.isNullOrEmpty(topology)) {
              if (topology.size() == 1) {
                // The currently connected reader is in a middle of failover. It's not yet connected
                // to a new writer adn works in as "standalone" node. The handler needs to
                // wait till the reader gets connected to entire cluster and fetch a proper
                // cluster topology.

                // do nothing
                final HostSpec standaloneReaderHost = this.currentReaderHost;
                LOGGER.finest(() -> Messages.get("ClusterAwareWriterFailoverHandler.standaloneNode",
                    new Object[]{standaloneReaderHost == null ? null : standaloneReaderHost.getUrl()}));

              } else {
                this.currentTopology = topology;
                final HostSpec writerCandidate = Utils.getWriter(this.currentTopology);

                if (allowOldWriter || !isSame(writerCandidate, this.originalWriterHost)) {
                  // new writer is available, and it's different from the previous writer
                  LOGGER.finest(() -> LogUtils.logTopology(this.currentTopology, "[TaskB] Topology:"));
                  if (connectToWriter(writerCandidate)) {
                    return true;
                  }
                }
              }
            }
          }
        } catch (final SQLException e) {
          LOGGER.finer(
              () -> Messages.get(
                  "ClusterAwareWriterFailoverHandler.taskBEncounteredException",
                  new Object[] {e}));
          return false;
        }

        TimeUnit.MILLISECONDS.sleep(readTopologyIntervalMs);
      }
    }

    private boolean isSame(final @Nullable HostSpec hostSpec1, final @Nullable HostSpec hostSpec2) {
      if (hostSpec1 == null || hostSpec2 == null) {
        return false;
      }

      return hostSpec1.getUrl().equals(hostSpec2.getUrl());
    }

    private boolean connectToWriter(final @Nullable HostSpec writerCandidate) {
      if (writerCandidate == null) {
        // No writer host available in the latest topology yet; report no connection so the caller
        // keeps polling. Unreachable on normal paths where a writer candidate has been elected.
        return false;
      }
      if (isSame(writerCandidate, this.currentReaderHost)) {
        LOGGER.finest(() -> Messages.get("ClusterAwareWriterFailoverHandler.alreadyWriter"));
        this.currentConnection = this.currentReaderConnection;
        return true;
      } else {
        LOGGER.fine(
            () -> Messages.get(
                "ClusterAwareWriterFailoverHandler.taskBAttemptConnectionToNewWriter",
                new Object[] {writerCandidate.getUrl()}));
        try {
          // connect to the new writer
          this.currentConnection = this.taskBPluginService.forceConnect(writerCandidate, this.props);
          this.availabilityMap.put(writerCandidate.getHost(), HostAvailability.AVAILABLE);
          return true;
        } catch (final SQLException exception) {
          this.availabilityMap.put(writerCandidate.getHost(), HostAvailability.NOT_AVAILABLE);
          return false;
        }
      }
    }

    /**
     * Close the reader connection if not done so already, and mark the relevant fields as null.
     */
    private void closeReaderConnection() {
      final Connection readerConnection = this.currentReaderConnection;
      try {
        if (readerConnection != null && !readerConnection.isClosed()) {
          readerConnection.close();
        }
      } catch (final SQLException e) {
        // ignore
      } finally {
        this.currentReaderConnection = null;
        this.currentReaderHost = null;
      }
    }

    private void performFinalCleanup() {
      // Close the reader connection if it's not needed.
      if (this.currentReaderConnection != null
          && this.currentConnection != this.currentReaderConnection) {
        try {
          this.currentReaderConnection.close();
        } catch (final SQLException e) {
          // ignore
        }
      }
    }
  }
}
