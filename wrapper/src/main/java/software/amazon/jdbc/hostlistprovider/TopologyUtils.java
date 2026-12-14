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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.dialect.TopologyDialect;
import software.amazon.jdbc.hostavailability.HostAvailability;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.SynchronousExecutor;

/**
 * An abstract class defining utility methods that can be used to retrieve and process a variety of database topology
 * information. This class can be overridden to define logic specific to various database engine deployments
 * (e.g. Aurora, Multi-AZ, Global Aurora etc.).
 */
public abstract class TopologyUtils {
  private static final Logger LOGGER = Logger.getLogger(TopologyUtils.class.getName());
  protected static final int DEFAULT_QUERY_TIMEOUT_MS = 1000;

  protected final Executor networkTimeoutExecutor = new SynchronousExecutor();
  protected final TopologyDialect dialect;
  protected final HostSpecBuilder hostSpecBuilder;

  public TopologyUtils(
      TopologyDialect dialect,
      HostSpecBuilder hostSpecBuilder) {
    this.dialect = dialect;
    this.hostSpecBuilder = hostSpecBuilder;
  }

  /**
   * Translates an error of the topology query. A syntax error is wrapped as a general error and any other error keeps
   * its own message and SQLState, as before. When the dialect says that the server lacks what the query reads, the same
   * error is thrown as a {@link TopologyUnavailableSQLException}.
   */
  protected SQLException translateTopologyQueryError(final SQLException error) {
    final boolean unavailable = this.dialect.isTopologyQueryUnsupported(error);
    if (error instanceof SQLSyntaxErrorException) {
      final String reason = Messages.get("TopologyUtils.invalidQuery", new Object[] {error.getMessage()});
      return unavailable
          ? new TopologyUnavailableSQLException(reason, SqlState.GENERAL_ERROR.getState(), error)
          : SqlExceptionFactory.create(SqlState.GENERAL_ERROR, reason, error);
    }
    return unavailable ? new TopologyUnavailableSQLException(error) : error;
  }

  /**
   * Query the database for information for each instance in the database topology.
   *
   * @param conn             the connection to use to query the database.
   * @param initialHostSpec  the {@link HostSpec} that was used to initially connect.
   * @param instanceTemplate the template {@link HostSpec} to use when constructing new {@link HostSpec} objects from
   *                         the data returned by the topology query.
   * @return a list of {@link HostSpec} objects representing the results of the topology query.
   * @throws SQLException if an error occurs when executing the topology or processing the results.
   */
  public @Nullable List<HostSpec> queryForTopology(Connection conn, HostSpec initialHostSpec, HostSpec instanceTemplate)
      throws SQLException {
    final Pair<Integer, Boolean> networkTimeoutPair = this.setNetworkTimeout(conn);
    int originalNetworkTimeout = networkTimeoutPair.getValue1();
    boolean timeoutChanged = networkTimeoutPair.getValue2();
    try (final Statement stmt = conn.createStatement();
         final ResultSet rs = stmt.executeQuery(this.dialect.getTopologyQuery())) {
      if (rs.getMetaData().getColumnCount() == 0) {
        // We expect at least 4 columns. Note that the server may return 0 columns if failover has occurred.
        LOGGER.finest(() -> Messages.get("TopologyUtils.unexpectedTopologyQueryColumnCount"));
        return null;
      }

      return this.verifyWriter(this.getHosts(conn, rs, initialHostSpec, instanceTemplate));
    } catch (final SQLException e) {
      throw this.translateTopologyQueryError(e);
    } finally {
      if (timeoutChanged && !conn.isClosed()) {
        conn.setNetworkTimeout(networkTimeoutExecutor, originalNetworkTimeout);
      }
    }
  }

  protected Pair<Integer, Boolean> setNetworkTimeout(Connection conn) {
    int networkTimeout = -1;
    boolean timeoutChanged = false;
    try {
      networkTimeout = conn.getNetworkTimeout();
      // The topology query is not monitored by the EFM plugin, so it needs a socket timeout.
      if (networkTimeout == 0) {
        conn.setNetworkTimeout(this.networkTimeoutExecutor, DEFAULT_QUERY_TIMEOUT_MS);
        timeoutChanged = true;
      }
    } catch (SQLException e) {
      LOGGER.warning(() -> Messages.get("TopologyUtils.errorGettingNetworkTimeout", new Object[] {e.getMessage()}));
    }
    return Pair.create(networkTimeout, timeoutChanged);
  }

  protected abstract @Nullable List<HostSpec> getHosts(
      Connection conn, ResultSet rs, HostSpec initialHostSpec, HostSpec instanceTemplate) throws SQLException;

  protected @Nullable List<HostSpec> verifyWriter(@Nullable List<HostSpec> allHosts) {
    if (allHosts == null) {
      return null;
    }

    List<HostSpec> hosts = new ArrayList<>();
    List<HostSpec> writers = new ArrayList<>();
    for (HostSpec host : allHosts) {
      if (HostRole.WRITER == host.getRole()) {
        writers.add(host);
      } else {
        hosts.add(host);
      }
    }

    int writerCount = writers.size();
    if (writerCount == 0) {
      return null;
    } else if (writerCount == 1) {
      hosts.add(writers.get(0));
    } else {
      // Assume the latest updated writer instance is the current writer. Other potential writers will be ignored.
      List<HostSpec> sortedWriters = writers.stream()
          .sorted(Comparator.comparing(HostSpec::getLastUpdateTime, Comparator.nullsLast(Comparator.reverseOrder())))
          .collect(Collectors.toList());
      hosts.add(sortedWriters.get(0));
    }

    return hosts;
  }

  /**
   * Creates a {@link HostSpec} from the given topology information.
   *
   * @param instanceId       the database instance identifier, e.g. "mydb-instance-1"
   *                         or "db-WQFQKBTL2LQUPIEFIFBGENS4ZQ".
   * @param instanceName     the database instance name, e.g. "mydb-instance-1.cluster-xxxxx.region.rds.amazonaws.com".
   * @param isWriter         true if this is a writer instance, false for reader.
   * @param weight           the instance weight for load balancing.
   * @param lastUpdateTime   the timestamp of the last update to this instance's information.
   * @param initialHostSpec  the original host specification used for connecting.
   * @param instanceTemplate the template used to construct the new {@link HostSpec}.
   * @return a {@link HostSpec} representing the given information.
   */
  public HostSpec createHost(
      final @Nullable String instanceId,
      final @Nullable String instanceName,
      final boolean isWriter,
      final long weight,
      final @Nullable Timestamp lastUpdateTime,
      final HostSpec initialHostSpec,
      final HostSpec instanceTemplate) {
    return createHost(instanceId, instanceName, isWriter, weight, null,
        null, lastUpdateTime, initialHostSpec, instanceTemplate);
  }

  /**
   * Creates a {@link HostSpec} from the given topology information, including a load value.
   *
   * @param instanceId       the database instance identifier.
   * @param instanceName     the database instance name.
   * @param isWriter         true if this is a writer instance, false for reader.
   * @param weight           the instance weight for load balancing.
   * @param cpuPercent       the instance CPU utilization, in percent, or {@code null} if unknown.
   * @param lag              the instance replication lag, in milliseconds, or {@code null} if unknown.
   * @param lastUpdateTime   the timestamp of the last update to this instance's information.
   * @param initialHostSpec  the original host specification used for connecting.
   * @param instanceTemplate the template used to construct the new {@link HostSpec}.
   * @return a {@link HostSpec} representing the given information.
   */
  public HostSpec createHost(
      final @Nullable String instanceId,
      @Nullable String instanceName,
      final boolean isWriter,
      final long weight,
      final @Nullable Float cpuPercent,
      final @Nullable Float lag,
      final @Nullable Timestamp lastUpdateTime,
      final HostSpec initialHostSpec,
      final HostSpec instanceTemplate) {
    instanceName = instanceName == null ? "?" : instanceName;
    final String endpoint = instanceTemplate.getHost().replace("?", instanceName);
    final int port = instanceTemplate.isPortSpecified()
        ? instanceTemplate.getPort()
        : (initialHostSpec == null ? HostSpec.NO_PORT : initialHostSpec.getPort());

    // HostSpec.lastUpdateTime is non-null by contract; when a caller has no timestamp (null), fall back to
    // "now" - the same fallback already used by callers that fail to read the timestamp from the result set.
    final Timestamp resolvedLastUpdateTime =
        lastUpdateTime == null ? Timestamp.from(Instant.now()) : lastUpdateTime;

    final HostSpec hostSpec = this.hostSpecBuilder
        .hostId(instanceId)
        .host(endpoint)
        .port(port)
        .role(isWriter ? HostRole.WRITER : HostRole.READER)
        .availability(HostAvailability.AVAILABLE)
        .weight(weight)
        .cpuPercent(cpuPercent)
        .lagMs(lag)
        .lastUpdateTime(resolvedLastUpdateTime)
        .build();
    return hostSpec;
  }

  /**
   * Evaluate whether the given connection is to a writer instance.
   *
   * @param connection the connection to evaluate.
   * @return true if the connection is to a writer instance, false otherwise.
   * @throws SQLException if an exception occurs when querying the database or processing the database response.
   */
  public abstract boolean isWriterInstance(Connection connection) throws SQLException;
}
