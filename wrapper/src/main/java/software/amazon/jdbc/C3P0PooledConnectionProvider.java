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

import com.mchange.v2.c3p0.C3P0ProxyConnection;
import com.mchange.v2.c3p0.ComboPooledDataSource;
import java.lang.reflect.InvocationTargetException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.StringJoiner;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.cleanup.CanReleaseResources;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.plugin.bluegreen.BlueGreenConnectionPools;
import software.amazon.jdbc.targetdriverdialect.ConnectInfo;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.PropertyUtils;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.storage.SlidingExpirationCache;

public class C3P0PooledConnectionProvider implements PooledConnectionProvider, CanReleaseResources {

  /**
   * Aborts the physical connection while the c3p0 proxy is attached, then checks the broken lease in.
   */
  public static boolean abortPooledConnection(final Connection connection, final Executor executor)
      throws SQLException {
    if (!(connection instanceof C3P0ProxyConnection)) {
      return false;
    }
    final C3P0ProxyConnection proxy = (C3P0ProxyConnection) connection;
    try {
      proxy.rawConnectionOperation(Connection.class.getMethod("abort", Executor.class),
          C3P0ProxyConnection.RAW_CONNECTION, new Object[] {executor});
    } catch (InvocationTargetException ex) {
      final Throwable cause = ex.getCause();
      if (cause instanceof SQLException) {
        throw (SQLException) cause;
      }
      throw new SQLException("Unable to abort c3p0 connection", cause);
    } catch (ReflectiveOperationException ex) {
      throw new SQLException("Unable to abort c3p0 connection", ex);
    }
    proxy.close();
    return true;
  }

  private static final Logger LOGGER = Logger.getLogger(C3P0PooledConnectionProvider.class.getName());

  private static final String CONNECTION_POOL_PROPERTY_PREFIX = "cp-";

  // A null shouldDisposeFunc is valid (SlidingExpirationCache stores it in a @Nullable field); only
  // the constructor parameter is typed @NonNull, so the argument is suppressed here.
  @SuppressWarnings("argument")
  protected static final SlidingExpirationCache<Object, ComboPooledDataSource> databasePools =
      new SlidingExpirationCache<>(null, ComboPooledDataSource::close);

  protected static final Map<String, HostSelector> acceptedStrategies =
      Collections.unmodifiableMap(new HashMap<String, HostSelector>() {
        {
          put(HighestLoadHostSelector.STRATEGY_HIGHEST_LOAD, new HighestLoadHostSelector());
          put(HighestLoadHostSelector.STRATEGY_HIGHEST_LOAD_BY_CPU, HighestLoadHostSelector.byCpu());
          put(HighestLoadHostSelector.STRATEGY_HIGHEST_LOAD_BY_LAG, HighestLoadHostSelector.byLag());
          put(HighestWeightHostSelector.STRATEGY_HIGHEST_WEIGHT, new HighestWeightHostSelector());
          put(LowestLoadHostSelector.STRATEGY_LOWEST_LOAD, new LowestLoadHostSelector());
          put(LowestLoadHostSelector.STRATEGY_LOWEST_LOAD_BY_CPU, LowestLoadHostSelector.byCpu());
          put(LowestLoadHostSelector.STRATEGY_LOWEST_LOAD_BY_LAG, LowestLoadHostSelector.byLag());
          put(RandomHostSelector.STRATEGY_RANDOM, new RandomHostSelector());
          put(RoundRobinHostSelector.STRATEGY_ROUND_ROBIN, new RoundRobinHostSelector());
          put(WeightedRandomHostSelector.STRATEGY_WEIGHTED_RANDOM, new WeightedRandomHostSelector());
        }
      });
  protected static final long poolExpirationCheckNanos = TimeUnit.MINUTES.toNanos(30);
  protected static final RdsUtils rdsUtils = new RdsUtils();

  public C3P0PooledConnectionProvider() {
  }

  @Override
  public boolean acceptsUrl(@NonNull String protocol, @NonNull HostSpec hostSpec, @NonNull Properties props) {
    final RdsUrlType urlType = rdsUtils.identifyRdsType(hostSpec.getHost());
    return RdsUrlType.RDS_INSTANCE.equals(urlType);
  }

  @Override
  public boolean acceptsStrategy(@Nullable HostRole role, @NonNull String strategy) {
    return acceptedStrategies.containsKey(strategy);
  }

  @Override
  public @Nullable HostSpec getHostSpecByStrategy(
      @NonNull List<HostSpec> hosts, @Nullable HostRole role, @NonNull String strategy, @Nullable Properties props)
      throws SQLException, UnsupportedOperationException {
    final HostSelector hostSelector = acceptedStrategies.get(strategy);
    if (hostSelector == null) {
      throw new UnsupportedOperationException(
          Messages.get(
              "ConnectionProvider.unsupportedHostSpecSelectorStrategy",
              new Object[] {strategy, C3P0PooledConnectionProvider.class}));
    }

    return hostSelector.getHost(hosts, role, props);
  }

  // c3p0's setPassword accepts a null password (only the stub types it @NonNull); the
  // unconditional call with a possibly-null value is preserved.
  @SuppressWarnings("argument")
  @Override
  public @NonNull ConnectionInfo connect(@NonNull String protocol, @NonNull Dialect dialect,
      @NonNull TargetDriverDialect targetDriverDialect, @NonNull HostSpec hostSpec,
      @NonNull Properties props) throws SQLException {
    final Properties copy = PropertyUtils.copyProperties(props);
    dialect.prepareConnectProperties(copy, protocol, hostSpec, true);

    final Object poolKey = BlueGreenConnectionPools.scopeKey(hostSpec.getUrl());
    final ComboPooledDataSource ds = databasePools.computeIfAbsent(
        poolKey,
        (key) -> createDataSource(protocol, hostSpec, copy, targetDriverDialect),
        poolExpirationCheckNanos
    );

    // Leave checked-out transactions attached until their leases are returned.
    BlueGreenConnectionPools.track(ComboPooledDataSource.class, ds, pool -> {
      synchronized (pool) {
        pool.resetPoolManager(false);
        // Detach checked-out leases first, then prevent diagnostics from recreating the retired pool.
        pool.close();
      }
      databasePools.remove(poolKey);
    });
    ds.setPassword(copy.getProperty(PropertyDefinition.PASSWORD.name));

    return new ConnectionInfo(ds.getConnection(), true);
  }

  // Values come from stringPropertyNames(), so getProperty(p) is non-null; only the stub types
  // Properties.put's value @NonNull.
  @SuppressWarnings("argument")
  protected ComboPooledDataSource createDataSource(
      @NonNull String protocol,
      @NonNull HostSpec hostSpec,
      @NonNull Properties props,
      TargetDriverDialect driverDialect) {

    final Properties copy = PropertyUtils.copyProperties(props);
    final Properties poolProperties = new Properties();
    props.stringPropertyNames().stream()
        .filter(p -> p.startsWith(CONNECTION_POOL_PROPERTY_PREFIX))
        .forEach(
            p -> {
              poolProperties.put(
                  p.substring(CONNECTION_POOL_PROPERTY_PREFIX.length()),
                  props.getProperty(p));
              copy.remove(p);
            });

    ConnectInfo connectInfo;
    try {
      connectInfo = driverDialect.prepareConnectInfo(protocol, hostSpec, copy);
    } catch (SQLException ex) {
      throw new RuntimeException(ex);
    }

    final StringBuilder urlBuilder = new StringBuilder(connectInfo.url);

    final StringJoiner propsJoiner = new StringJoiner("&");
    connectInfo.props.forEach((k, v) -> {
      if (!PropertyDefinition.PASSWORD.name.equals(k) && !PropertyDefinition.USER.name.equals(k)) {
        propsJoiner.add(k + "=" + v);
      }
    });

    urlBuilder.append(connectInfo.url.contains("?") ? "&" : "?").append(propsJoiner);

    ComboPooledDataSource ds = new ComboPooledDataSource();
    ds.setJdbcUrl(urlBuilder.toString());

    final String user = connectInfo.props.getProperty(PropertyDefinition.USER.name);
    final String password = connectInfo.props.getProperty(PropertyDefinition.PASSWORD.name);
    if (user != null) {
      ds.setUser(user);
    }

    if (password != null) {
      ds.setPassword(password);
    }

    LOGGER.finest(() -> PropertyUtils.logProperties(PropertyUtils.maskProperties(poolProperties),
        "ComboPooledDataSource properties: \n"));

    if (!poolProperties.isEmpty()) {
      PropertyUtils.applyProperties(ds, poolProperties);
    }

    return ds;
  }

  @Override
  public String getTargetName() {
    return C3P0PooledConnectionProvider.class.getName();
  }

  @Override
  public void releaseResources() {
    databasePools.getEntries().forEach((key, pool) -> pool.close());
    databasePools.clear();
  }

  public void logConnections() {
    LOGGER.finest(() -> {
      final StringBuilder builder = new StringBuilder();
      databasePools.getEntries().forEach((key, dataSource) -> {
        builder.append("\t[ ");
        builder.append(key).append(":");
        builder.append("\n\t {");
        builder.append("\n\t\t").append(dataSource);
        try {
          builder.append(String.format(" %d/%d",
              dataSource.getNumBusyConnections(), dataSource.getNumConnections()));
        } catch (SQLException e) {
          // ignore
        }
        builder.append("\n\t }\n");
        builder.append("\t");
      });
      return String.format("c3p0 Pooled Connection: \n[\n%s\n]", builder);
    });
  }

  @Override
  public List<Pair<String, Object>> getSnapshotState() {
    List<Pair<String, Object>> state = new ArrayList<>();
    List<Pair<String, Object>> pools = new ArrayList<>();
    databasePools.getEntries().forEach((key, dataSource) -> {
      List<Pair<String, Object>> poolInfo = new ArrayList<>();
      poolInfo.add(Pair.create("dataSource", dataSource.toString()));
      try {
        poolInfo.add(Pair.create("busyConnections", dataSource.getNumBusyConnections()));
        poolInfo.add(Pair.create("totalConnections", dataSource.getNumConnections()));
      } catch (SQLException e) {
        // ignore
      }
      pools.add(Pair.create(key.toString(), poolInfo));
    });
    state.add(Pair.create("pools", pools));
    return state;
  }
}
