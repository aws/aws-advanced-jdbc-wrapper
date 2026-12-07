# Read/Write Splitting Plugin

The Read/Write Splitting Plugin adds functionality to switch between writer/reader instances via calls to the `Connection#setReadOnly` method. Upon calling `setReadOnly(true)`, the plugin will connect to a reader instance according to a [reader selection strategy](../HostSelectionStrategies.md) and direct subsequent queries to this instance. Future calls to `setReadOnly` will switch between the established writer and reader connections according to the boolean argument you supply to the `setReadOnly` method.

## Plugin Availability
The plugin is available since version 1.0.1.

## Loading the Read/Write Splitting Plugin

The Read/Write Splitting Plugin is not loaded by default. To load the plugin, include it in the `wrapperPlugins` connection parameter. If you would like to load the Read/Write Splitting Plugin alongside the failover and host monitoring plugins, the Read/Write Splitting Plugin must be listed before these plugins in the plugin chain. If it is not, failover exceptions will not be properly processed by the plugin. See the example below to properly load the Read/Write Splitting Plugin with these plugins. Although the driver performs proper plugin sorting by default (see [`autoSortWrapperPluginOrder` configuration parameter](../UsingTheJdbcDriver.md#connection-plugin-manager-parameters)), this note remains important.

```
final Properties properties = new Properties();
properties.setProperty(PropertyDefinition.PLUGINS.name, "readWriteSplitting,failover2,efm2");
```

If you would like to use the Read/Write Splitting Plugin without the failover plugin, make sure you have the `readWriteSplitting` plugin in the `wrapperPlugins` property, and that the failover plugin is not part of it.
```
final Properties properties = new Properties();
properties.setProperty(PropertyDefinition.PLUGINS.name, "readWriteSplitting");
```

> [!WARNING]
> Do not use the `readWriteSplitting`, `srw` and/or `gdbReadWriteSplitting` plugins (or their combination) at the same time for the same connection!


## Supplying the connection string

When using the Read/Write Splitting Plugin against Aurora clusters, you do not have to supply multiple instance URLs in the connection string. Instead, supply just the URL for the initial instance to which you're connecting. You must also include either the failover plugin or the Aurora host list plugin in your plugin chain so that the driver knows to query Aurora for its topology. See the section on [loading the Read/Write Splitting Plugin](#loading-the-readwrite-splitting-plugin) for more info.

For a deployment that has no topology to query, such as an RDS instance with its read replicas, name the hosts in the connection string instead. See [Using the Read/Write Splitting Plugin with a host list from the connection string](#using-the-readwrite-splitting-plugin-with-a-host-list-from-the-connection-string).

## Configuration Parameters

| Parameter                        | Available Since Version |  Value  |                                                                  Required                                                                   | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Default Value                                                                                                                    |
|----------------------------------|-------------------------|:-------:|:-------------------------------------------------------------------------------------------------------------------------------------------:|:--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------|
| `readerHostSelectorStrategy`     | 2.0.0 | String  |                                                                     No                                                                      | The name of the strategy that should be used to select a new reader host.                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `random`                                                                                                                         |
| `cachedReaderKeepAliveTimeoutMs` | 3.0.0 | Integer |                                                                     No                                                                      | The time in milliseconds to keep a reader connection alive in the cache. Default value 0 means the Wrapper will keep reusing the same cached reader connection.                                                                                                                                                                                                                                                                                                                                                                                   | 0                                                                                                                                |
| `verifyInitialConnectionRole`    | 4.0.0 | Boolean |                                                                     No                                                                      | Whether to verify the role of the initial connection by querying the database. When `true`, the plugin executes a query to confirm the connected host's actual role (writer/reader) and updates the internal host spec if it differs from the expected role. When `false`, this check is skipped, which can save time per connection but means the plugin trusts the endpoint's assumed role. See the [Initial Connection Role Verification](#initial-connection-role-verification) section for details on when it is safe to disable this check. | `true`                                                                                                                           | 
| `queryLevelLoadBalancing`        | 4.2.0 | Boolean |                                                                     No                                                                      | When `true`, select a fresh reader on each read-routing decision within an established read-only phase (query-level load balancing) instead of reusing a single sticky reader. See the [Query-level load balancing](#query-level-load-balancing) section.                                                                                                                                                                                                                                                                                        | `false`                                                                                                                          |
| `loadBalancingIncludeWriter`     | 4.2.0 | Boolean |                                                                     No                                                                      | When query-level load balancing is enabled, include the writer node as an eligible target in the reader-balancing pool.                                                                                                                                                                                                                                                                                                                                                                                                                          | `false`                                                                                                                          |
| `allowStatementRecreationOnConnectionSwitch`       | 4.4.0 | Boolean |                                                                     No                                                                      | When a read-routing decision moves execution to a different connection, re-create the already-created `Statement`/`PreparedStatement`/`CallableStatement` on the routed connection (replaying its recorded settings and, for prepared/callable statements, bound parameters and registered OUT parameters) so the query actually runs there. A statement carrying a stream/`Reader`/LOB parameter or a pending batch cannot be rebound and falls back to the current connection with a one-time warning. Set to `false` to disable rebinding. See the [Query-level load balancing](#query-level-load-balancing) section.                                                                                                                                                                                                                                                                                                                       | `true`                                                                                                                           |
| `rwTransferSessionStateOnSwitch` | 4.6.0 | Boolean |                                                                     No                                                                      | When `false`, a switch to an already-open cached reader or writer connection does not apply the session state to it; a connection opened by the switch still receives the full session state. Applies to all read/write splitting plugins. See [Read/write splitting switches](../SessionState.md#readwrite-splitting-switches) for the trade-off.                                                                                                                                                                                                | `true`                                                                                                                           |
| `singleWriterConnectionString`   | 1.0.1 | Boolean |                                                                     No                                                                      | Set to `true` when the connection string lists several comma-delimited hosts and the deployment has a single writer. The writer must be the first host in the list; the remaining hosts are treated as readers. Required to select readers from a host list supplied in the connection string. See [Using the Read/Write Splitting Plugin with a host list from the connection string](#using-the-readwrite-splitting-plugin-with-a-host-list-from-the-connection-string).                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `false`                                                                                                                          |

## Using the Read/Write Splitting Plugin with a host list from the connection string

Aurora clusters and RDS Multi-AZ DB clusters expose a topology that the driver can query, so a single
endpoint in the connection string is enough. A deployment without such a topology — for example an RDS
MySQL or RDS PostgreSQL primary with its read replicas, which are separate DB instances rather than a
cluster — has to name its hosts explicitly. List them comma-separated, put the writer first, and set
`singleWriterConnectionString` to `true` so that the first host is treated as the writer and the rest
as readers:

```java
final Properties properties = new Properties();
properties.setProperty(PropertyDefinition.PLUGINS.name, "readWriteSplitting");
properties.setProperty("singleWriterConnectionString", "true");

final Connection conn = DriverManager.getConnection(
    "jdbc:aws-wrapper:mysql://primary.xyz.us-east-1.rds.amazonaws.com:3306"
        + ",replica1.xyz.us-east-1.rds.amazonaws.com:3306"
        + ",replica2.xyz.us-east-1.rds.amazonaws.com:3306/mydb",
    properties);
```

The plugin then behaves as it does on a cluster: `setReadOnly(true)` selects one of the readers using
the configured [reader selection strategy](../HostSelectionStrategies.md), and `setReadOnly(false)`
returns to the writer. Each host is connected to individually, so plugins that act per connection —
[IAM authentication](./UsingTheIamAuthenticationPlugin.md) in particular, which mints a token per host
— work as usual.

> [!IMPORTANT]\
> Without `singleWriterConnectionString=true` every host in a comma-separated connection string is
> assumed to be a **writer**, unless it is an Aurora reader cluster endpoint. There is then no host for
> the plugin to select as a reader: reader selection fails, the read is served by the writer instead,
> and reads are never offloaded. The driver logs a warning the first time this happens on a connection.

Two things this configuration does not give you, because there is no topology to consult:

- **The host list is never refreshed.** A replica that is added, removed or replaced is not noticed;
  the list stays exactly as it was parsed from the connection string. Reflecting such a change requires
  a new connection with an updated URL.
- **There is no health monitoring of the listed hosts.** A reader that cannot be reached is skipped for
  that one selection attempt and tried again on the next one. Consider a `connectTimeout` that fails
  fast; see [AWS Advanced JDBC Wrapper
  Parameters](../UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters).

Roles, on the other hand, are verified rather than assumed: on the initial connection the plugin
queries the connected host's actual role and corrects the host list if it disagrees with the
connection string (see [Initial Connection Role Verification](#initial-connection-role-verification)).
This matters most after a replica has been promoted, at which point the host listed first is no longer
the writer. The correction applies to the connection that discovered it and is reported at `WARNING`
once per affected host, because the connection string itself needs updating.

For read traffic to be distributed across the replicas per query rather than per `setReadOnly(true)`
call, use the [Auto Read/Write Splitting Plugin](./UsingTheAutoReadWriteSplittingPlugin.md) together
with `queryLevelLoadBalancing=true`; see [Query-level load balancing](#query-level-load-balancing).

If you have exactly two endpoints to route between rather than a list of instances, the [Simple
Read/Write Splitting Plugin](./UsingTheSimpleReadWriteSplittingPlugin.md) is a better fit.

## Initial Connection Role Verification

When the Read/Write Splitting Plugin establishes an initial connection, it queries the database to verify whether the connected host is a writer or reader. This ensures the internal host spec reflects the host's actual role.

Setting `verifyInitialConnectionRole` to `false` skips this query, which can improve initial connection time. However, this means the plugin will trust the role assumed from the endpoint type without verification.

When the host list comes from the connection string rather than from a topology, a role that disagrees with the connection string is also corrected in the host list itself, so that reader and writer selection use the verified role. Because such a list is never refreshed, this correction lasts for the life of the connection and is made again on every new one. It is logged at `WARNING` the first time a given host is seen to be mislabelled, and at `FINE` on the connections after that: the message describes the connection string, which does not change between connections, and the connection string is what needs updating. A host whose role cannot be read at all — a database that will not answer a role query, or a query that fails — keeps the role declared by the connection string and is reported the same way. See [Using the Read/Write Splitting Plugin with a host list from the connection string](#using-the-readwrite-splitting-plugin-with-a-host-list-from-the-connection-string).

### When is it safe to disable?

The role check is **strongly** recommended for endpoint types where the actual role may differ from the assumed role — specifically **[Aurora Custom Endpoints](./UsingTheCustomEndpointPlugin.md)** (which may route to either writers or readers), **Aurora Instance Endpoints** (where the URL pattern may not reflect the current role after a failover) and **non-RDS endpoints** (IP addresses, custom domains). It is likewise recommended for a host list supplied in the connection string, where roles come from the ordering of the hosts alone.

For endpoint types where the role is reliably known (e.g. cluster writer/reader endpoints, Multi-AZ cluster endpoints), the check can be safely disabled.

This role check can also be safely disabled if the [Aurora Initial Connection Strategy plugin](./UsingTheAuroraInitialConnectionStrategyPlugin.md) is enabled with role verification using `verifyOpenedConnectionType`.

See the [endpoint compatibility matrix](../CompatibilityEndpoints.md) for details on which endpoint types may require this check.

## Query-level load balancing

By default the plugin uses a **sticky reader**: once `setReadOnly(true)` establishes a reader connection, subsequent reads reuse that same reader. Setting `queryLevelLoadBalancing` to `true` switches to **query-level load balancing**: within an established read-only phase, the plugin selects a fresh reader (using the configured [reader selection strategy](../HostSelectionStrategies.md)) on each read-routing decision, distributing reads across the available readers.

Rotation is confined to reader-to-reader changes within a read-only phase, so it never turns a read into a write; a write is still routed synchronously by `setReadOnly(false)`. Setting `loadBalancingIncludeWriter` to `true` additionally allows the writer node to be chosen as a balancing target.

> [!NOTE]\
> Query-level load balancing rotates readers on a *routing decision*. With the SQL-driven [Auto Read/Write Splitting Plugin](./UsingTheAutoReadWriteSplittingPlugin.md), each read statement is a routing point, so reads rotate per query. With plain `setReadOnly`-based splitting, a routing decision occurs on each `setReadOnly(true)` call.

A JDBC `Statement`/`PreparedStatement`/`CallableStatement` is bound to the connection that created it, so honoring a per-query rotation requires re-creating the statement on the routed connection. By default (`allowStatementRecreationOnConnectionSwitch=true`) the plugin does this automatically: it replays the statement's recorded settings and, for prepared/callable statements, its bound parameters and registered OUT parameters, so re-executing the same statement follows the rotation. Writes never rotate — their role is fixed at prepare time.

> [!WARNING]\
> A statement cannot be rebound if it carries a stream/`Reader`/LOB parameter or has a pending batch; in that case the plugin keeps the current connection and logs a one-time warning per reused statement object. If you set `allowStatementRecreationOnConnectionSwitch=false`, reusing a statement object across a rotation likewise falls back to the current connection with the same warning — use a fresh statement per routed query in that case. Additionally, when rotating away from a reader, ensure any open `ResultSet` on the previous reader has been fully consumed.

## Internal connection pooling

> [!WARNING]\
> If internal connection pools are enabled, database passwords may not be verified with every connection request. The initial connection request for each database instance in the cluster will verify the password, but subsequent requests may return a cached pool connection without re-verifying the password. This behavior is inherent to the nature of connection pools in general and not a bug with the driver. `ConnectionProviderManager.releaseResources` can be called to close all pools and remove all cached pool connections. See [InternalConnectionPoolPasswordWarning.java](../../../examples/AWSDriverExample/src/main/java/software/amazon/InternalConnectionPoolPasswordWarning.java) for more details.

Whenever `setReadOnly(true)` is first called on a `Connection` object, the read/write plugin will internally open a new physical connection to a reader. After this first call, the physical reader connection will be cached for the given `Connection`. By default, this cached connection will never expire, meaning all subsequent `setReadOnly(true)` calls on the same `Connection` object will keep reusing the same reader connection.
If your application frequently calls `setReadOnly`, this may have a performance impact. There are two ways to improve performance:
1. You can enable internal connection pooling to improve performance. When enabled, the wrapper driver will maintain an internal connection pool for each instance in the cluster. This allows the Read/Write Splitting Plugin to reuse connections that were established by `setReadOnly` calls on previous `Connection` objects.
2. You can also use the [`cachedReaderKeepAliveTimeoutMs` connection parameter](#reader-keep-alive-timeout). This sets an expiration time on the reader connection. When `setReadOnly(true)` is called and the reader connection has expired, the plugin will create a new reader connection using the specified [reader selection strategy](#reader-selection).

> [!NOTE]\
> Initial connections to a cluster URL will not be pooled. The driver does not pool cluster URLs because it can be problematic to pool a URL that resolves to different instances over time. The main benefit of internal connection pools is when setReadOnly is called. When setReadOnly is called (regardless of the initial connection URL), an internal pool will be created for the writer/reader that the plugin switches to and connections for that instance can be reused in the future.

The wrapper driver currently uses [Hikari](https://github.com/brettwooldridge/HikariCP) and [c3p0](https://www.mchange.com/projects/c3p0/) to create and maintain its internal connection pools. Select the pool version based on the application's runtime as described in the [Java and connection pool compatibility table](../../GettingStarted.md#java-and-connection-pool-compatibility).

### Activate and configure with built-in configuration parameters

The internal connection pool can be activated using the `connectionPoolType` parameter. This parameter should be added to the connection string along with additional configuration parameters to configure the pool itself. See [configuration parameter documentation](../UsingTheJdbcDriver.md) for more details.

For example, to activate the internal connection pool with HikariCP underlying implementation, the following parameter can be added. Users can add additional parameters to configure the pool as needed. These additional parameters should be prefixed by `cp-`. Consult with [Hikari documentation](https://github.com/brettwooldridge/HikariCP) to get configuration property names. 

```
connectionPoolType=hikari&cp-MaximumPoolSize=20&cp-MinimumIdle=1
```

To configure the internal connection pool with [c3p0](https://www.mchange.com/projects/c3p0/) as the underlying implementation, users can use the following parameters. Consult the [c3p0 documentation](https://www.mchange.com/projects/c3p0/) for more configuration parameters.

```
connectionPoolType=c3p0&cp-MaxConnectionAge=3600&cp-MaxPoolSize=15
```

The c3p0 pool keeps a separate pool for each host, database user and database, so connections for different users or databases never share physical connections.

### Activate and configure with custom connection provider

Alternative way to activate and configure internal connection pool is described below. This approach provides additional configurable options and may be helpful for some scenarios. The sample code [here](../../../examples/AWSDriverExample/src/main/java/software/amazon/ReadWriteSplittingPostgresExample.java) provides a useful example of how to enable this feature. The steps are as follows:

1.  Create an instance of `HikariPooledConnectionProvider`. The `HikariPooledConnectionProvider` constructor requires you to pass in a `HikariPoolConfigurator` function. Inside this function, you should create a `HikariConfig`, configure any desired properties on it, and return it. Note that the Hikari properties below will be set by default and will override any values you set in your function. This is done to follow desired behavior and ensure that the read/write plugin can internally establish connections to new instances.

- jdbcUrl (including the host, port, and database)
- exception override class name
- username
- password

You can optionally pass in a `HikariPoolMapping` function as a second parameter to the `HikariPooledConnectionProvider`. This allows you to decide when new connection pools should be created by defining what is included in the pool map key. A new pool will be created each time a new connection is requested with a unique key. By default, a new pool will be created for each unique instance-user-database combination. If you would like to define a different key system, you should pass in a `HikariPoolMapping` function defining this logic. A simple example is show below. Please see [ReadWriteSplittingPostgresExample.java](../../../examples/AWSDriverExample/src/main/java/software/amazon/ReadWriteSplittingPostgresExample.java) for the full example.

> [!WARNING]\
> If you do not include the username in your HikariPoolMapping function, connection pools may be shared between different users. As a result, an initial connection established with a privileged user may be returned to a connection request with a lower-privilege user without re-verifying credentials. This behavior is inherent to the nature of connection pools in general and not a bug with the driver. `ConnectionProviderManager.releaseResources` can be called to close all pools and remove all cached pool connections.

```java
props.setProperty("somePropertyValue", "1"); // used in getPoolKey
final HikariPooledConnectionProvider connProvider =
    new HikariPooledConnectionProvider(
        ReadWriteSplittingPostgresExample::getHikariConfig,
        ReadWriteSplittingPostgresExample::getPoolKey
    );
Driver.setCustomConnectionProvider(connProvider);

private static String getPoolKey(HostSpec hostSpec, Properties props) {
  // Include the URL, user, and somePropertyValue in the connection pool key so that a new
  // connection pool will be opened for each different instance-user-somePropertyValue
  // combination.
  final String user = props.getProperty(PropertyDefinition.USER.name);
  final String somePropertyValue = props.getProperty("somePropertyValue");
  return hostSpec.getUrl() + user + somePropertyValue;
}
```

2. Call `Driver.setCustomConnectionProvider`, passing in the `HikariPooledConnectionProvider` you created in step 1.

3. By default, the read/write plugin randomly selects a reader instance the first time that `setReadOnly(true)` is called. If you would like the plugin to select a reader based on a different selection strategy, please see the [Reader Selection](#reader-selection) section for more information.

4. Continue as normal: create connections and use them as needed.

5. When you are finished using all connections, call `ConnectionProviderManager.releaseResources`.

> [!IMPORTANT]\
> You must call `ConnectionProviderManager.releaseResources` to close the internal connection pools when you are finished using all connections. Unless `ConnectionProviderManager.releaseResources` is called, the wrapper driver will keep the pools open so that they can be shared between connections.

### Reader Selection

To indicate which selection strategy to use, the `readerHostSelectorStrategy` configuration parameter can be set to one of the selection strategies in this [table](../HostSelectionStrategies.md). The following is an example of enabling the least connections strategy:

```java
props.setProperty(ReadWriteSplittingPlugin.READER_HOST_SELECTOR_STRATEGY.name, "leastConnections");
```

## Reader keep-alive timeout
If no connection pool is used, reader connections created by calls to `setReadOnly(true)` will be cached for the entire lifetime of the `Connection` object. This may have a negative performance impact if your application makes frequent calls to `setReadOnly(true)` on the same `Connection` object, as all read traffic for that `Connection` will be directed to a single reader instance.
To improve performance, you can specify a timeout for the cached reader connection using `cachedReaderKeepAliveTimeoutMs`. Once the reader has expired, the next call to `setReadOnly(true)` will create a new reader connection determined by the reader host selection strategy. The default value of 0 means the wrapper will keep reusing the same cached reader connection.

```java
final Properties properties = new Properties();
properties.setProperty("cachedReaderKeepAliveTimeoutMs", "600000");
```
> [!NOTE]\
> If a connection pool is used, this setting is ignored and the lifespan of this cached connection object will be handled by the connection pool instead.

## Limitations

### General plugin limitations

When a Statement or ResultSet is created, it is internally bound to the database connection established at that moment. There is no standard JDBC functionality to change the internal connection used by Statement or ResultSet objects. Consequently, even if the read/write plugin switches the internal connection, any Statements/ResultSets created before this will continue using the old database connection. This bypasses the desired functionality provided by the plugin. To prevent these scenarios, an exception will be thrown if your code uses any Statements/ResultSets created before a change in internal connection. To solve this problem, please ensure you create new Statement/ResultSet objects after switching between the writer/reader.

Verify plugin compatibility within your driver configuration using the [compatibility guide](../Compatibility.md).

### Session state

The plugin supports session state transfer when switching connection. All attributes mentioned in [Session State](../SessionState.md) are automatically transferred to a new connection. To skip the transfer on switches between the already-open reader and writer connections, set `rwTransferSessionStateOnSwitch=false`; with MySQL Connector/J, `useLocalSessionState=true` also removes most of the round trips a transfer causes. See [Read/write splitting switches](../SessionState.md#readwrite-splitting-switches).


### Limitations when using Spring Boot/Framework

#### @Transactional(readOnly = True)

> [!WARNING]\
> The use of read/write splitting with the annotation @Transactional(readOnly = True) is **only** recommended for configurations using an internal connection pool. Using the annotation with any other configurations will cause a significant performance degradation.

Note that Spring signals only the read-only case. A default `@Transactional` method (`readOnly = false`) produces no `setReadOnly` call at all, so this plugin does not switch for it and the transaction runs on whichever node the connection is already using — usually the writer, which is the intended target. If you use one of the SQL-routing plugins instead, that missing signal needs handling; see [Transactions and autocommit](./UsingTheAutoReadWriteSplittingPlugin.md#transactions-and-autocommit) and the `assumeWriteTransaction` parameter, which the `setReadOnly`-driven plugins ignore.

When a method with this annotation is hit, Spring calls conn.setReadOnly(true), executes the method, and then calls setReadOnly(false) to restore the connection's initial readOnly value. Consequently, every time the method is called, the plugin switches to the reader, executes the method, and then switches back to the writer. Although the reader connection will be cached after the first setReadOnly call, there is still some overhead when switching between the cached writer/reader connections. This constant switching is not an ideal use of the plugin because it is frequently incurring this overhead. The suggested approach for this scenario is to avoid loading the Read/Write Splitting Plugin and instead use the writer cluster URL for your write operations and the reader cluster URL for your read operations. By doing this you avoid the overhead of constantly switching between connections while still spreading load across the database instances in your cluster. 

#### Internal connection pools

If you want to use the driver's internal connection pooling, we recommend that you explicitly disable external connection pools (provided by Spring). You need to check the `spring.datasource.type` property to ensure that any external connection pooling is disabled. This is necessary because Spring uses datasource auto-detection by default, and it may enable external connection pooling. Using internal and external pools at the same time has not been tested and may result in problematic behaviour. The recommended configuration for a Spring application should either enable internal connection pooling or external connection pooling, but not both at once.

Spring applications are encouraged to use configuration profiles and presets optimized specifically for Spring applications. More details are available at [Configuration Presets](../ConfigurationPresets.md).


## Example
[ReadWriteSplittingPostgresExample.java](../../../examples/AWSDriverExample/src/main/java/software/amazon/ReadWriteSplittingPostgresExample.java) demonstrates how to enable and configure Read/Write Splitting with the AWS Advanced JDBC Wrapper.

[SpringHibernateBalancedReaderOneDataSourceExample](../../../examples/SpringHibernateBalancedReaderOneDataSourceExample/README.md) demonstrates how to enable and configure the Read/Write Splitting Plugin with the AWS Advanced JDBC Wrapper. This example application uses a configuration with internal connection pooling and provides a load-balanced reader connection according to a specified reader selection strategy. `@Transactional(readOnly = True)` annotations in the code help the `Read/Write Splitting Plugin` switch between datasources.

[SpringHibernateBalancedReaderTwoDataSourceExample](../../../examples/SpringHibernateBalancedReaderTwoDataSourceExample/README.md) demonstrates how to enable and configure the Read/Write Splitting Plugin with the AWS Advanced JDBC Wrapper. This example application uses a configuration with two Spring datasources, where each datasource uses internal connection pooling. The example application provides a load-balanced reader connection according to a specified reader selection strategy. The example application does not use the `Read/Write Splitting Plugin`. Switching between the writer datasource and reader datasource occurs with the help of the `@WithLoadBalancedReaderDataSource` annotation.

