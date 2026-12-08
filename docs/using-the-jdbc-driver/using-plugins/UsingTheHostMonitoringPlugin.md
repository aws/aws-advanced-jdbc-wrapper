# Host Monitoring Plugin

## Plugin Availability
The plugin is available since version 1.0.0.

## Enhanced Failure Monitoring
The figure that follows shows a simplified Enhanced Failure Monitoring (EFM) workflow. Enhanced Failure Monitoring is a feature available from the Host Monitoring Connection Plugin. The Host Monitoring Connection Plugin periodically checks the connected database node's health or availability. If a database node is determined to be unhealthy, the connection will be aborted. The Host Monitoring Connection Plugin uses the [Enhanced Failure Monitoring Parameters](#enhanced-failure-monitoring-parameters) and a database node's responsiveness to determine whether a node is healthy.

![The host monitoring plugin starts a monitor for the connection's host. The monitor probes the instance over its own connection and aborts the application's connection when the host is unhealthy](../../images/efm-overview.svg#gh-light-mode-only)
![The host monitoring plugin starts a monitor for the connection's host. The monitor probes the instance over its own connection and aborts the application's connection when the host is unhealthy](../../images/efm-overview-dark.svg#gh-dark-mode-only)

### The Benefits of Enhanced Failure Monitoring
Enhanced Failure Monitoring helps user applications detect failures earlier. When a user application executes a query, EFM may detect that the connected database node is unavailable. When this happens, the query is cancelled and the connection will be aborted. This allows queries to fail fast instead of waiting indefinitely or failing due to a timeout.

One use case is to pair EFM with the [Failover Connection Plugin](./UsingTheFailoverPlugin.md). When EFM discovers a database node failure, the connection will be aborted. Without the Failover Connection Plugin, the connection would be terminated up to the user application level. With the Failover Connection Plugin, the JDBC wrapper can attempt to failover to a different, healthy database node where the query can be executed.

Not all applications will have a need for Enhanced Failure Monitoring. If an application's query times are predictable and short, and the application does not execute any long-running SQL queries, Enhanced Failure Monitoring may be replaced with one of the following alternatives that consumes fewer resources and is simpler to configure. 

The [alternatives](#enhanced-failure-monitoring-alternatives) are: 
1. setting a [simple network timeout](#simple-network-timeout), or 
2. using [TCP Keepalive](#tcp-keepalive).

Although these alternatives are available, EFM is more configurable than simple network timeouts, and easier to configure than TCP Keepalive. Users should keep these advantages and disadvantages in mind when deciding whether Enhanced Failure Monitoring is suitable for their application.

### Enhanced Failure Monitoring Alternatives

#### Simple Network Timeout
This option is useful when a user application executes quick statements that run for predictable lengths of time. In this case, the network timeout should be set to a value such as the 95th to 99th percentile. One way to do this is with the `setNetworkTimeout` method.

#### TCP Keepalive
This option is useful because it is built into the TCP protocol. How you enable it depends on the underlying driver provided to the AWS Advanced JDBC Wrapper. For example, to enable TCP Keepalive with an underlying PostgreSQL driver, you will need to set the property `tcpKeepAlive` to `true`. TCP Keepalive settings, which are similar to some Enhanced Failure Monitoring parameters, are all configurable. However, this is specific to operating systems, so you should verify what your system needs before configuring TCP Keepalive on your system. See [this page](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.BestPractices.FastFailover.html) for more information on how to set TCP Keepalive parameters.

### Enabling the Host Monitoring Connection Plugin
Enhanced Failure Monitoring will be enabled by default enabled if the [`wrapperPlugins`](../UsingTheJdbcDriver.md#connection-plugin-manager-parameters) value is not specified. The Host Monitoring Connection Plugin can also be explicitly included by adding the plugin code `efm` to the [`wrapperPlugins`](../UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters) value, or by adding it to the current [driver profile](../UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters). Enhanced Failure Monitoring is enabled by default when the Host Monitoring Connection Plugin is loaded, but it can be disabled with the parameter `failureDetectionEnabled` set to `false`.

> :warning: **Note:** When loading the Host Monitoring Connection Plugin, the order plugins are loaded in matters. We recommend that you load the Host Monitoring Connection Plugin at the end (or as close to the end) as possible. When used in conjunction with the Failover Connection Plugin, the Host Monitoring Connection Plugin must be loaded after the Failover Connection Plugin. For example, when loading plugins with the `wrapperPlugins` parameter, the parameter value should be `failover,...,efm`.
> 
### Enhanced Failure Monitoring Parameters
![The monitor waits failureDetectionTime, then probes the host every failureDetectionInterval; a probe that succeeds resets the failure count, and the host is marked unhealthy once failureDetectionCount probes have failed](../../images/efm-monitor-process.svg#gh-light-mode-only)
![The monitor waits failureDetectionTime, then probes the host every failureDetectionInterval; a probe that succeeds resets the failure count, and the host is marked unhealthy once failureDetectionCount probes have failed](../../images/efm-monitor-process-dark.svg#gh-dark-mode-only)

The parameters `failureDetectionTime`, `failureDetectionInterval`, and `failureDetectionCount` are similar to TCP Keepalive parameters. Each connection has its own set of parameters. The `failureDetectionTime` is how long the monitor waits after a SQL query is started to send a probe to a database node. The `failureDetectionInterval` is how often the monitor sends a probe to a database node. The `failureDetectionCount` is how many times a monitor probe can go unacknowledged before the database node is deemed unhealthy. 

To determine the health of a database node: 
1. The monitor will first wait for a time equivalent to the `failureDetectionTime`. 
2. Then, every `failureDetectionInterval`, the monitor will send a probe to the database node. 
3. If the probe is not acknowledged by the database node, a counter is incremented. 
4. If the counter reaches the `failureDetectionCount`, the database node will be deemed unhealthy and the connection will be aborted.

The exact moment step 4 fires is not the same in `efm` and `efm2` (`efm3` matches `efm2`) — see [Detection Deadline in efm and efm2](#detection-deadline-in-efm-and-efm2) below.

If a more aggressive approach to failure checking is necessary, all of these parameters can be reduced to reflect that. However, increased failure checking may also lead to an increase in false positives. For example, if the `failureDetectionInterval` was shortened, the plugin may complete several connection checks that all fail. The database node would then be considered unhealthy, but it may have been about to recover and the connection checks were completed before that could happen.

| Parameter                  | Available Since Version |  Value  | Required | Description                                                                                                  | Default Value |
|----------------------------|-------------------------|:-------:|:--------:|:-------------------------------------------------------------------------------------------------------------|---------------|
| `failureDetectionCount`    | 0.1.0 | Integer |    No    | Number of failed connection checks before considering database node as unhealthy.                            | `3`           |
| `failureDetectionEnabled`  | 0.1.0 | Boolean |    No    | Set to `true` to enable Enhanced Failure Monitoring. Set to `false` to disable it.                           | `true`        |
| `failureDetectionInterval` | 0.1.0 | Integer |    No    | Interval in milliseconds between probes to database node.                                                    | `5000`        |
| `failureDetectionTime`     | 0.1.0 | Integer |    No    | Interval in milliseconds between sending a SQL query to the server and the first probe to the database node. | `30000`       |
| `monitorDisposalTime`      | 0.1.0 | Integer |    No    | Interval in milliseconds for a monitor to be considered inactive and to be disposed.                         | `600000`      |

The Host Monitoring Connection Plugin may create new monitoring connections to check the database node's availability. You can configure these connection with driver-specific configurations by adding the `monitoring-` prefix to the configuration parameters, like the following example:

```java
final Properties properties = new Properties();
// Configure the timeout values (in milliseconds) for all, non-monitoring connections.
properties.setProperty("connectTimeout", "30000");
properties.setProperty("socketTimeout", "30000");
// Configure different timeout values for the monitoring connections.
properties.setProperty("monitoring-connectTimeout", "10000");
properties.setProperty("monitoring-socketTimeout", "10000");
```

> [!WARNING]\
> **Always ensure you provide a non-zero socket timeout value or a connect timeout value to the Host Monitoring Connection Plugin**
>
> The Host Monitoring Connection Plugin does not have default timeout values such as `connectTimeout` or `socketTimeout` since these values are driver specific. Most JDBC drivers use 0 as the default timeout value. If you **do not** override the default timeout value, the Host Monitoring Connection Plugin may wait forever to establish a monitoring connection in the event where the database node is unavailable.

>### :warning: Warnings About Usage of the AWS Advanced JDBC Wrapper with RDS Proxy
> We recommend you either disable the Host Monitoring Connection Plugin or avoid using RDS Proxy endpoints when the Host Monitoring Connection Plugin is active.
>
> Although using RDS Proxy endpoints with the AWS Advanced JDBC Wrapper with Enhanced Failure Monitoring doesn't cause any critical issues, we don't recommend this approach. The main reason is that RDS Proxy transparently re-routes requests to a single database instance. RDS Proxy decides which database instance is used based on many criteria (on a per-request basis). Switching between different instances makes the Host Monitoring Connection Plugin useless in terms of instance health monitoring because the plugin will be unable to identify which instance it's connected to, and which one it's monitoring. This could result in false positive failure detections. At the same time, the plugin will still proactively monitor network connectivity to RDS Proxy endpoints and report outages back to a user application if they occur.

#### Detection Deadline in efm and efm2

`efm` and `efm2` differ in when step 4 above fires, so the two are not interchangeable to the millisecond. Both measure how long the node has been failing since the first unacknowledged probe, but `efm` aborts once that duration reaches `failureDetectionInterval × failureDetectionCount`, while `efm2` aborts at `failureDetectionInterval × (failureDetectionCount - 1)`.

Because the timer starts on the *first* failed probe, `efm2` is the one that aborts after exactly `failureDetectionCount` probes as step 4 describes; `efm` waits one extra interval. On the default settings (`failureDetectionInterval=5000`, `failureDetectionCount=3`) the abort deadline after the grace period is therefore 15,000 ms for `efm` and 10,000 ms for `efm2`. `efm3` aborts on the `failureDetectionCount`-th consecutive failed probe, which gives the same deadline as `efm2`.

If your application depends on a specific detection deadline, tune `failureDetectionCount` per plugin rather than assuming both behave identically.

### Telemetry Metrics

When [telemetry](../Telemetry.md) is enabled and a metrics backend is configured through `telemetryMetricsBackend`, the `efm` plugin submits the following metrics:

| Metric name                      | Metric type | Description                                                                                                                                                                                                                                                                                                  |
|----------------------------------|-------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `efm.connections.aborted`        | Counter     | Number of connections aborted after a monitoring thread determined the node was unhealthy.                                                                                                                                                                                                                   |
| `efm.nodeUnhealthy.count.[NODE]` | Counter     | Number of times a monitoring thread found a specific node unhealthy, either because the health check reported the connection invalid or because it raised an error. `[NODE]` is replaced by the instance ID, or by the host name when no instance ID is available, producing one counter per monitored node. |
| `efm.contextPool.size`           | Gauge       | Number of idle monitoring contexts currently held in the [context pool](#context-pool-configuration). Reported per pooled context type, and only while `efm.contextPool.enabled` is `true`.                                                                                                                  |

See [Monitoring](../Telemetry.md#list-of-metrics) for the metrics submitted by other plugins.

# Host Monitoring Plugin v2

## Plugin Availability
The plugin is available since version 2.3.2.

## Overview
Host Monitoring Plugin v2, also known as `efm2`, is an alternative implementation of enhanced failure monitoring and it is functionally equivalent to the Host Monitoring Plugin described above. Both plugins share the same set of [configuration parameters](#enhanced-failure-monitoring-parameters). The `efm2` plugin is designed to be a drop-in replacement for the `efm` plugin.

> [!NOTE]\
> "Functionally equivalent" does not mean identical timing. `efm2` aborts a connection to an unresponsive node one `failureDetectionInterval` earlier than `efm` does — see [Detection Deadline in efm and efm2](#detection-deadline-in-efm-and-efm2) above. `efm2` is the plugin whose deadline matches the documented `failureDetectionCount` semantics.
The `efm2` plugin can be used in any scenario where the `efm` plugin is mentioned. This plugin is enabled by default since [version 2.3.3](https://github.com/aws/aws-advanced-jdbc-wrapper/releases/tag/2.3.3) of the driver. The original EFM plugin can still be used by specifying `efm` in the `wrapperPlugins` parameter.

> [!NOTE]\
> `efm`, `efm2` and `efm3` are separate plugins, so users may decide to use more than one of them with a single connection. While this should not have any negative side effects, it is not recommended. It is recommended to use only one of `efm`, `efm2` or `efm3` where it's needed.
 

The `efm2` plugin is designed to address [some of the issues](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/675) that have been reported by multiple users. The following changes have been made:
- Used weak pointers to ease garbage collection
- Split monitoring logic into two separate threads to increase overall monitoring stability
- Reviewed locks for monitoring context
- Reviewed and redesigned stopping of idle monitoring threads
- Reviewed and simplified monitoring logic

Verify plugin compatibility within your driver configuration using the [compatibility guide](../Compatibility.md).

## Context Pool Configuration

The Host Monitoring plugins use an internal context pool to manage monitoring connection contexts. The pool behavior can be configured using the following JVM system properties:

| System Property                      | Available Since Version | Type    | Required | Description                                                                                                                                                                                                     | Default Value |
|--------------------------------------|-------------------------|---------|:--------:|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `efm.contextPool.enabled`            | 3.3.0 | Boolean |    No    | When `true`, contexts are pooled and reused to reduce allocation overhead. When `false`, a new context instance is created on each acquire call.                                                                | `true`        |
| `efm.contextPool.maxIdleCount`       | 3.3.0 | Integer |    No    | Maximum number of idle connection contexts to keep in the pool. Must be at least 1. Only applies when pooling is enabled.                                                                                       | `30`          |
| `efm.contextPool.lazyInitialization` | 3.3.0 | Boolean |    No    | When `true`, idle contexts are created on-demand as needed, until `maxIdleCount` is reached. When `false`, the pool is pre-populated with idle contexts (determined by the `maxIdleCount` setting) at startup. Only applies when pooling is enabled. | `false`       |

These properties can be set via JVM arguments:

```bash
java -Defm.contextPool.enabled=true -Defm.contextPool.maxIdleCount=50 -Defm.contextPool.lazyInitialization=true -jar your-application.jar
```

Or programmatically before establishing connections:

```java
System.setProperty("efm.contextPool.enabled", "true");
System.setProperty("efm.contextPool.maxIdleCount", "50");
System.setProperty("efm.contextPool.lazyInitialization", "true");
```

## Telemetry Metrics

When [telemetry](../Telemetry.md) is enabled and a metrics backend is configured through `telemetryMetricsBackend`, the `efm2` plugin submits the following metrics:

| Metric name                | Metric type | Description                                                                                                                                                                                                                                                                                            |
|----------------------------|-------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `efm2.connections.aborted` | Counter     | Number of connections aborted after a monitoring thread determined the node was unhealthy.                                                                                                                                                                                                             |
| `efm.contextPool.size`     | Gauge       | Number of idle monitoring contexts currently held in the [context pool](#context-pool-configuration). Reported per pooled context type, and only while `efm.contextPool.enabled` is `true`. The context pool is shared infrastructure, so this gauge keeps the `efm.` prefix for both plugin versions. |

> [!NOTE]\
> Unlike `efm`, the `efm2` plugin does not submit a per-node `nodeUnhealthy` counter. If you rely on per-node unhealthy counts, use `efm.nodeUnhealthy.count.[NODE]` with the `efm` plugin instead.

See [Monitoring](../Telemetry.md#list-of-metrics) for the metrics submitted by other plugins.

# Host Monitoring Plugin v3

## Plugin Availability

The plugin is available since version 4.7.0.

## Overview

Host Monitoring Plugin v3, plugin code `efm3`, is a third implementation of Enhanced Failure Monitoring. It is a drop-in replacement for `efm` and `efm2`: it shares the [Enhanced Failure Monitoring Parameters](#enhanced-failure-monitoring-parameters) and the `monitoring-` property prefix, and it aborts a connection after `failureDetectionCount` consecutive failed probes, which matches the documented semantics and the `efm2` timing. Load it the same way, at the end of the plugin chain and after the failover plugin, for example `wrapperPlugins=failover2,efm3`. Use one of `efm`, `efm2` or `efm3` per connection, not several.

`efm3` was designed to remove the overhead and the failure modes of the earlier implementations rather than patch them:

- A connection is registered with its host monitor once, not on every JDBC call. The per-call cost is two atomic writes to a per-connection slot; there is no allocation, no lock and no shared data structure on the application thread, so the `efm.contextPool.*` system properties do not apply.
- Monitor memory and CPU scale with the number of connections to a host, not with the number of calls per second.
- One thread per monitored host, which also drives the stuck-monitor heartbeat, so a hung probe is detected and the monitor is replaced.
- The monitoring connection's connect and socket timeouts are always bounded (see below), so a probe against an unreachable host cannot block the monitor.
- The plugin never changes the current connection or host of the wrapper while resolving the host to monitor, and an error while identifying the host is reported as a `SQLException`.

## Parameters

All [Enhanced Failure Monitoring Parameters](#enhanced-failure-monitoring-parameters) apply, with one addition:

| Parameter                       | Available Since Version |  Value  | Required | Description                                                                                                                                                                                        | Default Value |
|---------------------------------|-------------------------|:-------:|:--------:|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `abortIdleConnectionsOnFailure` | 4.7.0                   | Boolean |    No    | When the monitor decides a host is unhealthy, also abort connections to that host that have no call in flight. When `false`, only calls that have outlived `failureDetectionTime` are aborted. When `true`, idle connections stay registered with the monitor for as long as the application holds them, regardless of `monitorDisposalTime`. | `false`       |

### Monitoring connection timeouts

The monitoring connection takes its connect and socket timeouts from `monitoring-connectTimeout` and `monitoring-socketTimeout` when they are set. When either is not set, it defaults to `failureDetectionInterval` (in milliseconds, like every wrapper timeout). The application's own `connectTimeout` and `socketTimeout` are not inherited by the monitoring connection. All other `monitoring-` prefixed properties work as described for `efm`.

## Telemetry Metrics

When [telemetry](../Telemetry.md) is enabled and a metrics backend is configured through `telemetryMetricsBackend`, the `efm3` plugin submits the following metrics:

| Metric name                       | Metric type | Description                                                                                                                                     |
|-----------------------------------|-------------|-------------------------------------------------------------------------------------------------------------------------------------------------|
| `efm3.connections.aborted`        | Counter     | Number of connections aborted after a monitor determined the host was unhealthy.                                                                |
| `efm3.hostUnhealthy.count.[NODE]` | Counter     | Number of failed probes against a specific host. `[NODE]` is replaced by the instance ID, or by the host name when no instance ID is available. |

See [Monitoring](../Telemetry.md#list-of-metrics) for the metrics submitted by other plugins.
