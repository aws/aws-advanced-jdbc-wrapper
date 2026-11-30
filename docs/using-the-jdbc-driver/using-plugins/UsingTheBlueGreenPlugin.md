# Blue/Green Deployment Plugin

## Plugin Availability
The plugin is available since version 2.6.0.

## What is Blue/Green Deployment?

The [Blue/Green Deployment](https://docs.aws.amazon.com/whitepapers/latest/blue-green-deployments/introduction.html) technique enables organizations to release applications by seamlessly shifting traffic between two identical environments running different versions of the application. This strategy effectively mitigates common risks associated with software deployment, such as downtime and limited rollback capability.

The AWS Advanced JDBC Wrapper leverages the Blue/Green Deployment approach by intelligently managing traffic distribution between blue and green nodes, minimizing the impact of stale DNS data and connectivity disruptions on user applications.

## Prerequisites
- AWS cluster and instance endpoints must be directly accessible from the client side
- :warning: Extra permissions are required for non-admin users so that the blue/green metadata table/function can be properly queried. If the permissions are not granted, the metadata table/function will not be visible and blue/green plugin functionality will not work properly. Please see the [Connecting with non-admin users](#connecting-with-non-admin-users) section below.

> [!WARNING]\
> Currently Supported Database Deployments:
> - Aurora MySQL and PostgreSQL clusters
> - RDS MySQL and PostgreSQL instances
>
> Unsupported Database Deployments and Configurations:
> - RDS MySQL and PostgreSQL Multi-AZ clusters
> - Aurora Global Database for MySQL and PostgreSQL
>
> Additional Requirements:
> - Connecting to database nodes using CNAME aliases is not supported
>
> **Blue/Green Support Behaviour and Version Compatibility:**
>
> The AWS Advanced JDBC Wrapper now includes enhanced full support for Blue/Green Deployments. This support requires a minimum database version that includes a specific metadata table. The metadata will be accessible provided the green deployment satisfies the minimum version compatibility requirements. This constraint **does not** apply to RDS MySQL.
>
> For RDS Postgres, you will also need to manually install the `rds_tools` extension using the following DDL so that the metadata required by the wrapper is available:
>
> ```sql
> CREATE EXTENSION rds_tools;
> ```
>
> If your database version does **not** support this table, the driver will automatically detect its absence and fallback to its previous behaviour. In this fallback mode, Blue/Green handling is subject to the same limitations listed above.
>
> **No action is required** if your database does not include the new metadata table -- the driver will continue to operate as before. If you have questions or encounter issues, please open an issue in this repository.
>
> Aurora PostgreSQL clusters running Engine Release `17.7, 16.11, 15.15, 14.20, 13.23` or above experience shorter switchover downtime compared to earlier versions.
> - This improvement follows the source (blue) cluster's engine version.
>
> Supported RDS PostgreSQL Versions: `rds_tools v1.7 (17.1, 16.5, 15.9, 14.14, 13.17, 12.21)` and above.<br>
> Supported Aurora PostgreSQL Versions: Engine Release `17.5, 16.9, 15.13, 14.18, 13.21` and above.<br>
> Supported Aurora MySQL Versions: Engine Release `3.07` and above.


## What is Blue/Green Deployment Plugin?

During a [Blue/Green switchover](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/blue-green-deployments-switching.html), several significant changes occur to your database configuration:
- Connections to blue nodes terminate at a specific point during the transition
- Node connectivity may be temporarily impacted due to reconfigurations and potential node restarts
- Cluster and instance endpoints are redirected to different database nodes
- Internal database node names undergo changes
- Internal security certificates are regenerated to accommodate the new node names


All factors mentioned above may cause application disruption. The AWS Advanced JDBC Wrapper aims to minimize the application disruption during Blue/Green switchover by performing the following actions:
- Actively monitors Blue/Green switchover status and implements appropriate measures to suspend, pass-through, or re-route database traffic
- Prior to Blue/Green switchover initiation, compiles a comprehensive inventory of cluster and instance endpoints for both blue and green nodes along with their corresponding IP addresses
- During the active switchover phase, temporarily suspends execution of JDBC calls to blue nodes, which helps unload database nodes and reduces transaction lag for green nodes, thereby enhancing overall switchover performance
- Substitutes provided hostnames with corresponding IP addresses when establishing new blue connections, effectively eliminating stale DNS data and ensuring connections to current blue nodes
- During the brief post-switchover period, continuously monitors DNS entries, confirms that blue endpoints have been reconfigured, and discontinues hostname-to-IP address substitution as it becomes unnecessary
- Automatically rejects new connection requests to green nodes when the switchover is completed but DNS entries for green nodes remain temporarily available
- Intelligently detects switchover failures and rollbacks to the original state, implementing appropriate connection handling measures to maintain application stability

Verify plugin compatibility within your driver configuration using the [compatibility guide](../Compatibility.md).

## How do I use Blue/Green Deployment Plugin with the AWS Advanced JDBC Wrapper?

To enable the Blue/Green Deployment functionality, add the plugin code `bg` to the [`wrapperPlugins`](../UsingTheJdbcDriver.md#connection-plugin-manager-parameters) parameter value. Setting `wrapperPlugins` replaces the default list, so include the other plugins your application needs.
The Blue/Green Deployment Plugin supports the following configuration parameters:

| Parameter                         | Available Since Version |  Value  |                           Required                           | Description                                                                                                                                                                                                                                                                                                                                                                                                                                             | Example Value            | Default Value |
|-----------------------------------|:-----------------------:|:-------:|:------------------------------------------------------------:|:--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|---------------|
| `bgdId`                           | 2.6.0         | String  | If using multiple Blue/Green Deployments, yes; otherwise, no | This parameter is optional and defaults to `1`. When supporting multiple Blue/Green Deployments (BGDs), this parameter becomes mandatory. Each connection string must include the `bgdId` parameter with a value that can be any number or string. However, all connection strings associated with the same Blue/Green Deployment must use identical `bgdId` values, while connection strings belonging to different BGDs must specify distinct values. | `1234`, `abc-1`, `abc-2` | `1`           |
| `bgConnectTimeoutMs`              | 2.6.0         | Integer |                              No                              | Maximum waiting time (in milliseconds) for establishing new connections during a Blue/Green switchover when blue and green traffic is temporarily suspended.                                                                                                                                                                                                                                                                                            | `30000`                  | `30000`       |
| `bgBaselineMs`                    | 2.6.0         | Integer |                              No                              | The baseline interval (ms) for checking Blue/Green Deployment status. It's highly recommended to keep this parameter below 900000ms (15 minutes).                                                                                                                                                                                                                                                                                                       | `60000`                  | `60000`       |
| `bgIncreasedMs`                   | 2.6.0         | Integer |                              No                              | The increased interval (ms) for checking Blue/Green Deployment status. Configure this parameter within the range of 500-2000 milliseconds.                                                                                                                                                                                                                                                                                                              | `1000`                   | `1000`        |
| `bgHighMs`                        | 2.6.0         | Integer |                              No                              | The high-frequency interval (ms) for checking Blue/Green Deployment status. Configure this parameter within the range of 50-500 milliseconds.                                                                                                                                                                                                                                                                                                           | `100`                    | `100`         |
| `bgSwitchoverTimeoutMs`           | 2.6.0         | Integer |                              No                              | Maximum duration (in milliseconds) allowed for switchover completion. If the switchover process stalls or exceeds this timeframe, the driver will automatically assume completion and resume normal operations.                                                                                                                                                                                                                                         | `180000`                 | `180000`      |
| ~~`bgSuspendNewBlueConnections`~~ | 2.6.0         | Boolean |                              No                              | **Deprecated. New blue connection requests are always suspended during switchover for versions v2.6.7+.** <br/><br/>Enables Blue/Green Deployment switchover to suspend new blue connection requests while the switchover process is in progress.                                                                                                                                                                                                       | `false`                  | `false`       |
| `bgDropBlueConnections`           | 3.3.0         | Boolean |                              No                              | Enables cleanup of tracked blue connections during switchover.                                                                                                                                                                                                                                                                                                                                                                                          | `false`, `true`          | `true`        |
| `bgDropBlueConnectionsGraceMs`    | Unreleased    | Integer |                              No                              | Non-negative delay (ms) before requesting an abort of tracked blue connections when `bgDropBlueConnections=true`. The default requests an immediate abort.                                                                                                                                                                                                                                                                                              | `200`                    | `0`           |
| `bgReleaseOnBlueDnsUpdate`        | 4.4.0         | Boolean |                              No                              | If set to true, held traffic is released as soon as all blue endpoints resolve to new IP addresses, rather than waiting for the deployment to report a status after `SWITCHOVER_IN_PROGRESS`. Once the blue endpoints point at the new topology, holding traffic no longer protects anything. Some deployments never expose a later status to the driver, in which case this is what prevents traffic from being held for the full `bgSwitchoverTimeoutMs`.  | `false`, `true`          | `true`        |
| `bgDeploymentRemovedGraceMs`      | 4.5.0         | Integer |                              No                              | How long (in milliseconds) a Blue/Green Deployment must be continuously absent from the status information reported by the blue database before the driver treats it as deleted and resets its monitoring context. See [Deleting and recreating a deployment](#deleting-and-recreating-a-deployment).                                                                                                             | `30000`                  | `30000`       |
| `bgEndpointUnreachableMs`         | 4.5.0         | Integer |                              No                              | How long (in milliseconds) a monitoring endpoint must be continuously unreachable before the driver logs a warning and reports the deployment as not ready for switchover. Tracking is suspended during the active switchover phases, where nodes are expected to be briefly unavailable.                                                                                                                        | `60000`                  | `60000`       |

When `bgDropBlueConnections=true`, `bgDropBlueConnectionsGraceMs` sets how many milliseconds active transactions have to finish before the plugin requests an abort. Omitting the property or setting it to `0` keeps the existing JDBC routing, transaction detection, and immediate cleanup of connections registered by the connection tracker. Setting `bgDropBlueConnections=false` disables cleanup. A positive value starts the configured grace period when the plugin first detects `IN_PROGRESS` locally. If a monitored deployment advances from `CREATED` or `PREPARATION` directly to `POST` or `COMPLETED` between polls, the grace period starts when the plugin observes that later phase.

With a positive grace period, the plugin schedules every connection tracked for that deployment before detection for cleanup unless its instance ID identifies a known green instance and does not also appear in the blue topology. Missing or incomplete topology can therefore cause a green connection to be retired as well. Active transactions can continue and call `commit()` or `rollback()` immediately during grace, even after POST. New work on an idle captured connection waits for cleanup. At expiry the plugin requests an asynchronous abort for each remaining captured connection. After grace, a waiting call can wait up to `bgConnectTimeoutMs` for cleanup before timing out. The database or network can close a connection earlier, including during commit.

If detection occurs while a connection is opening, the plugin verifies the physical instance before returning the connection. Only a confirmed green connection can be returned from that attempt. Otherwise the plugin retires the unused connection and retries using the updated routing rules. New attempts wait for the rules to be published. After publication, a host with an unknown role or no matching connect rule uses the regular connect path, including during `IN_PROGRESS`. If the monitor fails to publish routing, waiting connects receive a connection error. The monitor retries on its next report, even when the reported phase is unchanged. Routing waits and retries share the original `bgConnectTimeoutMs` budget. The JDBC driver controls the timeout for a physical connection attempt.

For a planned switchover, pause new database work across application instances and wait for in-flight transactions to finish before initiating the switch. Resume queued requests once the production endpoint can accept writes on the new writer. Allow time in the request deadline for both the wait and the database operation. If the connection drops while awaiting a commit response, use a unique request ID recorded in the same transaction to check the outcome on the new writer before retrying the write.

The monitoring callback records a registration cutoff and the deadline without waiting for the connection lists to be scanned. The wrapper selects the original candidates in the background; a captured connection can also be identified when a JDBC call or pool return arrives before that scan finishes. The deadline is not extended by a POST status, DNS change, or monitoring context reset. Background cleanup uses at most eight workers per driver class loader across deployments. A queued connection still observes the configured wait timeout. Scheduled candidates and queued cleanup tasks hold weak connection references; a running cleanup temporarily holds the connection it is aborting.

When `bgDropBlueConnections=true` and the grace period is positive, the Blue/Green plugin tracks its own connections for cleanup and transaction grace, including connections borrowed from the wrapper's internal pools. The `auroraConnectionTracker` plugin can also be enabled for its failover tracking behavior. For example, `wrapperPlugins=bg,initialConnection,auroraConnectionTracker,failover2,efm2` enables Blue/Green support alongside the default plugins. Connections are scoped by `bgdId`, including when different deployments use the same instance ID. Use the same cleanup and grace settings for connections sharing a `bgdId`. The first connection to initialize the shared status provider sets the cleanup policy for that deployment ID.

With a positive grace period, the plugin queries each connection for its instance ID when transaction state permits. For single-instance RDS MySQL and PostgreSQL, each monitor checks which deployment row belongs to its own session. MySQL matches the row using `@@server_id` and reads `@@server_uuid` as the connection identity. PostgreSQL matches the row using `rds_tools.dbi_resource_id()`. Application connections read the same identity directly. Green verification requires an observed source identity and a distinct target identity. Missing or ambiguous matches follow the published routing rules after switchover. If the identity query is unavailable, monitoring continues with the ordinary deployment status query. After observed promotion or early release on a blue DNS update, the plugin verifies new connections against the green IDs recorded at detection, if available. During this check an unrecognized connection is retired and retried. The plugin continues to reject known old blue IDs after the monitoring context resets. If the switchover timer expires during IN_PROGRESS before promotion is confirmed, the plugin retries connections that report a known blue physical ID. Other IDs follow the published routing rules.

If the target reports an earlier phase during switchover, the plugin continues to block known blue IDs while rollback is in progress. After a rollback or a switchover timeout without confirmed promotion, both restarted monitors must report `AVAILABLE` before a known blue ID can be used again. The source monitor must also read an `AVAILABLE` row for that specific physical ID. If either report is missing, the ID stays blocked and a connection attempt can reach `bgConnectTimeoutMs`.

Aurora can reuse an instance name on the promoted environment, so a new connection after promotion relies on the published routing and DNS. [Aurora PostgreSQL instance identifier](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora_db_instance_identifier.html).

With autocommit disabled, the plugin queries the instance ID only if the target driver confirms the connection is idle. It temporarily enables autocommit and restores the original setting afterward. An active transaction, an active XA branch, or an unknown manual-transaction state leaves the connection tracked with an unknown ID. Failure to restore the original setting terminates the connection attempt.

At detection, the wrapper switches its internal HikariCP and c3p0 providers to new pools for this deployment. Once outstanding checkouts finish, the old pools drain their idle physical connections. Returning an outstanding lease also retires its physical connection. A captured lease returned during grace is aborted or evicted before it can be reused. If another thread is already retiring the lease, or retirement fails, the close call reports an error so the caller cannot recycle the lease prematurely. Use a distinct `bgdId` for each deployment. Sessions opened independently of the wrapper and dedicated monitoring connections are outside this application-connection cleanup.

The metadata available to the plugin does not always identify a new deployment separately from stale phase reports after a monitor reset. A repeated `IN_PROGRESS` observed while a previous grace period is active does not restart that period. If distinct deployments overlap or the metadata is ambiguous after the previous period finishes, automatic identification of a new grace period is not guaranteed.

The plugin establishes dedicated monitoring connections to track Blue/Green Deployment status. To apply specific configurations to these monitoring connections, add the `blue-green-monitoring-` prefix to any configuration parameter, as shown in the following example:

```java
final Properties properties = new Properties();
// Configure the timeout values for all, non-monitoring connections.
properties.setProperty("connectTimeout", "30000");
properties.setProperty("socketTimeout", "30000");
// Configure different timeout values for the Blue/Green monitoring connections.
properties.setProperty("blue-green-monitoring-connectTimeout", "10000");
properties.setProperty("blue-green-monitoring-socketTimeout", "10000");
```

> [!WARNING]\
> **Always ensure you provide a non-zero socket timeout value or a connect timeout value to the Blue/Green Deployment Plugin**

Monitoring connections do **not** inherit target driver parameters that restrict which database node a
connection is accepted against, such as the PostgreSQL JDBC driver's `targetServerType`. These
connections are opened against a specific node chosen by the driver, and the green node is a replica
until it is promoted, so such a restriction would prevent the plugin from reading the deployment status
and it would hold traffic until `bgSwitchoverTimeoutMs` elapsed. The parameters are still applied to
your application connections; a warning is logged when one is removed from the monitoring connections.

On **4.3.0 and earlier** these parameters were inherited. If you cannot upgrade, neutralize the
restriction for the monitoring connections only, by prefixing it as described above:

```java
properties.setProperty("blue-green-monitoring-targetServerType", "any");
```

## Connecting with non-admin users

> [!WARNING]\
> The following permissions are **required** for every non-admin user account connecting to the DB instance/cluster.
> If the permissions are not granted, the metadata table/function will not be visible and blue/green plugin functionality will not work properly.

| Environment       | Required permission statements                                                                                        |
|-------------------|-----------------------------------------------------------------------------------------------------------------------|
| Aurora Postgresql | None                                                                                                                  |
| RDS Postgresql    | `GRANT USAGE ON SCHEMA rds_tools TO your_user;`<br>`GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA rds_tools TO your_user;` |
| Aurora MySQL      | `GRANT SELECT ON mysql.rds_topology TO 'your_user'@'%';`<br>`FLUSH PRIVILEGES;`                                       |
| RDS MySQL         | `GRANT SELECT ON mysql.rds_topology TO 'your_user'@'%';`<br>`FLUSH PRIVILEGES;`                                       |

> [!IMPORTANT]\
> **Grant permissions before creating the Blue/Green Deployment.**
> The easiest approach is to grant the required permissions on the source DB instance/cluster **before** creating the Blue/Green Deployment. During creation, the target environment receives all users and privileges from the source, so the permissions will be automatically available on both sides.

In MySQL, you can leverage MySQL Role to grant the required permissions to multiple users at once to reduce operational overhead before switchover.
See instructions in [Using Roles in MySQL 8.0 to Grant Privileges to mysql.rds_topology](./GrantingPermissionsToNonAdminUserInMySQL.md).

### Granting permissions on the target (green cluster) after the Blue/Green Deployment is created (MySQL)

If you forgot to grant the required permissions before creating the Blue/Green Deployment, granting `SELECT` on `mysql.rds_topology` on the source DB instance will **not** automatically replicate to the target DB instance. This behavior is governed by MySQL replication and is not within the driver's control.

To still use the reduced switchover downtime support of the JDBC driver, you need to manually grant the privilege to the user on the target (**green** cluster):

```sql
GRANT SELECT ON mysql.rds_topology TO '<user>'@'<host>';
```

Since the target DB instance is in `read_only` mode, you can use one of the following options to execute the grant statement:

**Option 1: Temporarily disable read_only mode**

Disable the global `read_only` mode, execute the grant, and immediately re-enable it:

```sql
CALL mysql.rds_set_read_only(0);
GRANT SELECT ON mysql.rds_topology TO '<user>'@'<host>';
CALL mysql.rds_set_read_only(1);
```

**Option 2 (Preferred): Use a user with CONNECTION_ADMIN privileges**

Connect to the target (**green** cluster) using a user that has `CONNECTION_ADMIN` privileges or has inherited it from the `rds_super_user_role` (such as your admin user), and execute the grant statement. Log out immediately afterwards.

This option is preferred because it minimizes the risk of accidentally writing other content to the database.

> [!WARNING]\
> With both options there is a risk of writing to the target database, which may cause replication errors. To prevent breaking replication, make sure to **only** execute the `GRANT` statement (or `CREATE USER` if needed) and disable write access immediately afterwards — either by calling `CALL mysql.rds_set_read_only(1);` (for option 1) or by logging out (for option 2).

## Plan your Blue/Green switchover in advance

To optimize Blue/Green switchover support with the AWS Advanced JDBC Wrapper, advance planning is essential. Please follow these recommended steps:

1. Create a Blue/Green Deployment for your database.
2. If you're planning to connect with a non-admin user, add the necessary permissions to allow the plugin to access Blue/Green metadata. Make sure that permissions are granted on **both** blue and green clusters. 
3. Configure your application by incorporating the `bg` plugin along with any additional parameters of your choice, then deploy your application to the corresponding environment.
4. The order of steps 1 and 3 is flexible and can be performed in either sequence.
5. Allow sufficient time for the deployed application with the active Blue/Green plugin to collect deployment status information. This process typically requires several minutes.
6. Initiate the Blue/Green Deployment switchover through the AWS Console, CLI, or RDS API.
7. Monitor the process until the switchover completes successfully or rolls back. This may take several minutes.
8. Review the switchover summary in the application logs. This requires setting the log level to `FINE` for either the entire package `software.amazon.jdbc.plugin.bluegreen` or specifically for the class `software.amazon.jdbc.plugin.bluegreen.BlueGreenStatusProvider`.
9. We recommend removing the `bg` plugin from your application configuration after the switchover completes. Note that an active Blue/Green plugin produces no adverse effects once the switchover has been completed. See [Resource Considerations](#resource-considerations) for details. Since Blue/Green switchovers are scheduled migration events, you have flexibility in timing this change. That is, there is no urgency to remove the plugin immediately after switchover.
10. Delete the Blue/Green Deployment through the appropriate AWS interface.
11. The sequence of steps 9 and 10 is flexible and can be executed in either order based on your preference.

Here's an example of a switchover summary. Time zero corresponds to the beginning of the active switchover phase. Time offsets indicate the start time of each specific switchover phase.
```
[2025-11-14 15:59:52.084] [INFO   ] [pool-2-thread-1] [software.amazon.jdbc.plugin.bluegreen.BlueGreenStatusProvider logSwitchoverFinalSummary] : [bgdId: '1']
---------------------------------------------------------------------------------------
timestamp                         time offset (ms)                                event
---------------------------------------------------------------------------------------
    2025-11-14T23:58:18.519Z             -28178 ms                          NOT_CREATED
    2025-11-14T23:58:19.172Z             -27525 ms                              CREATED
    2025-11-14T23:58:39.279Z              -7418 ms                          PREPARATION
    2025-11-14T23:58:46.697Z                  0 ms               Monitors reset - start
    2025-11-14T23:58:46.697Z                  0 ms                          IN_PROGRESS
    2025-11-14T23:58:49.788Z               3090 ms                                 POST
    2025-11-14T23:59:03.373Z              16675 ms               Green topology changed
    2025-11-14T23:59:03.374Z              16677 ms      Monitors reset - green topology
    2025-11-14T23:59:19.815Z              33117 ms                     Blue DNS updated
    2025-11-14T23:59:52.081Z              65383 ms                    Green DNS removed
    2025-11-14T23:59:52.082Z              65384 ms                            COMPLETED
---------------------------------------------------------------------------------------
```

## Deleting and recreating a deployment

> [!IMPORTANT]\
> The behavior described in this section is available since version 4.5.0.

A Blue/Green Deployment can be deleted and a new one created while your application keeps running. The plugin detects that the deployment it was monitoring is gone, discards everything it had collected, and starts looking for a new deployment. The green endpoint of the new deployment is then discovered automatically, so no application restart is required.

Detection is based on a database no longer reporting any status information for the deployment. Either environment can be the one to notice:

- The **blue** environment stops reporting the deployment. This is the usual case while the deployment is gone.
- The **green** environment stops reporting itself as part of the deployment. Deleting a deployment does not necessarily make the green endpoint unreachable: the green instance may still be running, or its name may still resolve, in which case the plugin keeps connecting successfully to a node that has been detached from the deployment. This signal is additionally only used once the green environment has reported the deployment at least once, so that a green node still waiting for its metadata to be provisioned is not mistaken for a deleted deployment.

Both signals are only used while the deployment is idle in the `AVAILABLE` status. From `SWITCHOVER_INITIATED` onwards, both environments legitimately stop reporting a status as a normal part of the switchover, so an empty result carries no information there. A switchover that stalls is covered by `bgSwitchoverTimeoutMs` instead. A deployment deleted during a switchover is therefore not detected; restart the application in that case.

Because a brief gap can be transient, the deployment is only treated as deleted once one of the above has been the case continuously for `bgDeploymentRemovedGraceMs`. When it is, the plugin logs the following at `INFO`, naming the environment that reported it:

```
[bgdId: '1'] The Blue/Green Deployment is no longer reported by the SOURCE database and is treated as
deleted. Last known phase: CREATED. Resetting the monitoring context and restarting monitoring; a newly
created Blue/Green Deployment will be discovered automatically without restarting the application.
```

After the reset the plugin returns to its baseline checking interval, so allow up to `bgBaselineMs` for a newly created deployment to be picked up, plus the time the RDS service needs to provision the deployment metadata.

### When the green environment cannot be reached

The plugin needs a monitoring connection to the green environment to build the blue-to-green node mapping that a switchover depends on. If it cannot reach green, that mapping is never built and a switchover would have nothing to route traffic to.

When a monitoring endpoint has been unreachable for longer than `bgEndpointUnreachableMs`, the plugin logs a `WARNING` naming the endpoint and how long it has been unreachable, followed by:

```
[bgdId: '1'] The green environment is NOT reachable, so this Blue/Green Deployment is NOT ready for
switchover. Until the driver can reach the green environment it cannot build the blue to green node
mapping that is required to route traffic during a switchover.
```

Treat this as a blocker and resolve it before initiating a switchover. The readiness event described in [Plan your Blue/Green switchover in advance](#plan-your-bluegreen-switchover-in-advance) is not emitted while green is unreachable, and it is emitted once reachability is restored. Reachability is not tracked during the active switchover phases, where nodes are expected to be briefly unavailable.

The readiness event is also withheld when the green environment is reachable but no longer reports itself as part of the deployment. Otherwise the collected topology would still look complete and the deployment would be reported as ready while the blue-to-green mapping named a node that no switchover will ever use.

### Behavior on 4.4.0 and earlier

Neither the reset nor these log messages exist. After a deployment is deleted and recreated, the plugin keeps trying to reach the green endpoint of the deleted deployment indefinitely and never discovers the new one, and its blue-to-green mapping continues to refer to nodes that no longer exist. Restart the application to recover. The condition is only visible at `FINEST`, as a repeating `Opening monitoring connection to <old green endpoint>` line with no matching `Opened` line.

## Resource Considerations

Leaving the `bg` plugin enabled will not break your application or interfere with normal driver functionality, even when no Blue/Green Deployment exists. The plugin operates transparently and does not conflict with other driver features. However, the plugin maintains dedicated monitoring threads and connections to continuously track Blue/Green Deployment status. If you are not planning a Blue/Green switchover in the near future, removing the plugin from your configuration is recommended to conserve these resources.

Since Blue/Green switchovers are scheduled migration events, there is no urgency to remove the plugin immediately. You can plan the configuration change at your convenience.
