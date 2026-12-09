# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [4.8.0] - 2026-12-08
### :magic_wand: Added
- Added recognition and documentation for Aurora data group endpoints and Aurora DB cluster group routing endpoints. The driver supports basic connectivity to both endpoint types, but topology-based plugins such as failover, Enhanced Failure Monitoring, and read/write splitting are not compatible with them. The IAM, Okta, and federated authentication plugins can parse the AWS region from data group endpoint hosts ([PR #2322](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2322), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/CompatibilityEndpoints.md)).
### :bug: Fixed
- Fixed the Data Local Cache Plugin cache key to include the connection's host, port, catalog, schema, `user` and authorization session state, to give each cache hit its own cursor, and to raise an error that occurs while reading a result instead of returning a partial result ([PR #2269](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2269), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheDataCachePlugin.md#how-cached-results-are-isolated)).
- Fixed the Remote Query Cache Plugin with `cacheEnableDatabaseMultiTenancy` serving results cached under the previous account after MariaDB `SET SESSION AUTHORIZATION`, or after a statement wrapped in MariaDB `SET STATEMENT ... FOR` ([PR #2310](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2310), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#security-scope-and-application-requirements)).
- Fixed IAM, federated authentication, and Okta token caches reusing entries across identities. Cache keys now include the AWS signing identity or the identity-provider inputs that created each token ([PR #2265](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2265), [PR #2282](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2282), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)).
- Fixed the AWS Secrets Manager plugins sharing cached secrets across AWS credentials, endpoints, or JSON username and password field names ([PR #2282](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2282), [PR #2295](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2295), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md)).
- Fixed internal c3p0 pools sharing connections across database users or databases, and HikariCP pools sharing connections across databases. Pool keys now include the missing identity fields ([PR #2282](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2282), [PR #2299](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2299), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling)).
- Fixed several KMS Encryption Plugin issues, including encrypted columns read through aliases, parameter mapping in multi-table statements, schema validation, HMAC triggers, key-region fallback, and operation without a master-key allow list ([PR #2313](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2313), [PR #2316](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2316), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheKmsEncryptionPlugin.md)).
- Fixed Global Database connections remaining on readers in the new primary region after a switchover, and made global writer endpoint classification independent of prior `RdsUtils` calls ([PR #2283](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2283), [PR #2286](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2286), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheGdbFailoverPlugin.md)).
- Fixed Blue/Green status monitors selecting a finished switchover row, retaining providers after `Driver.releaseResources()`, and keeping the JVM alive with non-daemon executor threads ([Issue #2280](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2280), [PR #2281](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2281), [PR #2294](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2294), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md)).
- Fixed failover starting on an interrupted thread, retrying unsupported reader selection strategies until timeout, treating PostgreSQL SQLSTATE `08004` as a network error, and repeatedly connecting to a demoted writer instead of refreshing topology ([Issue #2258](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2258), [Issue #2287](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2287), [Issue #2302](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2302), [PR #2259](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2259), [PR #2303](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2303), [PR #2317](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2317), [PR #2318](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2318), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailover2Plugin.md)).
- Fixed monitor shutdown and probe paths that could block cleanup, ignore short Enhanced Failure Monitoring intervals, or leave `fastestResponseStrategy` MySQL pings without network and query timeouts ([PR #2298](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2298), [PR #2319](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2319), [PR #2320](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2320), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md)).
- Fixed authentication tokens, URL passwords and identity-provider response bodies reaching logs, diagnostic snapshots, exceptions or stack traces ([PR #2296](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2296), [PR #2297](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2297), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#logging)).
- Fixed declared wrapper properties being forwarded to target drivers, and added validation for malformed booleans and values outside a property's declared choices ([PR #2300](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2300), [PR #2327](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2327), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters)).
- Fixed JDBC wrapper contract handling, SQL exception SQLSTATE and cause preservation, mutable exposed plugin registries, and `wrapperLoggerLevel` changing root console handler levels ([PR #2321](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2321), [PR #2323](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2323), [PR #2324](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2324), [PR #2325](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2325)).
### :crab: Changed
- The Data Local Cache Plugin now caches only with the PostgreSQL JDBC driver, MySQL Connector/J or MariaDB Connector/J, and bypasses the cache on connections that ran session SQL it cannot track, such as `SET app.tenant_id = ...`, a batch or a `CallableStatement` ([documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheDataCachePlugin.md#how-cached-results-are-isolated)).
- The Remote Query Cache Plugin with `cacheEnableDatabaseMultiTenancy` no longer queries the database for authorization session state while auto-commit is off or a transaction is open. Such connections bypass the cache until the state can be read again, and authorization warnings are logged at most once per connection ([documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#security-scope-and-application-requirements)).
- The KMS Encryption Plugin now supports the optional `encryptionAllowedMasterKeyArns` allow list. When it is omitted, the plugin accepts any master key in `key_storage` with a warning; setting it is strongly recommended and will become required in 5.0.0. The plugin derives `kms.region` from key ARNs when possible, rejects writes it cannot encrypt, and limits new keys to `AES-256-GCM` ([PR #2313](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2313), [PR #2316](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2316), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheKmsEncryptionPlugin.md#restricting-the-kms-keys-the-application-can-use)).
- `CacheMap` reads no longer take a `ConcurrentHashMap` bin lock for live entries; a four-thread benchmark on one hot key improved from 482-537 ns/op to 208-210 ns/op ([PR #2241](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2241)).
- Dependency updates include AWS SDK 2.59.16, Kotlin 2.5.0, PostgreSQL JDBC 42.7.15, JUnit 5.14.5, c3p0 0.15.1, Hibernate ORM 7.4.17.Final, Gradle wrapper 8.14.8, and GitHub Actions updates ([PR #2272](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2272), [PR #2273](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2273), [PR #2274](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2274), [PR #2275](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2275), [PR #2276](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2276), [PR #2277](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2277), [PR #2305](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2305), [PR #2306](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2306), [PR #2307](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2307), [PR #2308](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2308), [PR #2309](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2309), [PR #2328](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2328), [PR #2329](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2329), [PR #2330](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2330), [PR #2331](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2331)).
- CI and tests: restored the Hibernate ORM integration-test workflow by updating the PostGIS image, using an Amazon Linux JDK 21 image for JFR tests on CodeBuild, and splitting the workflow by database engine ([PR #2288](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2288)).
- Documentation: documented that the Data Local Cache Plugin and the Remote Query Cache Plugin are not supported together on the same connection, and updated the configuration assistant for 4.8.0 ([documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/CompatibilityCrossPlugins.md)).

## [4.7.0] - 2026-11-19
### :magic_wand: Added
- Added the Host Monitoring Plugin v3 (`efm3`), which registers each connection with its host monitor once instead of on every JDBC call, so per-call overhead no longer takes shared locks or allocates and monitor memory scales with the number of connections rather than with call volume. In the wrapper's benchmarks, which use a simulated target driver with many connections to one host, `efm3` handled about 2.7 times as many calls per millisecond as `efm2` at 8 or more threads (685-737 versus 246-268), and with 64 connections making 1,000 calls per second each it held 5-6 MB of heap instead of about 125 MB. `efm` and `efm2` are unchanged, and `efm2` remains the default ([PR #2237](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2237), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md#host-monitoring-plugin-v3)).
- Added the Connection Lifetime Plugin (`connectionLifetime`), which limits how long a physical connection is used through `connectionLifetimeMs`, and either reconnects through the endpoint originally supplied by the application or closes the connection when it expires, deferring the action until an active transaction ends ([PR #2228](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2228), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheConnectionLifetimePlugin.md)).
- Added eviction of expired and aborted connections from the internal HikariCP connection pool, so a connection closed by the Connection Lifetime Plugin or aborted by Enhanced Failure Monitoring is not handed out again ([PR #2257](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2257), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheConnectionLifetimePlugin.md#internal-connection-pools)).
### :bug: Fixed
- Fixed connections through RDS Proxy failing after the first connection because the Aurora PostgreSQL dialect sent connection metadata as startup `options`, which RDS Proxy rejects. Connection metadata is no longer sent to RDS Proxy endpoints, and the new `enableConnectionMetadata` property controls it explicitly ([Issue #2240](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2240), [PR #2252](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2252), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters)).
- Fixed the Blue/Green Deployment Plugin staying in the `POST` phase indefinitely after a completed switchover, which also caused it to ignore the deletion and recreation of the deployment ([PR #2242](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2242), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md)).
- Fixed a class configured through `targetDataSourceClassName` being initialized and instantiated before the wrapper verified that it is a `DataSource`; the type is now checked before any of the class's code runs ([PR #2235](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2235)).
### :crab: Changed
- Replaced ordered dialect probing with fingerprint-based detection. The wrapper now runs one to three error-free catalog statements on the first connection instead of up to seven, and the detected dialect no longer depends on the endpoint type, which fixes Global Aurora MySQL clusters reached through an instance endpoint, RDS Proxy or a custom domain resolving to the Aurora MySQL dialect. `Dialect.isDialect` and `Dialect.getDialectUpdateCandidates` are deprecated ([PR #2238](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2238), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/DatabaseDialects.md#how-the-dialect-is-detected)).
- The current transaction state is now read from the target driver when it reports one (PostgreSQL JDBC, MySQL Connector/J and MariaDB Connector/J), and is inferred from executed SQL only when the driver cannot report it. On MySQL with `autocommit=false`, a statement that does not start a server-side transaction, such as `SELECT 1`, is no longer treated as opening one, so failover in that case raises `FailoverSuccessSQLException` instead of `TransactionStateUnknownSQLException` ([PR #2215](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2215), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md#08007---transaction-resolution-unknown)).
- Dependency updates, including AWS SDK 2.59.1, Jackson Databind 2.23.0 and 3.3.0, Jackson JSR-310 2.23.0, OpenTelemetry 1.68.0, Hibernate ORM 7.4.15.Final, jsoup 1.24.1, Vert.x 4.5.36, Gradle wrapper 8.14.7, and GitHub Actions updates ([PR #2223](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2223), [PR #2224](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2224), [PR #2225](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2225), [PR #2226](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2226), [PR #2227](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2227), [PR #2229](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2229), [PR #2246](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2246), [PR #2247](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2247), [PR #2248](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2248), [PR #2249](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2249), [PR #2250](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2250)).
- Documentation: documented HikariCP and c3p0 compatibility across Java runtimes and updated the configuration assistant to recommend compatible pool versions ([PR #2219](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2219), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/GettingStarted.md#java-and-connection-pool-compatibility)).
## [4.6.0] - 2026-11-03

### :magic_wand: Added
- Added data key rotation with resumable, batched re-encryption for columns protected by the KMS Encryption Plugin ([PR #2201](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2201), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheKmsEncryptionPlugin.md#key-rotation)).
- Added `rwTransferSessionStateOnSwitch` to let read/write splitting applications skip session-state application when switching to an already-open reader or writer connection ([PR #2194](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2194), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/SessionState.md#readwrite-splitting-switches)).
- Added the wrapper version and effective plugin codes to Aurora PostgreSQL connection metadata, and added millisecond values to connect-time and execution-time logs ([PR #1432](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1432)).

### :bug: Fixed
- Bounded the important-event and JDBC method-call histories included in exception context, with configurable limits, so their memory use does not grow with query volume ([PR #2189](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2189), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/ExceptionContext.md#latest-events)).
- Fixed the Remote Query Cache Plugin accepting a cache hint after the start of a query; a cache hint must now prefix the query ([PR #2188](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2188), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#cacheability-and-query-hints)).
- Fixed Enhanced Failure Monitoring continuing to monitor the previous host after the wrapper connection changed ([PR #2161](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2161), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md)).
- Fixed stale-DNS reconnects leaving the stale routed host in the host list after connecting to the current writer ([PR #2162](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2162), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md)).
- Fixed stale Enhanced Failure Monitoring v2 registrations affecting a newer monitoring context for the same connection ([PR #2195](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2195), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md)).
- Fixed Aurora PostgreSQL connection `options` being passed unencoded when the wrapper creates HikariCP or c3p0 pooled connections ([PR #2197](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2197), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/DataSource.md#using-the-awswrapperdatasource-with-connection-pooling-frameworks)).
- Fixed MariaDB data sources not applying the wrapper `loginTimeout` as a connect timeout, and added warnings when sub-second wrapper timeouts truncate to zero for target drivers that accept only whole seconds ([PR #2198](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2198), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters)).
- Fixed session-state transfer and reset ordering so settings are applied before autocommit is disabled and uncommitted work is rolled back rather than committed when a physical connection is switched or closed ([PR #2199](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2199), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/SessionState.md#restore-to-the-original-session-state)).
- Fixed KMS Encryption Plugin parameter mapping for repeated and out-of-order placeholders, and made statements that cannot safely map parameters to encrypted columns fail closed by default ([PR #2209](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2209), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheKmsEncryptionPlugin.md#statements-rejected-by-default)).

### :crab: Changed
- Dependency updates, including Jackson Databind 2.22.4 and 3.2.4, Jackson JSR-310 2.22.4, MySQL Connector/J 26.10.0, MariaDB Connector/J 3.5.11, Hibernate ORM 7.4.14.Final, AWS X-Ray Recorder SDK 2.21.2, and GitHub Actions updates ([PR #2171](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2171), [PR #2172](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2172), [PR #2173](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2173), [PR #2192](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2192), [PR #2193](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2193), [PR #2202](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2202), [PR #2204](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2204), [PR #2205](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2205), [PR #2211](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2211), [PR #2212](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2212), [PR #2213](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2213), [PR #2214](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2214)).
- CI and test improvements: moved active workflows and integration suites to CodeBuild, corrected per-job network authorization and cleanup, aligned required gate names, removed manual Maven tag republishing, restored and extended test coverage, and stabilized failover and Blue/Green integration tests ([PR #2176](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2176), [PR #2177](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2177), [PR #2179](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2179), [PR #2180](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2180), [PR #2181](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2181), [PR #2182](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2182), [PR #2183](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2183), [PR #2184](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2184), [PR #2187](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2187), [PR #2190](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2190), [PR #2196](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2196), [PR #2200](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2200), [PR #2207](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2207), [PR #2208](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2208)).
- Documentation: updated the configuration assistant for 4.5.0 and corrected its setup instructions ([PR #2174](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2174), [PR #2175](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2175), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/JDBC-WRAPPER-CONFIGURATION-ASSISTANT.md)).
- Documentation: clarified Remote Query Cache key scope and isolation limits ([PR #2191](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2191), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#security-scope-and-application-requirements)).

## [4.5.0] - 2026-10-13

### :magic_wand: Added
- Added opt-in tenant-aware caching to the Remote Query Cache Plugin through `cacheEnableDatabaseMultiTenancy`. When enabled, supported PostgreSQL role and `search_path` state, or MySQL/MariaDB account, role, and database state, are incorporated into cache keys to reduce cross-tenant cache collisions. This provides best-effort hardening, not a guaranteed tenant-isolation boundary ([PR #2140](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2140), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#database-multi-tenancy-opt-in)).

### :bug: Fixed
- Fixed plain `Statement` reads not being balanced under `queryLevelLoadBalancing`, so both `Statement` and `PreparedStatement` reads now honor a reader rotation ([PR #2139](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2139), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAutoReadWriteSplittingPlugin.md#query-level-load-balancing)).
- Fixed read/write roles not being verified for host lists supplied in the connection string; a host whose actual role disagrees with the connection string is now corrected in the host list and reported, so reader and writer selection use the verified role ([PR #2137](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2137), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#using-the-readwrite-splitting-plugin-with-a-host-list-from-the-connection-string)).
- Fixed defects found by a full architecture review, including the Data Local Cache Plugin being unbounded in both staleness and size (it is now bounded by `dataCacheTtlMs` and `dataCacheMaxSize`, which reject negative values), the KMS encryption annotation being documented as stripped from the statement when it is in fact sent to the database and visible in server-side query logs, the differing abort deadlines of `efm` and `efm2`, and the `weightedRandom` and `highestWeight` selectors being applied to an Aurora topology where `weight` records load rather than preference ([PR #2136](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2136), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheDataCachePlugin.md#configuration-parameters)).
- Fixed the AWS Secrets Manager plugin building a new Secrets Manager client for every connect retry; the client is now reused across the retries of a connection attempt ([PR #2130](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2130), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md#bridging-a-credential-rotation-window)).
- Fixed PostgreSQL target datasource settings not being applied to an XA connection on Java 24 ([PR #2129](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2129), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingXADataSource.md#passing-properties-to-the-wrapper-and-the-target-xadatasource)).
- Fixed the Blue/Green plugin staying pinned to a deleted deployment; its collected state is now discarded and the new green endpoint rediscovered without restarting the application, and an unreachable green environment is now reported at `WARNING` instead of only at `FINEST` ([PR #2117](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2117), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md#deleting-and-recreating-a-deployment)).
- Fixed refreshed host measurements not being published to the load-aware host selectors, which left `lowestLoad` and the other load-based strategies selecting on stale CPU and replica lag values ([PR #2115](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2115), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/HostSelectionStrategies.md)).

### :crab: Changed
- Improved Remote Query Cache Plugin safety when `cacheEnableDatabaseMultiTenancy` is enabled. Recognized session-state operations and user-defined variable references now disable caching for the connection, while certain session-dependent queries bypass the cache for that query only ([PR #2160](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2160), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#security-scope-and-application-requirements)).
- Completed the Javadoc tags that produced doclint warnings and repaired a broken Javadoc reference that was failing the snapshot build ([PR #2104](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2104), [PR #2135](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2135)).
- Dependency updates, including Hibernate ORM 7.4.11.Final, Jackson Databind (2.22.3 and 3.2.3), Jackson JSR-310 2.22.3, Kotlin stdlib 2.4.20, slf4j-simple 2.0.20, Narayana JTA 5.12.7.Final, c3p0 0.14.2, jsoup 1.23.2, Vert.x 4.5.34, and various GitHub Actions bumps ([PR #2105](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2105), [PR #2106](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2106), [PR #2107](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2107), [PR #2112](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2112), [PR #2113](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2113), [PR #2114](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2114), [PR #2120](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2120), [PR #2121](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2121), [PR #2122](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2122), [PR #2123](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2123), [PR #2124](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2124), [PR #2125](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2125), [PR #2132](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2132), [PR #2133](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2133), [PR #2134](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2134), [PR #2143](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2143), [PR #2144](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2144), [PR #2150](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2150), [PR #2151](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2151), [PR #2152](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2152), [PR #2153](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2153), [PR #2154](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2154), [PR #2156](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2156)).
- CI and test improvements: fixed the Java 17+ integration test classpath and the CI IP cleanup, used driver properties for the test topology connection, raised the in-container test heap to avoid a MariaDB Blue/Green out-of-memory failure, retried an Aurora failover that the RDS API reverts, and stopped leaking RDS parameter groups ([PR #2118](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2118), [PR #2119](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2119), [PR #2128](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2128), [PR #2147](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2147), [PR #2148](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2148)).
- Documentation:
  - added an "Available Since Version" column to the parameter tables ([PR #2131](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2131), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters))
  - documented the `topology-monitoring-` property prefix and the credentials a shared `clusterId` also shares ([PR #2116](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2116), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/ClusterId.md))
  - corrected the MariaDB pipelining guidance for Connector/J 3.x ([PR #2145](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2145), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md#mariadb))
  - added notes explaining the compatibility tables ([PR #2142](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2142), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/Compatibility.md))
  - clarified the Remote Query Cache Plugin guidance ([PR #2138](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2138), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md))
  - refreshed the project landing page ([PR #2141](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2141), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/index.html)).

## [4.4.0] - 2026-08-20

### :magic_wand: Added
- Added the `autoSimpleReadWriteSplitting`, `gdbAutoReadWriteSplitting`, `gdbSimpleReadWriteSplitting`, and `gdbAutoSimpleReadWriteSplitting` plugins, extended query-level load balancing (`queryLevelLoadBalancing`, `loadBalancingIncludeWriter`) to every read/write splitting plugin, and added statement recreation on connection switch (`allowStatementRecreationOnConnectionSwitch`), which re-creates a reused statement on the connection a query is routed to ([PR #2016](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2016), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md)).
- Added XA distributed transaction support through the new `AwsWrapperXADataSource`, which lets an application enlist wrapper connections in JTA-managed distributed transactions with PostgreSQL, MySQL, and MariaDB ([PR #2045](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2045), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingXADataSource.md)).
- Added the `assumeWriteTransaction` parameter to the SQL-routing read/write splitting plugins, which routes a transaction that was not declared read-only to the writer, including its leading reads ([PR #2094](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2094), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAutoReadWriteSplittingPlugin.md#transactions-and-autocommit)).
- Added opt-in connect retry to the AWS Secrets Manager plugins (`secretsManagerConnectRetryTimeoutMs`, `secretsManagerConnectRetryIntervalMs`), which re-fetches credentials and retries with capped exponential backoff so new connections survive a secret rotation window ([PR #2097](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2097), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md#bridging-a-credential-rotation-window)).
- Added the `allowAwsLoginSession` parameter, which resolves AWS credentials from an `awsProfile` that authenticates through a `login_session` entry using the region resolved for the connection ([PR #2050](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2050), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)).
- Added the `bgReleaseOnBlueDnsUpdate` parameter, which releases held traffic as soon as all blue endpoints resolve to new IP addresses instead of waiting for the deployment to report a post-switchover status ([PR #2101](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2101), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md)).

### :bug: Fixed
- Fixed monitoring connections inheriting node-selection properties such as `targetServerType`, and stopped treating an unreadable `NOT_CREATED` Blue/Green status as a rollback, which together could hold traffic for the full timeout during a switchover ([PR #2101](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2101), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md)).
- Fixed statements, result sets, and metadata objects reporting a stale connection, which caused a false "The internal connection has changed" error for driver-bound JDBC objects such as a `ResultSet` obtained from `Array#getResultSet` ([PR #2077](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2077), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md)).
- Fixed a connection being pinned to a reader when autocommit is off but no transaction has started, so the first write of an implicit transaction reaches the writer ([PR #2086](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2086), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAutoReadWriteSplittingPlugin.md#transactions-and-autocommit)).
- Fixed transaction detection missing `BEGIN`/`COMMIT` hidden behind `--` and `#` line comments, which could leave a transaction stranded on another connection ([PR #2056](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2056), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md)).
- Fixed `connectTimeout`, `socketTimeout`, and `tcpKeepAlive` not reaching the target driver's `XADataSource`, which disabled failure detection and failover on XA connections ([PR #2058](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2058), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingXADataSource.md)).
- Fixed failover aborting with a raw runtime exception when an internal HikariCP pool failed to initialize; the failure is now reported as a `SQLException` and retried ([PR #2051](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2051), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md)).
- Fixed `wrapperLoggerLevel` being applied after the driver's first log record and being a silent no-op in `AwsWrapperDataSource` and `AwsWrapperXADataSource` ([PR #2071](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2071), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#using-the-java-util-logger)).
- Fixed a `password=` query parameter in a user-supplied connection URL leaking into `FINE` and `FINEST` log records ([PR #2080](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2080), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#logging)).
- Fixed negative timeout and expiration values such as `loginTimeout`, `iamExpiration`, and `failoverTimeoutMs` being accepted silently; they now fail fast with a clear error ([PR #2081](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2081), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters)).
- Fixed EFM v1 and EFM v2 monitoring threads silently dying on a transient exception, which leaked memory and disabled failure detection ([PR #2069](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2069), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md)).
- Fixed a `NoSuchMethodError` during IAM token generation when an older AWS SDK `auth` module is on the classpath ([PR #2082](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2082), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)).
- Fixed IAM tokens being signed for the wrong region after a region change, such as a cross-region failover ([PR #2078](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2078), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)).
- Fixed host selection throwing an unsupported-strategy error for custom endpoints that use the `any` substitution strategy ([PR #2102](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2102), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheCustomEndpointPlugin.md)).

### :crab: Changed
- Reworked the read/write splitting plugins onto a single unified implementation. The existing `readWriteSplitting`, `autoReadWriteSplitting`, `srw`, and `gdbReadWriteSplitting` plugin codes and their behavior are unchanged ([PR #2016](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2016), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md)).
- Schema-qualified the driver's internal SQL, including the Global Database queries, so functions, operators, `LIKE`, and casts resolve independently of the session `search_path` ([PR #2052](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2052), [PR #2076](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2076), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/GlobalDatabases.md)).
- Reading a cached XML value now works on classpaths that provide a standalone Xerces, where it previously failed. DTDs remain disallowed ([PR #2095](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2095), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#xml-columns)).
- Continued the Checker Framework `NullnessChecker` adoption and enforced it in CI ([PR #2055](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2055)).
- Dependency updates, including MySQL Connector/J 26.7.0, MariaDB Connector/J 3.5.10, Jackson Databind 3.2.2, Atomikos 6.0.1, JBoss Logging 3.6.3.Final, jsoup 1.23.1, Vert.x 4.5.32, and various GitHub Actions bumps ([PR #2053](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2053), [PR #2054](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2054), [PR #2062](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2062), [PR #2063](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2063), [PR #2064](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2064), [PR #2066](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2066), [PR #2067](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2067), [PR #2090](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2090), [PR #2092](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2092), [PR #2093](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2093), [PR #2100](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2100)).
- CI and test improvements: sharded integration tests across parallel jobs and clusters, repaired and extended the JMH benchmarks, retried RDS/EC2 throttling in the test harness, fixed IntelliJ warnings and javadoc reference errors, and tightened Blue/Green test assertions ([PR #2049](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2049), [PR #2059](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2059), [PR #2060](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2060), [PR #2074](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2074), [PR #2075](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2075), [PR #2079](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2079), [PR #2088](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2088), [PR #2089](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2089), [PR #2098](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2098)).
- Documentation:
  - documented the telemetry metrics emitted by each plugin and corrected the central metrics list ([PR #2070](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2070), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/Telemetry.md))
  - improved the search-ability of the Aurora custom endpoint plugin and distinguished Aurora custom endpoints from user custom domains ([PR #2072](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2072), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheCustomEndpointPlugin.md))
  - clarified the Jackson 3.x runtime dependency for the Secrets Manager and Okta plugins ([PR #2084](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2084), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md))
  - noted that `allowAwsLoginSession` is unnecessary on AWS SDK 2.51.1 and later ([PR #2085](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2085), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md))
  - improved the configuration assistant skill and fixed a Blue/Green force-connect comment ([PR #2044](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2044), [PR #2046](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2046), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/JDBC-WRAPPER-CONFIGURATION-ASSISTANT.md)).

## [4.3.0] - 2026-07-23

### :magic_wand: Added
- Added a Blue/Green pre-switchover readiness log message to provide better visibility into the switchover lifecycle ([PR #2032](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2032), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md)).

### :bug: Fixed
- Fixed endpoint resolution to fail fast on unresolvable instance endpoints for non-RDS hosts instead of retrying ([PR #2036](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2036), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailover2Plugin.md)).
- Fixed `DefaultConnectionPlugin` strategy selection to allow a null role (any host) ([PR #2033](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2033), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/HostSelectionStrategies.md)).

### :crab: Changed
- Improved the `CachedSQLXML` user experience ([PR #2034](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2034), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheRemoteQueryCachePlugin.md#xml-columns)).
- Documentation: improved the configuration assistant skill for issue [#2020](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2020) ([PR #2031](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2031), [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/JDBC-WRAPPER-CONFIGURATION-ASSISTANT.md)).
- Dependency updates, including Hibernate ORM 7.4.5.Final, Jackson (2.22.1 and 3.2.1), Kotlin stdlib 2.4.10, Vert.x 4.5.31, AWS X-Ray Recorder SDK 2.21.1, and various GitHub Actions bumps ([PR #2024](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2024), [PR #2025](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2025), [PR #2026](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2026), [PR #2027](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2027), [PR #2028](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2028), [PR #2029](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2029), [PR #2030](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2030), [PR #2037](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2037), [PR #2038](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2038), [PR #2039](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2039), [PR #2040](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2040), [PR #2041](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2041)).

## [4.2.0] - 2026-07-13

### :magic_wand: Added
- Added automatic read/write splitting driven by SQL parsing via the new `autoReadWriteSplitting` and `sqlParser` plugins, which route statements to a reader or writer based on the parsed SQL ([PR #1995](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1995)).
- Added query-level load balancing for the `autoReadWriteSplitting` plugin so read traffic can be distributed across readers on a per-query basis ([PR #2009](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2009)).
- Added the `awsSecretsManager2` plugin, which uses a stale-while-revalidate caching strategy to serve credentials from cache while refreshing them in the background ([PR #1985](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1985)).
- Added `lowestLoadByCpu` and `lowestLoadByLag` host selection strategy variants that default to CPU-dominant and lag-dominant weighting respectively ([PR #1997](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1997)).

### :bug: Fixed
- Fixed the configuration profile not being propagated to eagerly-created topology monitors, which could leave those monitors without profile-configured plugins ([Issue #2020](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/2020), [PR #2021](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2021)).
- Fixed the custom endpoint monitor's throttling backoff being bypassed ([PR #2014](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2014)).
- Fixed an NPE caused by a check-then-act race in `ImportantEventService#removeExpiredEvents` ([PR #1987](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1987)).

### :crab: Changed
- Adopted the Checker Framework `NullnessChecker` across the codebase to improve null-safety ([PR #1981](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1981), [PR #1998](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1998), [PR #1999](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1999), [PR #2007](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2007), [PR #2008](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2008), [PR #2010](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2010), [PR #2015](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2015), [PR #2018](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2018)).
- Dependency updates, including PostgreSQL JDBC driver 42.7.13, Hibernate ORM 7.4.4.Final, Jackson (2.22.0 and 3.2.0), Kotlin 2.4.0, c3p0 0.14.1, Gradle Shadow plugin 8.3.11, and various GitHub Actions bumps ([PR #2012](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2012), [PR #2006](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2006), [PR #2013](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2013), [PR #2005](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2005), [PR #2000](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2000), [PR #1991](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1991), [PR #1988](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1988), [PR #1994](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1994), [PR #1990](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1990), [PR #2001](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2001), [PR #2003](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2003), [PR #2004](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2004), [PR #2002](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2002), [PR #1993](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1993), [PR #1992](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1992)).
- Documentation: 
  - clarified internal and external connection pool stacking guidance ([PR #2019](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/2019)) 
  - documented the MariaDB driver Aurora pipelining caveat ([PR #1984](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1984)) 
  - clarified setting wrapper properties via JDBC URL parameters ([PR #1983](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1983)) 
  - added examples for specifying driver properties ([PR #1982](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1982)).

## [4.1.0] - 2026-06-17

### :magic_wand: Added
- Added accessible AWS regions support (`gdbAccessibleRegions`) and configurable monitoring connection priority (`monitoringConnectionPriority` / `gdbMonitoringConnectionPriority`) for Global Aurora Databases, allowing deployments with restricted cross-region network reachability to constrain failover, read/write splitting, and topology monitoring to reachable regions ([PR #1940](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1940)).
- Added `LowestLoadHostSelector` and `HighestLoadHostSelector` host selection strategies that choose hosts based on CPU and replica lag metrics with configurable weights ([PR #1969](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1969)).
- Added `waitForInitialTopologyMs` property to the Aurora Initial Connection Strategy Plugin to distribute concurrent initial reader connections (e.g. connection-pool prefill) across readers instead of routing them all to a single reader ([Issue #1968](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1968), [PR #1977](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1977)).
- Added a self-contained AI configuration assistant skill to help users configure the wrapper with their own AI tools ([PR #1941](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1941)).

### :bug: Fixed
- Fixed `ConfigurationProfile` not being propagated to `PartialPluginService`, which caused internal monitoring workers to lose access to profile-configured plugins (e.g. IAM) and fail permanently after the IAM token TTL expired ([Issue #1800](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1800), [PR #1919](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1919)).
- Fixed target-driver-specific session state (e.g. PostgreSQL `currentSchema` and `readOnly`) being lost across connection switches triggered by plugins such as `initialConnection`, `failover2`, and read/write splitting ([Issue #1787](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1787), [PR #1921](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1921)).
- Fixed the Blue/Green plugin remaining stuck in `IN_PROGRESS` after RDS completed switchover, which could exhaust connection pools and require an application restart ([Issue #1920](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1920), [PR #1923](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1923)).
- Fixed the Read/Write Splitting Plugin getting stuck retrying an unreachable reader instead of falling back to the writer ([Issue #1324](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1324), [PR #1966](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1966)).
- Lowered the log level emitted on a successful failover (`FailoverSuccessSQLException`) from `SEVERE` to `INFO` to avoid spurious error alerts in monitoring systems ([Issue #1951](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1951), [PR #1952](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1952)).
- Fixed `AbstractMonitor.stop()` not shutting down its executor, causing monitor shutdown to block for the full termination timeout ([PR #1967](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1967)).

### :crab: Changed
- Deprecated `HighestWeightHostSelector` in favor of the new load-based host selectors ([PR #1969](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1969)).
- The failover plugin now checks whether the current connection requires strict-writer failover mode ([PR #1976](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1976)).
- Upgraded `jsqlparser` to 4.9 ([PR #1949](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1949)).
- Dependency updates, including PostgreSQL JDBC driver 42.7.11 (addresses [CVE-2026-42198](https://nvd.nist.gov/vuln/detail/CVE-2026-42198)), MySQL Connector/J 9.7.0, MariaDB Connector/J 3.5.9, OpenTelemetry, Jackson, and various AWS SDK modules ([PR #1912](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1912), [PR #1960](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1960), [PR #1974](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1974), [PR #1908](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1908), [PR #1910](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1910)).
- Cleaned up compiler warnings and fixed a failing javadoc check ([PR #1934](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1934), [PR #1964](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1964)).
- CI and test improvements: parallelized standard integration tests, added Gradle caching, sped up the unit test and coverage job, fixed required-check gating for docs-only PRs, improved test resource cleanup, and fixed several flaky integration tests ([PR #1915](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1915), [PR #1916](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1916), [PR #1918](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1918), [PR #1931](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1931), [PR #1933](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1933), [PR #1935](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1935), [PR #1963](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1963), [PR #1967](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1967), [PR #1970](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1970)).
- Documentation: added a list of other AWS Advanced Wrapper drivers and fixed a README typo and a broken Failover Plugin link ([PR #1962](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1962), [PR #1953](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1953)).

## [4.0.1] - 2026-05-13

### :bug: Fixed
- Fixed EFM/EFM2 plugins throwing RuntimeException when used with non-RDS URLs such as localhost, custom hostnames, or IP addresses ([Issue #1896](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1896), [PR #1907](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1907)).
- Fixed `Driver.releaseResources()` not shutting down internal background threads (connection pruning, event batching, cache cleanup), causing lingering threads in modular frameworks ([Issue #1878](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1878), [PR #1906](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1906)).
- Fixed static executors not being recreatable after `releaseResources()`, causing silent task discards in subsequent test runs and failover scenarios ([PR #1914](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1914)).
- Fixed NPE in various classes ([PR #1898](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1898)).
- Added allowlist classes for `CacheResultSet` deserialization to prevent unsafe Java deserialization ([PR #1905](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1905)).
- Fixed PostgreSQL topology detection queries to ensure function calls are fully qualified ([commit](https://github.com/aws/aws-advanced-jdbc-wrapper/commit/01be7ea47b13cd98754fff459ba95a97191cbd41)).

### :crab: Changed
- Added missing javadocs ([PR #1899](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1899)).

## [4.0.0] - 2026-05-06

### :crab: Breaking Changes

> [!WARNING]\
> This breaking change only impacts customers implementing their own custom plugins. Otherwise no changes are required. 4.0 removes aliases from `HostSpec` and related APIs ([PR #1790](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1790)).
> #### Alias Removal
> - Removed aliases from `HostSpec`.
> - Removed `PluginService.fillAliases()`; use `PluginService.identifyConnection()` instead.
> - Changed `PluginService.setAvailability()` signature.
> - Added `PluginService.setRoutedHostSpec()` to record connection routing events and use it for the current connection info.
>
> If you have custom plugins that use `fillAliases()` or rely on `HostSpec` aliases, please update them to use `identifyConnection()` and the new `setRoutedHostSpec()` method.

### :magic_wand: Added
- Added KMS Encryption Plugin for encrypting/decrypting database credentials using AWS KMS ([PR #1772](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1772), [PR #1894](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1894)).
- Added support for Global Write Forwarding in secondary region ([PR #1842](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1842)).
- Added `verifyInitialConnectionRole` property to verify the initial connection role matches the expected role ([PR #1811](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1811)).
- Added support for Jackson 3 in Secrets Manager plugin and Okta plugin ([PR #1803](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1803)).
- Added GPG keys verification to release workflow ([PR #1816](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1816)).
- Added OpenSSF scorecard and SLSA provenance ([PR #1804](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1804)).

### :bug: Fixed
- Fixed `AuroraStaleDnsHelper.getVerifiedConnection()` returning `null` when the topology contained a writer with cluster DNS, causing connection pools like HikariCP to silently drain to zero ([PR #1789](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1789), [PR #1810](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1810)).
- Fixed `ConfigurationProfile` plugin list being missed in `ServiceUtility.createMinimalServiceContainer` method ([Issue #1800](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1800), [PR #1802](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1802)).
- Fixed EFM monitoring the cluster endpoint instead of the instance endpoint by using `getHost` instead of `getUrl` in `identifyRdsType` ([PR #1823](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1823)).
- Fixed Blue/Green connect routing issue ([PR #1872](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1872)).
- Fixed stale `PreparedStatement` caching after failover events, which caused permanent failure states in application servers like Open Liberty ([PR #1889](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1889)).

### :crab: Changed
- Improved connection tracker by using a double-linked list to store connection weak references, improving performance of removing connections from the tracked connection list when connections close ([PR #1856](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1856)).
- Improved least connections strategy to randomly choose among pools with equal connection counts, evenly distributing traffic ([PR #1847](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1847)).
- Refactored retry logic into a utility class ([PR #1857](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1857)).
- Return `null` when no eligible hosts found in host strategy method ([PR #1860](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1860)).
- Improved logging and cleaned up message file ([PR #1881](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1881)).
- Security improvements: replaced mutable action tags with SHA, added `SECURITY.md` and `CODEOWNERS.md`, added SLSA provenance ([PR #1804](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1804)).
- Documentation:
  - Added Open Liberty support documentation ([PR #1891](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1891)).
  - Improved Blue/Green permission guidance ([PR #1845](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1845)).
  - Noted reduced switchover downtime on recent Aurora PostgreSQL versions for Blue/Green plugin ([PR #1883](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1883)).
  - Updated universally compatible plugins documentation ([PR #1890](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1890)).
  - Fixed broken link ([PR #1871](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1871)).

## [3.3.0] - 2026-03-26

### :magic_wand: Added
- Added connection state snapshot to exceptions as a suppressed exception, providing detailed driver state information (topology, plugin state, recent events) to aid troubleshooting ([PR #1720](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1720), [PR #1742](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1742)).
- Added ability to set host availability based on the latest connection results in panic mode, allowing the host list provider to reflect actual node health ([PR #1745](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1745)).
- Added Remote Query Cache Plugin and plugin documentation ([PR #1531](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1531),[PR #1771](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1771), [PR #1784](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1784), [PR #1797](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1797)).

### :bug: Fixed
- Fixed 5-second delay when using the failover plugin caused by an unnecessary sleep ([PR #1774](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1774)).
- Fixed security exception thrown by pgjdbc under Java 24 ([PR #1780](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1780)).
- Fixed exception raised when a connection was already cleaned up during garbage collection ([PR #1785](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1785)).
- Fixed Blue/Green connect routing to overrule other plugins and properly handle connection exceptions during switchover ([PR #1741](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1741)).
- Fixed Blue/Green plugin to drop blue connections when a switchover starts ([PR #1744](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1744)).
- Fixed writer availability not being updated when a new writer host is detected after failover ([PR #1746](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1746)).
- Fixed SAML auth plugins (Okta/ADFS) using local credentials instead of assumed SAML credentials when looking up region for Global Database endpoints ([PR #1712](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1712)).
- Fixed read/write splitting and failover plugin ordering to ensure correct behavior ([PR #1721](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1721)).
- Fixed cache removal from fastest response strategy as it was unnecessary ([PR #1709](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1709)).
- Fixed `instanceName` comparison to use host instead of hostId ([PR #1796](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1796)).
- Removed unnecessary `isClosed` flag that was never being set ([PR #1710](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1710)).
- Masked connection properties containing "password" (e.g. `trustCertificateKeyStorePassword`) in logs ([PR #1740](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1740)).

### :crab: Changed
- Removing the IP address check in StaleDnsHelper ([PR #1695](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1695)).
- Removed panic mode cooldown to prevent issues where the plugin exits panic mode prematurely during GDB failover ([PR #1708](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1708)).
- Refactored EFM plugins to use storage and monitoring services ([PR #1756](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1756)).
- Refactored IAM auth plugins to use StorageService ([PR #1759](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1759)).
- Refactored federated auth plugins to use StorageService ([PR #1758](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1758)).
- Refactored fastest response time strategy plugin to use StorageService ([PR #1760](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1760)).
- Refactored SecretsManager plugin to use StorageService ([PR #1763](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1763)).
- Introduced abstract `SamlAuthPlugin` to reduce code duplication between Okta and ADFS plugins ([PR #1755](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1755)).
- Refactored host role retrieval logic ([PR #1684](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1684)).
- Replaced background connection pruning thread with `ScheduledExecutorService` for simpler and more reliable cleanup ([PR #1782](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1782)).
- Updated Hibernate integration tests to run against Java 17, 21, 22, and 24 using Hibernate 7.3.0; updated Spring and Hibernate sample code to latest versions ([PR #1783](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1783)).
- Split MySQL and MariaDB driver integration test workflows to reduce runtime and avoid hitting GitHub Actions 6-hour limit ([PR #1723](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1723)).
- Added integration tests for major Java LTS versions ([PR #1769](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1769), [PR #1773](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1773), [PR #1786](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1786)).
- Fixed Blue/Green deployment integration tests: removed premature certificate change assertion, fixed MariaDB IAM connectivity, and added post-switchover execution assertions ([PR #1705](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1705)).
- Small performance optimization for HostSpec class ([PR #1724](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1724)).
- Optimized `WeightedRandomHostSelector` using weighted reservoir sampling, removing dependency on the `weightedRandomHostWeightPairs` property and reducing the number of list traversals ([PR #1701](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1701)).
- Use a context pool to reduce memory allocation overhead in efm plugins ([PR #1770](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1770)).
- Documentation:
  - Document AWS credentials requirements for plugins using the AWS SDK ([PR #1706](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1706)).
  - Updated GDB docs and set `gdbRwRestrictWriterToHomeRegion` and `gdbRwRestrictReaderToHomeRegion` to `true` by default ([PR #1730](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1730)).
  - Updated parameter list in README ([PR #1731](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1731)).
  - Clarified that the `bg` plugin can be left on post-switchover but will consume additional resources ([PR #1722](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1722)).
  - Fixed broken link to `clusterId` docs in `UsingTheFailover2Plugin.md` ([PR #1748](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1748)).
  - Fixed incorrect comment in topology utils ([PR #1747](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1747)).

## [3.2.0] - 2026-02-04

### :magic_wand: Added
- Added the Global Database Failover Plugin (`gdbFailover`), introducing home-region awareness and configurable failover logic for in-home and out-of-home scenarios. See the [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheGdbFailoverPlugin.md) for more information ([PR #1676](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1676)).
- Added the Global Database Read/Write Splitting Plugin (`gdbReadWriteSplitting`), introducing home-region awareness for read/write splitting connections. See the [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheGdbReadWriteSplittingPlugin.md) for more information. ([PR #1690](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1690)).
- Documentation:
    - Added documentation for the critical `clusterId` parameter. Refer to the [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/ClusterId.md) for more information ([PR #1681](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1681) and [PR #1692](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1692)).

### :bug: Fixed
- Custom cluster of type `reader` with excluded members incorrectly allowed writer host connections ([PR #1680](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1680)).
- Memory spiking when creating statements in Blue/Green monitor ([PR #1683](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1683)).
- IAM-related plugins unable to parse the correct region from global cluster endpoints ([PR #1679](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1679)).
- Correctly set Host ID in `createHost` in `TopologyUtils` ([PR #1696](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1696)).
- Handle SdkClientException and avoid a high rate of AWS SDK calls in `customEndpoint` plugin ([PR #1702](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1702)).
- Consider topology verified if topology from all readers remains consistent ([PR #1697](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1697)).

### :crab: Changed
- Refactor read/write splitting plugins ([PR #1682](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1682)).
- Documentation:
    - Update documentation on how to properly [register a custom plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/development-guide/LoadablePlugins.md#register-the-custom-plugin) ([PR #1685](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1685)).

## [3.1.0] - 2026-01-20

### :bug: Fixed
- Fix custom endpoint plugin incorrectly failing over to excluded members ([Issue #1662](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1662)).
- Keep reader failover connection open if failover succeeded ([PR #1674](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1674)).
- Fix connection failure error message with the initial connection plugin ([PR #1675](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1675)).
- Limit refresh rate backoff in Custom Endpoint Plugin, and speedup after successful calls ([PR #1650](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1650)).

### :crab: Changed
- Use try-with-resources ResourceLock to lock ([PR #1659](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1659)).
- Improve connection garbage collecting by using LazyCleaner (Java 11+ and Java 8) ([PR #1661](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1661)).
- Improve connection management in RW Splitting Plugin ([PR #1673](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1673)). 
- Documentation:
  - Clarify driver support for Global Databases and update maven search ([PR #1653](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1653)).
  - Fix gradle snapshot example ([PR #1651](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1651)).
  - Various improvements ([PR #1654](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1654)).
  - Improve `srw` plugin documentation when using non-RDS clusters ([PR #1657](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1657)).
  - Remove incorrect `cluster-` prefix from global instance endpoints in examples ([PR #1664](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1664) and [PR #1672](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1672)). 

### :magic_wand: Added
- Add ability to configure internal connection pool with configuration parameters ([PR #1658](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1658)).
- Add connection parameters to configure client-sided secrets expiration time and allow custom Secret Value parsing in Secrets Manager Plugin ([PR #1663](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1663) and [PR #1671](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1671)).
- Configurable instance substitution and role verification in AuroraInitialConnectionStrategyPlugin (`initialConnection` plugin) ([PR #1655](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1655)).
- Documentation:
    - Added plugin version availability ([PR #1656](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1656)).
    - Added explicit instructions for global databases ([PR #1660](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1660)).
    - Document how the custom annotations work ([PR #1564](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1564)).

## [3.0.0] - 2025-12-18

### :crab: Breaking Changes

> [!WARNING]\
> 3.0 removes the suggested ClusterId functionality ([PR #1570](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1570)).
> #### Suggested ClusterId Functionality
> Prior to this change, the wrapper would generate a unique cluster ID based on the connection string and the cluster topology; however, in some cases (such as custom endpoints, IP addresses, and CNAME aliases, etc), the wrapper would generate an incorrect identifier. This change was needed to prevent applications with several clusters from accidentally relying on incorrect topology during failover which could result in the wrapper failing to complete failover successfully.
> #### Migration
> | Number of Database Clusters in Use | Requires Changes | Action Items                                                                                                                                                                                                                                                                                                                                                                            |
> |------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | Single database cluster            | No               | No changes required                                                                                                                                                                                                                                                                                                                                                                     |
> | Multiple database clusters         | Yes              | Review all connection strings and add mandatory `clusterId` parameter ([PR #1476](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1476)). See [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailover2Plugin.md#failover-plugin-v2-configuration-parameters) for `clusterId` parameter configuration |

> [!WARNING]\
> 3.0 removes deprecated code ([PR #1572](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1572) and [PR #1637](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1637)).
> #### Deprecated Code Removal
> Some methods marked as deprecated in version 2.x.x are now removed in 3.0.
> If you implemented any custom classes such as custom Connection Plugins, please review the changes in [PR #1572](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1572) for proper replacements.

> [!WARNING]\
> 3.0 removes deprecated configuration parameters ([PR #1577](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1577)).
> #### Deprecated Configuration Parameters Removal
> Deprecated configuration parameters `keepSessionStateOnFailover` and `enableFailoverStrictReader` are now removed in 3.0. If you used these two parameters along with the Failover Connection Plugin, please review the changes from [PR #1577](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1577) for the proper replacements.

> [!WARNING]\
> 3.0 removes the ConnectionPluginFactory#getInstance(PluginService, Properties) method ([PR #1633](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1633)).
> #### ConnectionPluginFactory#getInstance(PluginService, Properties) Removal
> The ConnectionPluginFactory#getInstance(PluginService, Properties) method has now been removed.
> The ConnectionPluginFactory#getInstance(FullServicesContainer, Properties) method should be used instead.
> The code below shows a short example of how to migrate from the removed method to the replacement method for users
> that have created their own ConnectionPluginFactory classes.
> #### Migration
> ```java
> public class FooPluginFactory implements ConnectionPluginFactory {
>     ConnectionPlugin getInstance(FullServicesContainer servicesContainer, Properties props) {
>         return new FooPlugin(servicesContainer.getPluginService(), props);
>     }
> }
> ```


### :bug: Fixed
- Incorrect nodeId in HostSpec for RDS Multi-AZ cluster ([PR #1579](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1579)).
- Avoid duplicates in manifest file ([PR #1607](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1607)).
- Add expiration time for cached reader connections and refactor Blue/Green plugin ([PR #1626](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1626)).
- During Blue/Green switchover IAM host name should be based on green host ([PR #1642](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1642)).
- Restart Blue/Green monitors when B/G switchover is completed. That closes unnecessary monitoring connections to old blue and green clusters. It also prepares for further Blue/Green switchover ([PR #1639](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1639)). 

### :crab: Changed
- Improve Javadoc ([PR #1576](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1576)). 
- Remove mutable keys from HostSpec#hashCode and document immutability requirements ([PR #1565](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1565)).
- Deprecate `enableGreenNodeReplacement` parameter ([PR #1578](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1578)), use the [Blue/Green Connection Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md) instead.
- Deprecate `auroraStaleDns` plugin ([PR #1590](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1590)), use the [Aurora Initial Connection Strategy Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md) instead.
- Add [Aurora Initial Connection Strategy Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md)(`initialConnection`) plugin to default plugin list ([PR #1592](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1592)).
- Remove unused `StorageService` method ([PR #1597](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1597)).
- Remove deprecated `ConnectionService` classes ([PR #1598](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1598)).
- Logging improvement for RW Splitting plugin ([PR #1604](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1604)).
- Refactor dialects and host list providers to reduce code duplication ([PR #1588](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1588)).
- Use monitoring host list providers by default ([PR #1636](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1636)).
- Cache `efm2` monitor key for better performance ([PR #1644](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1644)).

### :magic_wand: Added
- Global Databases and Global Database endpoint support. Both in-region and cross-region failovers are supported now ([PR #1573](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1573), [PR #1575](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1575), [PR #1645](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1645)).
- Recognize RDS Proxy custom endpoints ([PR #1583](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1583)).
- Public `PluginService` interface extended with a new method helping to identify a source of connection. Knowing whether a connection is brand new or obtained from a pool helps to improve connection management. Custom plugins implemented by user can now use this new method ([PR #1581](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1581)).
- Allow overriding the IAM token property name ([PR #1603](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1603)).
- [Simple Read/Write Splitting Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheSimpleReadWriteSplittingPlugin.md) (`srw`). This plugin adds functionality to switch between endpoints via calls to the `Connection#setReadOnly` method. It does not rely on cluster topology. It relies purely on the provided endpoints and their DNS resolution ([PR #1586](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1586)).
- Automatically trigger writer failover when connections are incorrectly established as read-only connections ([PR #1609](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1609)).
- Documentation:
  - Required permissions for non-admin users accessing MultiAZ clusters ([PR #1602](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1602)).
  - Add link for simplifying MySQL permission configuration process ([PR #1631](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1631)).
  - Improved [Compatibility Guide](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/Compatibility.md) ([PR #1638](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1638)).
  - Example code improvements ([PR #1623](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1623)).


## [2.6.8] - 2025-12-04

### :bug: Fixed
- Wait timeout for custom endpoint info ([PR #1616](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1616))
- Use custom endpoint as cluster ID to prevent accumulating of connections if using a custom endpoint in a connection string ([PR #1619](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1619))

### :crab: Changed
- Improve exception handling when DB server reaches maximum available connections ([PR #1621](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1621))
- Improve connection management to prevent connection leaking in topology monitor ([PR #1624](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1624))


## [2.6.7] - 2025-11-25

### :bug: Fixed
- Handle nested auth exceptions in MySQLExceptionHandler ([PR #1601](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1601)) and in other handlers ([PR #1605](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1605)).
- Outdated topology during Blue/Green switchover leads to wrong connection failover ([PR #1599](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1599)).
- Ensure Blue/Green monitor instances are set up properly ([PR #1612](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1612)).

### :crab: Changed
- Documentation:
    - Replace references to AWS JDBC Driver to AWS Advanced JDBC Wrapper for consistency ([PR #1595](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1595))
    - Update instructions regarding MySQL permissions ([PR #1608](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1608))

## [2.6.6] - 2025-11-05

### :magic_wand: Added
- Added support for `eu`, `au`, and `uk` domains and `rds-fips` subdomains ([PR #1585](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1587))

### :crab: Changed
- Scoped down GitHub Token permissions ([PR #1571](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1571))
- Improved integration testing by cleaning up the test environment before each run([PR #1562](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1562))
- Documentation:
  - Added [compatibility guide](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/Compatibility.md) documentation which covers [database type compatibility](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/CompatibilityDatabaseTypes.md), [database URL type compatibility](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/CompatibilityEndpoints.md), and [cross plugins compatibility](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/54aa6324a2373e745e1a41823b20ad2109fdcb4e/docs/using-the-jdbc-driver/CompatibilityCrossPlugins.md) ([PR #1567](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1567))
  - Removed IAM Multi-AZ DB Cluster limitation from documentation ([PR #1569](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1569))
  - Update integration testing guide with clean-up step ([PR #1584](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1584))

## [2.6.5] - 2025-10-16

### :magic_wand: Added
- Weighted random host selector strategy ([PR #1537](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1537)).

### :bug: Fixed
- Problem where monitor plugin chains were created unnecessarily, leading to performance degradation ([PR #1530](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1530)).
- Limitless rounding bug for host weights ([PR #1537](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1537)).
- Issue with Blue/Green metadata retrieval for PG databases after switchover is completed ([PR #1552](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1552)).
- Issue where host monitors would occasionally call isValid() without a timeout ([PR #1546](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1546)).
- Verify connection is not a stale writer in the cluster topology monitor ([PR #1322](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1322)).
- Issue where the closedExplicitly flag in the Failover2 plugin was not updated correctly ([PR #1560](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1560)).

### :crab: Changed
- Refactor failover handler tasks to use separate PluginService instances ([PR #1514](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1514)).
- Replace ConnectionService with ServiceUtility ([PR #1534](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1534)).
- Decouple initialization objects and clean up initialization logic ([PR #1541](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1541)).
- Refactor PG SQL queries to be fully qualified ([PR #1561](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1561)).
- Documentation:
  - Required permissions for non-admin to the Blue/Green docs ([PR #1559](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1559)).
  - Remove important service dependency in the Blue/Green docs ([PR #1544](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1544)).
  - Supported service versions required for Blue/Green support ([PR #1548](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1548)).
  - Remove outdated information regarding Blue/Green support ([PR #1549](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1549)).
  - Correct property for the Secrets Manager plugin ([PR #1556](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1556)).
  - ClusterId requirement when using non-standard RDS URLs([PR #1553](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1553) and [PR #1558](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1558)).
  - RDS Proxy compatibility ([PR #1535](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1535)).

## [2.6.4] - 2025-08-28

### :bug: Fixed
- Handle unauthorized exceptions while getting custom endpoint details ([PR #1521](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1521)).
- Fix invalid POM file and optional dependencies ([PR #1524](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1524)).
- Use HostSpec#getUrl() to check for matching hosts instead of HostSpec#equals() ([PR #1523](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1523)).

### :crab: Changed
- Update AWS SDK to 2.33.5 to address CVE-2025-58056 vulnerability ([PR #1528](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1528)).

## [2.6.3] - 2025-08-28

### :magic_wand: Added
- Add support for pgvector ([PR #1494](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1494)).

### :bug: Fixed
- Fix a bug where the incorrect variable was being used in the RuntimeException when an invalid metrics backend is configured ([PR #1516](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1516)).

### :crab: Changed
- Update Blue/Green Plugin [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md) to specify wrapper versions in the known limitation section and clarify compatibility within the current service landscape ([PR #1490](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1490)), ([PR #1512](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1512)).
- Adapt EFM2, Limitless, and Fastest Response plugins to use StorageService, MonitorService, and ConnectionService ([PR #1495](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1495)).
- Revise [README](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md) intro to focus on the universal benefits of using the wrapper library ([PR #1508](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1508)).
- Removed pom dependencies ([PR #1517](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1517)).

## [2.6.2] - 2025-07-31

### :crab: Changed
- Reverted the breaking change to suggested `clusterId` functionality ([PR #1476](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1493)), which made `clusterId` a required parameter in applications using multiple database clusters. This change will be reintroduced later as a major version update.

## [2.6.1] - 2025-07-21
> [!WARNING]\
> This patch removes the suggested ClusterId functionality.
> #### Suggested ClusterId Functionality
> Prior to this change, the wrapper would generate a unique cluster ID based on the connection string and the cluster topology; however, in some cases (such as custom endpoints, IP addresses, and CNAME aliases, etc), the wrapper would generate an incorrect identifier. This change was needed to prevent applications with several clusters from accidentally relying on incorrect topology during failover which could result in the wrapper failing to complete failover successfully.
> #### Migration
> | Number of Database Clusters in Use | Requires Changes | Action Items                                                                                                                                                                                                                                                                                                                                                                            |
> |------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | Single database cluster            | No               | No changes required                                                                                                                                                                                                                                                                                                                                                                     |
> | Multiple database clusters         | Yes              | Review all connection strings and add mandatory `clusterId` parameter ([PR #1476](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1476)). See [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailover2Plugin.md#failover-plugin-v2-configuration-parameters) for `clusterId` parameter configuration |

### :magic_wand: Added
- Add a Blue/Green Support Behaviour and Version Compatibility section to the Blue Green Plugin documentation ([PR #1475](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1475)).

### :bug: Fixed
- Incorrectly handling XX000 errors as network-related errors ([Issue #1453](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1453)).
- Several minor issues in the Blue Green Plugin ([PR #1441](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1441), [PR #1479](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1479)).

### :crab: Changed
- Performance optimization ([PR #1444](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1444)).
- Blue/Green Plugin [documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md) to include default and suggested parameter values.
- Updated Hibernate tests to Hibernate version 7.0.2.

## [2.6.0] - 2025-06-10
### :magic_wand: Added
- Add support of Blue/Green Deployment for Aurora MySQL clusters, Aurora PostgreSQL clusters, RDS MySQL Instances, and RDS PostgreSQL Instances. See [Using The Blue/Green Deployment Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheBlueGreenPlugin.md).
- Allow driver to recognize lower case parameters ([PR #1361](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1361)).
- Set names for all internal threads ([PR #1410](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1410)).

### :bug: Fixed
- Fix connection leaks in Limitless Plugin:
    - [PR #1369](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1369).
    - [PR #1388](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1388).
- Fix wrong calls in wrapper class ([PR #1413](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1413)).
- Fix host info type ([PR #1423](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1423)).
- Include optional trailing dot in DNS regex patterns ([Issue #1381](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1381)).
- Clean up connections in a separate thread ([Issue #1390](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1390)).

### :crab: Changed
- Javadoc improvement ([PR #1368](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1368)).
- Set `failover2` as default plugin ([PR #1414](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1414)).
- Improve logging for Limitless Plugin ([PR #1431](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1431)).
- Clarifies support for blue/green deployments by specifying minimum versions ([PR #1434](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1434)).

## [2.5.6] - 2025-04-09
### :bug: Fixed
- Issue with non-cluster database dialects and/or custom domains ([PR #1315](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1315)).
- Use ExecutorService to manage node monitoring threads to prevent thread leaking ([PR #1325](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1325)).

### :crab: Changed
- Set default SSLInsecure parameter to false.

### :magic_wand: Added
- C3P0 example. See [here](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/examples/AWSDriverExample/src/main/java/software/amazon/C3P0Example.java).

## [2.5.5] - 2025-03-06
### :bug: Fixed
- Various reader failover fixes ([PR #1227](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1227)) & ([PR #1246](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1246)).
- Avoid encoding MariaDB connection properties ([PR #1237](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1237)).
- Custom domains during failover ([PR #1265](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1265)).
- Skip failover on interrupted thread ([Issue #1283](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1283)).
- Log message parameters ([PR #1303](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1303)).

### :crab: Changed
- Revise default monitor poll rate from 15s to 7.5s for the Limitless Connection Plugin. For more information see the [docs](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheLimitlessConnectionPlugin.md).
- Consolidate cache clean-up in a single place ([PR #1234](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1234)).
- Relocate custom handlers ([PR #1235](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1235)).
- Improve forceConnect pipeline ([PR #1238](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1238)).
- Update deprecated ConnectionProviderManager function calls ([PR #1256](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1256)).
- Remove mysql-connector-j library dependency for MariaDb ([PR #1287](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1287)).
- Refactor AuroraTestUtility ([PR #1252](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1252)).

### :magic_wand: Added
- Documentation for Fastest Response Strategy Plugin. See [List of Available Plugins](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#list-of-available-plugins).

## [2.5.4] - 2024-12-23
### :bug: Fixed
- Avoid setting ignoreNewTopologyRequestsEndTimeNano on initial connection ([PR #1221](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1221)).
- Limitless Connection Plugin set round-robin weights properly to original properties, not a copy ([PR #1223](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1223)).

### :crab: Changed
- Update dependencies to address [CVE-2024-47535](https://www.cve.org/CVERecord?id=CVE-2024-47535) ([Issue #1229](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1229)).

## [2.5.3] - 2024-11-29
### :magic_wand: Added
- Add WRITER custom endpoint type ([PR #1202](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1202)).

### :bug: Fixed
- Custom endpoint monitor obeys refresh rate ([PR #1175](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1175)).
- Abort interrupts running queries ([PR #1182](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1182)).
- Use the AwsCredentialsProviderHandler from the ConfigurationProfile when it is defined ([PR #1183](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1183)).
- Use iamHost property in federated auth and okta plugins ([PR #1191](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1191)).
- Initialize failover2 topology monitors after dialect is updated ([PR #1198](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1198)).
- Avoid updating topology before setReadOnly() ([PR #1190](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1190)).
- Various minor limitless fixes ([PR #1180](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1180)).
- Use correct value for SlidingExpirationCache#put cache item expiration ([PR #1203](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1203)).
- Failover mode is set to reader-or-writer for reader cluster URLs ([PR #1204](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1204)).

### :crab: Changed
- Use singleton for null telemetry objects in NullTelemetryFactory ([PR #1188](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1188)).

## [2.5.2] - 2024-11-4
### :bug: Fixed
- Limitless Connection Plugin to reduce extra connections made during new connection creation ([PR #1174](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1174)).

## [2.5.1] - 2024-10-24
### :bug: Fixed
- `RdsHostListProvider#getClusterId` returning null `clusterId` causing NPE in Limitless Connection Plugin ([PR #1162](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1162)).

## [2.5.0] - 2024-10-18

### :magic_wand: Added
- Custom Endpoint Plugin. See [UsingTheCustomEndpointPlugin.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheCustomEndpointPlugin.md).
- Allow driver failover when network exceptions occur in the connect pipeline for the failover 2 plugin ([PR #1133](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1133) and [PR #1143](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1143)).

### :bug: Fixed
- Use the cluster URL as the default cluster ID ([PR #1131](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1131)).
- Fix logic in SlidingExpirationCache and SlidingExpirationCacheWithCleanupThread ([PR #1142](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1142)).
- Limitless Connection Plugin to check dialect and attempt recovery in case an unsupported dialect is encountered ([PR #1148](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1148)).
- Don't get Statement from closed ResultSet ([PR #1130](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1130)).
- Add null checks to the limitless plugin ([PR #1152](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1152)).
- Verify plugin presence based on actual plugin list ([PR #1141](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1141))

### :crab: Changed
- Updated expected URL patterns for Limitless Databases ([PR #1147](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1147)).
- Removed MaxPermSize JVM arg in gradle.properties ([PR #1132](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1132)).

## [2.4.0] - 2024-09-25

### :magic_wand: Added
- Limitless Connection Plugin. See [UsingTheLimitlessConnectionPlugin.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheLimitlessConnectionPlugin.md).
- A new reworked and re-architected failover plugin. See [UsingTheFailover2Plugin.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailover2Plugin.md).
- Logic and a connection property to enable driver failover when network exceptions occur in the connect pipeline ([PR #1099](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1099)).
- Virtual Threading support ([PR #1120](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1120)).

### :bug: Fixed
- Unwrap nested exceptions when checking for login exceptions ([Issue #1081](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1081)).

## [2.3.9] - 2024-08-09

### :bug: Fixed
- Statement object cast error ([Issue #1045](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1045)).
- Missing required dependency in the bundled jar for ADFS Authentication ([PR #1083](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1083)).

### :crab: Changed
- Documentation:
    - Information on HikariCP's instantiation failure messages. See [Connecting with a DataSource](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/DataSource.md#hikaricp-pooling-example).
    - Required dependencies for the Okta Authentication Plugin. See [Okta Authentication Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheOktaAuthPlugin.md#prerequisites).

## [2.3.8] - 2024-07-31

### :bug: Fixed
- Avoid setting a blank catalog when closing a connection ([PR #1047](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1047)).
- Ensure the `enableGreenNodeReplacement` parameter setting is used during connection ([Issue #1059](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1059)).
- Ensure GovCloud DNS patterns are supported ([PR #1054](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1054)).

## [2.3.7] - 2024-06-05

### :magic_wand: Added
- Documentation:
  - Warnings of transitive dependencies for IAM, Federated, and Okta Authentication plugins ([PR #1007](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1007)).
  - Section in Known Limitations regarding Virtual Threading and possible pinning due to use of `synchronized` in the codebase ([Issue #1024](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1024)).

### :bug: Fixed
- Driver incorrectly truncating nested connection options when parsing connection urls resulting in unexpected errors ([PR #988](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/988)).
- `ConfigurationProfilePresetCodes.isKnownPreset` incorrectly returning false ([Issue #1000](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1000)).
- Documentation:
  - Incorrect reference to Federated Authentication Plugin ([PR #1008](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/1008)).
  - Broken links in code example documentation ([Issue #1017](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/1017)).

## [2.3.6] - 2024-05-01

### :magic_wand: Added
- Okta Authentication Support. See [UsingTheOktaAuthPlugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheOktaAuthPlugin.md).
- Documentation:
  - Aurora Initial Connection Strategy Plugin. See [UsingTheAuroraInitialConnectionStrategyPlugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md)
  - Additional instructions to enable logging for Spring and Spring Boot. See [Logging](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#logging).

### :bug: Fixed
- Connection identification and tracking in the host list provider (PR #943)[https://github.com/aws/aws-advanced-jdbc-wrapper/pull/943].
- Green node endpoint replacement, allowing the AWS Advanced JDBC Wrapper to detect and connect to green nodes after Blue/Green switchover (PR# 948)(https://github.com/aws/aws-advanced-jdbc-wrapper/pull/948). Addresses [issue #678](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/678).
- MariaDB Pool Datasource support. Addresses [issue #957](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/957).

### :crab: Changed
- Log level of `Failover.startWriterFailover` and `Failover.establishedConnection` from `fine` to `info` for better visibility of failover-related logs ([Issue #890](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/890)).
- Telemetry's connection property documentation. See [Telemetry](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/Telemetry.md).

## [2.3.5] - 2024-03-14

### :magic_wand: Added
- Sample code configuring the AWS Advanced JDBC Wrapper with DBCP ([PR #930](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/930)).

### :crab: Changed
- Fix issue with deadlock while using prepared transactions and PostgreSQL Explicit Locking ([PR #918](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/918)).
- Removed `ConnectionStringHostListProvider#identifyConnection` since it is not used ([PR #920](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/920)).

## [2.3.4] - 2024-03-01
### :magic_wand: Added
- Documentation:
  - Bundled Uber Jar for Federated Authentication. See [UsingTheFederatedAuthPlugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFederatedAuthPlugin.md#bundled-uber-jar).
  - Using the Read Write Splitting Plugin's internal connection pool with Spring applications. See [UsingTheReadWriteSplittingPlugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pools).
- Spring Framework application code examples with load balanced access to database cluster reader instances ([PR #852](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/852)).
- New configuration preset `SF_` optimized for Spring Framework applications ([PR #852](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/852)).
- Lightweight alternative for IAM token generator that requires fewer dependencies ([PR #867](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/867)).

### :bug: Fixed
- Fixes to session state transfer ([PR #852](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/852)).
- Enhanced Host Monitoring Plugin (EFM) v2 plugin to use `ConcurrentHashMap` instead of `HashMap` to avoid `ConcurrentModificationException` ([Issue #855](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/855)).
- Move lock location and skip executing `Statement.getConnection` when running `Statement.cancel` to fix `Statement.cancel` for MySQL ([PR #851](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/851))
- Remove Telemetry trace associated with a Monitor thread because traces for long-running tasks is an anti-pattern ([PR #875](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/875)). 

### :crab: Changed
- HostSelector implementations to take into account HostAvailability ([PR #856](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/856)).
- Reduced the number of Regular Expression checks with `Matcher.find` to improve performance ([PR #854](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/854)).
- HostSpec class to not use a default lastUpdateTime and instead use null ([PR 877](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/877)).
- Moved Reader Selection Strategies out of the `UsingTheReadWriteSplittingPlugin` doc and into its own page. See [HostSelectionStrategies](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/HostSelectionStrategies.md). 

## [2.3.3] - 2024-01-23
### :magic_wand: Added
- Documentation:
  - [Read Write Splitting Plugin Limitations with Spring Boot/Framework](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#limitations-when-using-spring-bootframework).
  - AWS Profile configuration parameter. See [README](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md#properties), [UsingTheJDBCDriver](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#aws-advanced-jdbc-wrapper-parameters), and [AwsCredentialsConfiguration](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/custom-configuration/AwsCredentialsConfiguration.md).
- Example code for ReadWriteSplitting Plugin ([PR #765](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/765)).
- Enabling AWS Profile for IAM and AWS Secrets Manager authentication plugins ([PR #786](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/786)).

### :bug: Fixed
- SqlMethodAnalyzer to handle empty SQL query and not throw IndexOutOfBoundsException ([PR #798](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/798)).
- Restructure try blocks in dialects for exception handling ([PR #799](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/799)).
- Log message to communicate that an RDS Custom Cluster endpoint can't be used as the 'clusterInstanceHostPattern' configuration setting ([PR 801](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/801)).
- Make a variable volatile in RdsHostListProvider ([Issue #486](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/486)).
- Transfer session state during failover ([Issue #812](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/812)).
- Release all stopped monitors so that they are not reused ([PR #831](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/831)).
- Added update candidates for the MariaDB dialect in order to swap to MySQL dialects in the case of using a MySQL database with the protocol `jdbc:aws-wrapper:mariadb://`, and fixed the RDS MySQL dialect from incorrectly returning false in `isDialect` method ([Issue #789](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/789)).

### :crab: Changed
- Session state tracking and transfer redesign ([PR #821](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/821)).
- Improve Multi-AZ cluster detection ([PR #824](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/824)).
- Enhanced Host Monitoring Plugin (EFM) v2 plugin is now a default plugin. The original EFM plugin can still be used by specifying `efm` in the `wrapperPlugins` parameter ([PR #825](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/825)). 
- Update China endpoint patterns ([PR #832](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/832)).

## [2.3.2] - 2023-12-18
### :magic_wand: Added
- [Federated Authentication Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFederatedAuthPlugin.md), which supports SAML authentication through ADFS ([PR #741](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/741)).
- [**Experimental** Enhanced Host Monitoring Plugin v2](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md#experimental-host-monitoring-plugin-v2), which is a redesign of the original Enhanced Host Monitoring Plugin that addresses memory leaks and high CPU usage during monitoring sessions ([PR #764](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/764)).
- Fastest Response Strategy Plugin, which implements a new autoscaling strategy ([PR #755](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/755)).
- Plugin code for Aurora Initial Connection Strategy Plugin. This plugin returns an instance endpoint when connected using a cluster endpoint ([PR #784](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/784)).

### :bug: Fixed
- Use existing entries to update the round-robin cache ([PR #739](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/739)).

### :crab: Changed
- Updated HikariCP example to include configuring the datasource with a JDBC URL ([PR #749](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/749)).
- Replaced the `sychronized` keyword with reentrant locks in AwsCredentialsManager ([PR #785](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/785)).
- Set HostId in HostSpec when connecting using Aurora instance endpoints ([PR #782](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/782)).

## [2.3.1] - 2023-11-29
### :magic_wand: Added
- User defined session state transfer functions ([PR #729](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/729)).
- Documentation for using the driver with RDS Multi-AZ database clusters ([PR #740](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/740)).
- [Configuration profiles](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#configuration-profiles) and [configuration presets](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/ConfigurationPresets.md) ([PR #711](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/711) and [PR #738](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/738)).

### :bug: Fixed
- Stopped monitoring threads causing out of memory errors ([PR #718](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/718)).
- Automatically register a target driver in the class path to prevent `No suitable driver` SQL exceptions ([PR #748](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/748)).

### :crab: Changed
- Session state tracking to include additional state information ([PR #729](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/729)).
- Log level for intentionally ignored exceptions to reduce the number of warnings ([PR #751](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/751)).

## [2.3.0] - 2023-11-23
### :magic_wand: Added
- Fast switchover support for Amazon RDS Multi-AZ DB Clusters ([PR #690](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/690)).
- Endpoint override for the AWS Secrets Manager plugin ([PR #707](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/707)).
- Allow users to set up a lambda to initialize new connections ([PR #705](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/705)).
- Introduced `Dialect.prepareConnectProperties` to allow dialect classes to modify connection properties when opening a new connection ([PR #704](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/704)).
- Native telemetry support ([PR #617](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/617)).
- Documentation on known limitations with global databases ([PR #695](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/695)).

### :bug: Fixed
- Continue monitoring if unhandled Exception is thrown ([PR #676](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/676)).
- Password properties are now masked in logs ([PR #701](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/701) and [PR #723](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/723)).
- Issue when getting a connection for a closed statement ([PR #682](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/682)).
- Maven coordinates in README ([PR #681](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/681)).
- Update topology for specific methods ([PR #683](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/683)).

### :crab: Changed
- Added buffer to IAM token expiry and moved token expiry time creation ([PR #706](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/706)).
- Documentation on known limitations with Blue/Green deployments ([PR #680](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/680)).

## [2.2.5] - 2023-10-03
### :magic_wand: Added
- Optional preservation of partial session state post failover ([PR #632](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/632)).
- Round Robin host selection strategy ([PR #603](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/603)).
- Sample application failover retry with Spring Boot ([PR #638](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/638)).

### :crab: Changed
- Renamed the `messages.properties` file to `aws_advanced_jdbc_wrapper_messages.properties` ([Issue #633](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/633)).

## [2.2.4] - 2023-08-29
### :magic_wand: Added
- Host Availability Strategy to help keep host health status up to date ([PR #530](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/530)).
- Implement `setLoginTimeout` from a suggested enhancement ([Discussion #509](https://github.com/aws/aws-advanced-jdbc-wrapper/discussions/509)).

### :bug: Fixed
- Allow connecting with reader cluster endpoints for Aurora PostgreSQL versions 13.9 and greater by changing the `AuroraPgDialect` topology query ([Issue #593](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/593)).
- Race condition issues between `MonitorThreadContainer#getInstance()` and `MonitorThreadContainer#releaseInstance()` ([PR #601](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/601)).

### :crab: Changed
- Dynamically sets the default host list provider based on the dialect used. User applications no longer need to manually set the AuroraHostListProvider when connecting to Aurora Postgres or Aurora MySQL databases.
- Deprecated AuroraHostListConnectionPlugin.
  - As an enhancement, the wrapper is now able to automatically set the Aurora host list provider for connections to Aurora MySQL and Aurora PostgreSQL databases.
    Aurora Host List Connection Plugin is deprecated. If you were using the `AuroraHostListConnectionPlugin`, you can simply remove the plugin from the `wrapperPlugins` parameter.
    However, if you choose to, you can ensure the provider is used by specifying a topology-aware dialect, for more information, see [Database Dialects](docs/using-the-jdbc-driver/DatabaseDialects.md).
- Propagate `Connection.clearWarnings()` to underlying connections in the Read Write Splitting Plugin so that the connection object does not accumulate warning messages  ([Issue #547](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/547)).
- Close underlying connections in the Read Write Splitting Plugin after switching to read-write or read-only depending on whether internal connection pooling is used ([PR #583](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/583)).
- Sort plugins by default to prevent plugin misconfiguration. This can be disabled by setting the property `autoSortWrapperPluginOrder` to false ([PR #542](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/542)).
- Documentation:
  - Clarified AWS Advanced JDBC Wrapper limitations with Blue/Green deployments. See [Known Limitations](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/KnownLimitations.md#amazon-rds-bluegreen-deployments).
  - Updated and reworded main [README.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md) page.

## [2.2.3] - 2023-07-28
### :magic_wand: Added
- Developer plugin to help test various scenarios including events like network outages and database cluster failover. This plugin is NOT intended to be used in production environments and is only for testing ([PR #531](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/531)).
- Documentation:
  - Developer plugin. See [UsingTheJdbcDriver](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#list-of-available-plugins) and [UsingTheDeveloperPlugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheDeveloperPlugin.md).
  - MySQL code samples ([PR #532](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/532)).
  - Add a Table of Contents section for the sample codes on README.md. See [README.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md#examples).
  - Sample tutorial and code example for Vert.x. See the [tutorial](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/examples/VertxExample/README.md) and [code example](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/examples/VertxExample/src/main/java/com/example/starter/MainVerticle.java).
  - Added Properties section on the README listing all the driver properties and where they are used. See the [README.md](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/README.md#properties).

## [2.2.2] - 2023-07-05
### :magic_wand: Added
- Official support for Amazon Aurora with MySQL compatibility. The AWS Advanced JDBC Wrapper has been validated to support [MySQL JDBC Driver](https://github.com/mysql/mysql-connector-j) and [MariaDB JDBC Driver](https://github.com/mariadb-corporation/mariadb-connector-j).
- Documentation:
  - Maintenance and release policy ([PR #442](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/442) and [PR #507](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/507)).
  - Migration guide for moving from the AWS Advanced JDBC Wrapper for MySQL to the AWS Advanced JDBC Wrapper ([PR #510](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/510)).

### :crab: Changed
- Improved integration test suite performance by creating required test database clusters in advance ([PR #411](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/411)).
- Documentation:
  - Correct `portNumber` to `serverPort` in Hikari example ([PR #504](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/504)).
  - Updated Maven Central links and references to third party framework examples ([PR #499](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/499)).

## [2.2.1] - 2023-6-16

### :bug: Fixed
- Move the Spring Wildfly example `gradle.properties` file to `examples/SpringWildflyExample/spring` ([Issue #491](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/491)).

## [2.2.0] - 2023-6-14
### :magic_wand: Added
- Autoscaling and the least connections strategy ([PR #451](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/451)).
- [Target driver dialects](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/TargetDriverDialects.md) ([PR #452](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/452)).
- Elastic Load Balancer URL support ([PR #476](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/476)).
- Documentation:
  - Using the Driver with plain RDS Databases. See [Using the Driver](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#using-the-aws-advanced-jdbc-wrapper-with-plain-rds-databases).
  - Internal connection pool behaviour only verifying password on initial connection. See [Using the Read Write Splitting Plugin Internal Connection Pooling document](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling) and [code example](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/examples/AWSDriverExample/src/main/java/software/amazon/InternalConnectionPoolPasswordWarning.java).
  - Link performance test in table of contents. See [Documentation Table of Contents](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/Documentation.md).
  - Cluster URLs are not internally pooled. See [Using Read Write Splitting Plugin Internal Connection Pooling](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling).
  - The `leastConnections` strategy in the [Using Read Write Splitting Plugin Internal Connection Pooling](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling) at point 3.
- Sample code and tutorial for using the driver with:
  - [Spring and Hibernate](./examples/SpringHibernateExample/README.md)
  - [Spring and Wildfly](./examples/SpringWildflyExample/README.md)
  - [Spring and Hikari](./examples/SpringBootHikariExample/README.md)

### :bug: Fixed
- Pruned null connections in connection tracker plugins ([PR #461](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/461)).
- HikariCP integration tests and reworked AwsWrapperDataSource by removing property names, introduced a set of simple properties to set database, server name and server port ([PR #468](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/468)).
- Checkstyle failure due to modified license and driver connection provider passing original properties resulting properties being overridden for subsequent connections ([PR #471](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/471)).
- IamAuthConnectionPlugin to properly prioritize the override property IAM_DEFAULT_PORT then Hosts port, and then Dialect port ([Issue #473](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/473)).
- Values for the `wrapperLoggerLevel` parameter are no longer case-sensitive ([#PR #481](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/481)).

### :crab: Changed
- Extended test logs with thread names ([PR #465](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/465)).
- Updated logging format so it is easier to distinguish the logger name from the log message ([PR #469](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/)).

## [2.1.2] - 2023-5-21
### :crab: Changed
- Explicitly check for 28000 and 28P01 SQLStates in the IAM authentication plugin after SQLExceptions are thrown ([PR #456](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/456) and [PR #457](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/457)).

## [2.1.1] - 2023-5-15
### :bug: Fixed
- MySQL reference in code that could impact workflows with other drivers ([PR #446](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/446)).

## [2.1.0] - 2023-5-11
### :magic_wand: Added
- Checks for stale writer records in `AuroraHostListProvider` obtained after writer-failover so that they are not used ([PR #435](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/435)).

### :bug: Fixed
- Potential security concern by ensuring that user-specific connections in the connection pool are returned to the correct user ([PR #432](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/432)).
- Connection state transfer bug where switching from read-only connection to writer connection incorrectly triggers the failover process ([Issue #426](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/426)).
- Incorrect invalidation of the newly promoted writer and random readers after failover. EFM plugin to use instance endpoint as the monitoring endpoint in case the initial connection is established using cluster endpoint ([PR #431](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/431)).
- Running Hibernate tests no longer runs unrelated tests ([PR #417](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/417)).
- Reader failover using a shared Properties object resulting in race conditions ([PR #436](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/436) & [PR #438](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/438)).
- Temporarily setting the socket timeout for the topology query if it is not set, to avoid topology query from executing indefinitely ([PR #416](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/416)).

### :crab: Changed
- Removed logic from the failover plugin that changes connection to a writer instance when `setReadOnly(false)` is called on a reader connection ([Issue #426](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/426)). This functionality already exists in the read write splitting plugin.
- Removed Multi-writer cluster related code as they are no longer supported ([PR #435](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/435)).
- Clarified documentation on the failover process to account for Aurora PostgreSQL clusters being offline during failover ([PR #437](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/437)).
- :warning: Breaking changes were introduced with the new `failoverMode` configuration parameter ([PR #434](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/434)):
    - The `failoverMode` parameter replaces the `enableFailoverStrictReader` configuration parameter.
    - If you were previously using `enableFailoverStrictReader=true`, please update it to `failoverMode=strict-reader`.
    - For more information, please check the ([documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md#failover-parameters))

## [2.0.0] - 2023-04-28
### :magic_wand: Added
- [Read / Write Splitting (Official Release)](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md).
- [Internal connection pools for the R/W splitting plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling) ([PR #359](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/359))
- [Database dialects](./docs/using-the-jdbc-driver/DatabaseDialects.md) ([PR #372](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/372) addresses [Issue #341](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/341)), which allow users to specify the database type to connect to.

### :bug: Fixed
- Fetched the instance endpoint and added it to the host aliases for connections established using custom domains ([Issue #386](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/386)).

### :crab: Changed
- Parsed region from ARN ([PR #392](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/392) addresses [Issue #391](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/391)).
- Updated documentation on:
  1. how to run integration tests ([PR #396](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/396)).
  2. required DataSource properties ([PR #398](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/398))
- :warning: Breaking changes were introduced with the internal connection pool changes ([PR #359](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/359)):
  - The ConnectionPlugin interface has introduced three new methods: forceConnect, acceptsStrategy, and getHostSpecByStrategy. Although the AbstractConnectionPlugin implements default behavior for these methods, you should consider adding your own implementations if you have implemented a custom ConnectionPlugin. More details on these methods can be found in the ConnectionPlugin Javadocs and the [pipelines documentation](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/development-guide/Pipelines.md).
  - The HostListProvider interface has introduced a new method: getHostRole. If you have implemented your own HostListProvider, you will need to implement this method. More details on this method can be found in the HostListProvider Javadocs.

## [1.0.2] - 2023-03-31
### :magic_wand: Added
- Default list of plugins added to the parameter `wrapperPlugins` ([PR #332](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/332)).
- Read-write splitting plugin example using Spring JDBC template. See [Read-Write Splitting Spring JDBC Template Example](./examples/AWSDriverExample/src/main/java/software/amazon/ReadWriteSplittingSpringJdbcTemplatePostgresExample.java).
- Read-write splitting plugin benchmark and performance results ([PR #340](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/340) & [PR #316](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/316)).
- Aurora Connection Tracker plugin tracks all opened connections and closes all impacted connections after a failover ([PR #298](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/298)).
- Driver Metadata plugin allows users to override the driver name ([PR #371](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/371) addresses [Issue #370](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/370)).
- Documentation for the Driver Metadata plugin and Aurora Connection Tracker plugin. See [Using The Driver Metadata Connection Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheDriverMetadataConnectionPlugin.md) & [Using The Aurora Connection Tracker Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheAuroraConnectionTrackerPlugin.md).

### :bug: Fixed
- Unwrapped Savepoint objects when passing them in as parameters ([Issue #328](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/328)).
- Added null checks to `WrapperUtils#getConnectionFromSqlObject()` ([Issue #348](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/348)).
- Extra question mark in `clusterInstanceHostPattern` parameters is no longer filtered out when setting the connection string ([PR #383](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/383)).

### :crab: Changed
- Lock initialization of `AuroraHostListProvider` ([PR #347](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/347)).
- Optimized thread locks and expiring cache for the Enhanced Monitoring Plugin ([PR #365](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/365)).
- Updated Hibernate sample code to reflect changes in the wrapper source code ([PR #368](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/368)).
- Updated KnownLimitations.md to reflect that Amazon RDS Blue/Green Deployments are not supported. See [Amazon RDS Blue/Green Deployments](./docs/README.md#amazon-rds-bluegreen-deployments).

## [1.0.1] - 2023-01-30
### :magic_wand: Added
- [Read / Write Splitting and Load Balancing (Experimental)](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md). Ongoing changes are being implemented to mirror behaviour of the community MySQL JDBC driver. We do not recommend using this in production until an official release.
- The Aurora Stale DNS Plugin to prevent the user application from incorrectly opening a new connection to an old writer node when DNS records have not yet updated after a recent failover event. For more details, see [Aurora Stale DNS Plugin](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/UsingTheJdbcDriver.md#:~:text=Aurora%20Stale%20DNS%20Plugin).
- FailoverSQLException classes for easier error handling. See [Read-Write Splitting Postgres Example](./examples/AWSDriverExample/src/main/java/software/amazon/ReadWriteSplittingPostgresExample.java).
- OSGi compatibility ([PR #270](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/270)).
- AwsCredentialsManager to customize credentials providers used in `IamAuthenticationPlugin` and `AwsSecretsManagerPlugin`. For more information, see [AWS Credentials Configuration](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/custom-configuration/AwsCredentialsConfiguration.md).

### :bug: Fixed
- `DataSourceConnectionProvider` no longer removes user/password properties on connect ([Issue #288](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/288) and [Issue #305](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/305)).
- Runtime exceptions thrown as reported in [issue #284](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/284).
- Incorrect log message in `PluginServiceImpl#setAvailability` that says host alias not found instead of empty hosts change list.
- FailoverTimeoutMS not being obeyed during failover, causing failover to take twice as long ([PR #244](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/244)).
- Reader failover sometimes reconnect to writer instances as reported by [Issue #223](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/223). Applications can now set the `failoverStrictReader` parameter to only allow failover to reader nodes during the reader failover process. See more details [here](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md#failover-parameters).
- AWS Secrets Manager Plugin leaking PoolingHttpClientConnectionManager ([PR #321](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/321)).
- Internal `inTransaction` flag not being updated when `autocommit` status changes ([PR #282](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/282)).
- Incorrect wrapper version returned from `getDriverVersion` calls ([PR #319](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/319)).
- Incorrect `setReadOnly` behaviour when the method is called on a closed connection ([Issue #311](https://github.com/aws/aws-advanced-jdbc-wrapper/issues/311)).
- `isCurrentHostWriter` incorrectly return false during writer failover ([PR #323](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/323)).

### :crab: Changed
- Use default connection check intervals/timeouts in the EFM plugin when a user-supplied setting is not available ([PR #274](https://github.com/aws/aws-advanced-jdbc-wrapper/pull/274)).
- Thread-safety improvements within in the EFM plugin ([PR #332](https://github.com/aws/aws-mysql-jdbc/pull/332)).

## [1.0.0] - 2022-10-06
The Amazon Web Services (AWS) Advanced JDBC Driver allows an application to take advantage of the features of clustered Aurora databases.

### :magic_wand: Added
- Support for PostgreSQL
- The [Failover Connection Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheFailoverPlugin.md)
- The [Host Monitoring Connection Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheHostMonitoringPlugin.md)
- The [AWS IAM Authentication Connection Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)
- The [AWS Secrets Manager Connection Plugin](./docs/using-the-jdbc-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md)

[4.8.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.7.0...4.8.0
[4.7.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.6.0...4.7.0
[4.6.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.5.0...4.6.0
[4.5.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.4.0...4.5.0
[4.4.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.3.0...4.4.0
[4.3.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.2.0...4.3.0
[4.2.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.1.0...4.2.0
[4.1.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.0.1...4.1.0
[4.0.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/4.0.0...4.0.1
[4.0.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/3.3.0...4.0.0
[3.3.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/3.2.0...3.3.0
[3.2.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/3.1.0...3.2.0
[3.1.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/3.0.0...3.1.0
[3.0.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.8...3.0.0
[2.6.8]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.7...2.6.8
[2.6.7]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.6...2.6.7
[2.6.6]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.5...2.6.6
[2.6.5]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.4...2.6.5
[2.6.4]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.3...2.6.4
[2.6.3]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.2...2.6.3
[2.6.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.1...2.6.2
[2.6.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.6.0...2.6.1
[2.6.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.6...2.6.0
[2.5.6]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.5...2.5.6
[2.5.5]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.4...2.5.5
[2.5.4]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.3...2.5.4
[2.5.3]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.2...2.5.3
[2.5.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.1...2.5.2
[2.5.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.5.0...2.5.1
[2.5.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.4.0...2.5.0
[2.4.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.9...2.4.0
[2.3.9]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.8...2.3.9
[2.3.8]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.7...2.3.8
[2.3.7]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.6...2.3.7
[2.3.6]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.5...2.3.6
[2.3.5]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.4...2.3.5
[2.3.4]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.3...2.3.4
[2.3.3]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.2...2.3.3
[2.3.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.1...2.3.2
[2.3.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.3.0...2.3.1
[2.3.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.5...2.3.0
[2.2.5]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.4...2.2.5
[2.2.4]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.3...2.2.4
[2.2.3]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.2...2.2.3
[2.2.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.1...2.2.2
[2.2.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.2.0...2.2.1
[2.2.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.1.2...2.2.0
[2.1.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.1.1...2.1.2
[2.1.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.1.0...2.1.1
[2.1.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/2.0.0...2.1.0
[2.0.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/1.0.2...2.0.0
[1.0.2]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/1.0.1...1.0.2
[1.0.1]: https://github.com/aws/aws-advanced-jdbc-wrapper/compare/1.0.0...1.0.1
[1.0.0]: https://github.com/aws/aws-advanced-jdbc-wrapper/releases/tag/1.0.0
