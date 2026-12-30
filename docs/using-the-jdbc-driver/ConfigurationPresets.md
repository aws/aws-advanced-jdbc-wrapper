# Configuration Presets

## What is a Configuration Preset?

A Configuration Preset is a [configuration profile](./UsingTheJdbcDriver.md#configuration-profiles) that has already been set up by the AWS Advanced JDBC Wrapper team. Preset configuration profiles are optimized, profiled, verified and can be used right away. If the existing presets do not cover an exact use case, users can also create their own configuration profiles based on the built-in presets.

## Availability
The feature is available since version 2.3.1.

## Using Configuration Presets

The Configuration Preset name should be specified with the [`wrapperProfileName`](../../README.md#properties) parameter.

```java
properties.setProperty("wrapperProfileName", "A2");
```

Users can create their own custom configuration profiles based on built-in configuration presets. 

Users can not delete built-in configuration presets.

```java
// Create a new configuration profile "myNewProfile" based on "A2" configuration preset
ConfigurationProfileBuilder.get().from("A2")
    .withName("myNewProfile")
    .withDialect(new CustomDatabaseDialect())
.buildAndSet();

properties.setProperty("wrapperProfileName", "myNewProfile");
```

## Existing Configuration Presets

Configuration Presets are optimized for 3 main user scenarios. They are:
- **No connection pool** preset family: `A`, `B`, `C`
- AWS Advanced JDBC Wrapper **Internal connection pool** preset family: `D`, `E`, `F`
- **External connection pool** preset family: `G`, `H`, `I`

Some preset names may include a number, like `A0`, `A1`, `A2`, `D0`, `D1`, etc. Usually, the number represent sensitivity or timing variations for the same preset. For example, `A0` is optimized for normal network outage sensitivity and normal response time, while `A1` is less sensitive. Please take into account that more aggressive presets tend to cause more false positive failure detections. More details can be found in this file: [ConfigurationProfilePresetCodes.java](./../../wrapper/src/main/java/software/amazon/jdbc/profile/ConfigurationProfilePresetCodes.java) 

Configuration presets starting with the `SF_` prefix are optimized for Spring Framework/Boot applications. These presets correspond to the same presets with no such prefix, but have the [Read/Write Splitting Plugin](./using-plugins/UsingTheReadWriteSplittingPlugin.md) disabled. For instance, the preset `SF_D0` is the Spring Framework optimized version of the `D0` preset. More details are available at [Read/Write Splitting Plugin Example](./using-plugins/UsingTheReadWriteSplittingPlugin.md#example). Since the `SF_` presets are functionally equivalent to their corresponding generic presets, more information on each `SF_` preset can be found in the table below, in the column for the corresponding generic preset.

Choosing the right configuration preset for your application can be a challenging task. Many presets could potentially fit the needs of your application. Various user application requirements and goals are presented in the following table and organized to help you identify the most suitable presets for your application.

PDF version of the following table can be found [here](./../files/configuration-profile-presets.pdf).

Presets `A`, `B` and `C` use no connection pool, `D`, `E` and `F` use the internal connection pool, and `G`, `H` and `I` expect an external connection pool.

| Goal or condition | A | B | C | D | E | F | G | H | I |
| --- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| **Simple setup** | | | | | | | | | |
| "Hello World" application |  |  | ✓ |  |  | ✓ |  |  |  |
| **Database load** | | | | | | | | | |
| Infrequent database access | ✓ | ✓ | ✓ |  |  |  |  |  |  |
| Constant high load, with possible daily peaks and dips |  |  |  | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| **Processing options** | | | | | | | | | |
| Light scheduled tasks | ✓ | ✓ | ✓ |  |  |  |  |  |  |
| Light scheduled tasks that generate aggregated reports |  | ✓ | ✓ |  |  |  |  |  |  |
| Single-threaded data transformation processes | ✓ | ✓ | ✓ |  |  |  |  |  |  |
| Multithreaded task processing |  |  |  | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| **Database access** | | | | | | | | | |
| Write access to the database | ✓ |  |  | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Read-only access to the database | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |  | ✓ | ✓ |
| Mostly read-only access to the database | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |  | ✓ | ✓ |
| **Connection URL** | | | | | | | | | |
| Writer cluster endpoint | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Reader cluster endpoint | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |  | ✓ | ✓ |
| Instance endpoint or IP address | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |  |  |  |
| **Load balancing** | | | | | | | | | |
| Split load between write and read operations |  |  |  | ✓ | ✓ | ✓ |  |  |  |
| Load balancing across replicas |  |  |  | ✓ | ✓ | ✓ |  |  |  |
| Several load balancing strategies for read-only connections |  |  |  | ✓ | ✓ | ✓ |  |  |  |
| A single connection for both reads and writes |  |  |  | ✓ | ✓ | ✓ |  |  |  |
| **DB cluster failover** | | | | | | | | | |
| Fast cluster failover handled by the wrapper |  |  |  | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| The application implements a simple retry strategy for cluster failover and network outages | ✓ | ✓ | ✓ |  |  |  |  |  |  |
| **Query types** | | | | | | | | | |
| Fast, predictable SQL with small variation in execution time (milliseconds to seconds, 0 to 5 seconds total) | ✓ |  |  | ✓ |  |  | ✓ |  |  |
| Long-running, less predictable SQL with large variation in execution time (seconds to hours) |  | ✓ | ✓ |  | ✓ | ✓ |  | ✓ | ✓ |
| **Error handling strategy** | | | | | | | | | |
| The application redoes the entire business transaction by dropping the connection and opening a new one | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| The application recovers from connection errors and continues with the same connection |  |  |  | ✓ | ✓ | ✓ |  |  |  |
| **Runtime environment** | | | | | | | | | |
| `tcpKeepAlive` is hard to configure (Windows, light cloud pods, firewalls that block keepalive packets) | ✓ |  | ✓ | ✓ |  | ✓ | ✓ |  | ✓ |
| `tcpKeepAlive` is easy to configure, as on Linux | ✓ | ✓ |  | ✓ | ✓ |  | ✓ | ✓ |  |
| **Required manual configuration** | | | | | | | | | |
| Configure the runtime environment's `tcpKeepAlive` settings; the wrapper can only turn `tcpKeepAlive` on or off |  | ✓ |  |  | ✓ |  |  | ✓ |  |
| Configure the connection pool in the application |  |  |  |  |  |  | ✓ | ✓ | ✓ |
