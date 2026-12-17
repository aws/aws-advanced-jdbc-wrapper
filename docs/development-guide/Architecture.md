# Architecture

![The application opens a connection through DriverManager or AwsWrapperDataSource. Every JDBC call goes through the connection plugin manager to the plugins, which share state through the plugin service and its host list provider](../images/architecture.svg#gh-light-mode-only)
![The application opens a connection through DriverManager or AwsWrapperDataSource. Every JDBC call goes through the connection plugin manager to the plugins, which share state through the plugin service and its host list provider](../images/architecture-dark.svg#gh-dark-mode-only)

The AWS Advanced JDBC Wrapper contains 5 main components:

1. The wrapper classes
2. The [connection plugin manager](./PluginManager.md)
3. The [loadable and extensible plugins](./LoadablePlugins.md)
4. The [plugin service](./PluginService.md)
5. The host list providers

The wrapper classes ensures all JDBC method calls are redirected to be handled by the connection plugin manager.

The connection plugin manager handles all the loaded or registered plugins and sends the JDBC method call to be executed by all plugins [**subscribed**](./LoadablePlugins.md#subscribed-methods) to that method.

During execution, plugins may utilize the plugin service to help its execution by retrieving or updating:

- the current connection
- the hosts information or topology of the database

> **NOTES**:
>
> - Each JDBC Connection object has its own instances of:
>   - plugin manager
>   - plugin service
>   - loaded plugin classes
> - Multiple JDBC Connection objects opened to the same database server will have separate sets of instances mentioned above.
> - All plugins share the same instance of plugin service and the same instance of host list provider.
