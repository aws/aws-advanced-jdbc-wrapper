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
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.util.ConnectionUrlParser;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

public class ConnectionStringHostListProvider implements StaticHostListProvider {

  private static final Logger LOGGER = Logger.getLogger(ConnectionStringHostListProvider.class.getName());

  final List<HostSpec> hostList = new ArrayList<>();
  private boolean isInitialized = false;
  private final boolean isSingleWriterConnectionString;
  private final ConnectionUrlParser connectionUrlParser;
  private final String initialUrl;
  private final HostListProviderService hostListProviderService;

  public static final AwsWrapperProperty SINGLE_WRITER_CONNECTION_STRING =
      new AwsWrapperProperty(
          "singleWriterConnectionString",
          "false",
          "Set to true if you are providing a connection string with multiple comma-delimited hosts and your "
              + "cluster has only one writer. The writer must be the first host in the connection string");

  static {
    PropertyDefinition.registerPluginProperties(ConnectionStringHostListProvider.class);
  }

  public ConnectionStringHostListProvider(
      final @NonNull Properties properties,
      final String initialUrl,
      final @NonNull HostListProviderService hostListProviderService) {
    this(properties, initialUrl, hostListProviderService, new ConnectionUrlParser());
  }

  ConnectionStringHostListProvider(
      final @NonNull Properties properties,
      final String initialUrl,
      final @NonNull HostListProviderService hostListProviderService,
      final @NonNull ConnectionUrlParser connectionUrlParser) {

    this.isSingleWriterConnectionString = SINGLE_WRITER_CONNECTION_STRING.getBoolean(properties);
    this.initialUrl = initialUrl;
    this.connectionUrlParser = connectionUrlParser;
    this.hostListProviderService = hostListProviderService;
  }

  private void init() throws SQLException {
    if (this.isInitialized) {
      return;
    }
    this.hostList.addAll(
        this.connectionUrlParser.getHostsFromConnectionUrl(this.initialUrl, this.isSingleWriterConnectionString,
            this.hostListProviderService::getHostSpecBuilder));
    if (this.hostList.isEmpty()) {
      throw SqlExceptionFactory.create(
          SqlState.INVALID_ATTRIBUTE_VALUE,
          Messages.get(
              "ConnectionStringHostListProvider.parsedListEmpty",
              new Object[] {ConnectionUrlParser.maskUrlPassword(this.initialUrl)}));
    }

    this.hostListProviderService.setInitialConnectionHostSpec(this.hostList.get(0));
    this.isInitialized = true;
  }

  @Override
  public List<HostSpec> getCurrentTopology(Connection conn, HostSpec initialHostSpec) throws SQLException {
    init();
    return Collections.unmodifiableList(hostList);
  }

  @Override
  public List<HostSpec> refresh() throws SQLException {
    init();
    return Collections.unmodifiableList(hostList);
  }

  @Override
  public List<HostSpec> forceRefresh() throws SQLException {
    init();
    return Collections.unmodifiableList(hostList);
  }

  @Override
  public List<HostSpec> forceRefresh(boolean verifyTopology, long timeoutMs)
      throws SQLException, TimeoutException {
    init();
    return this.forceRefresh();
  }

  /**
   * {@inheritDoc}
   *
   * <p>The entry is replaced rather than mutated, because {@link HostSpec} holds its role
   * immutably. The replacement is done in place in the backing list, so the lists previously handed
   * out by {@link #refresh()} (which are unmodifiable views of it) report the new role as well.
   */
  @Override
  public boolean updateHostRole(final String hostAndPort, final HostRole role) throws SQLException {
    init();
    for (int i = 0; i < this.hostList.size(); i++) {
      final HostSpec host = this.hostList.get(i);
      if (!hostAndPort.equalsIgnoreCase(host.getHostAndPort())) {
        continue;
      }
      if (role.equals(host.getRole())) {
        return false;
      }
      final HostRole previousRole = host.getRole();
      // ArrayList.set does not change the list's structure, so the unmodifiable views already
      // handed out stay safe to iterate.
      this.hostList.set(i, new HostSpec(host, role));
      LOGGER.finest(() -> Messages.get("ConnectionStringHostListProvider.hostRoleUpdated",
          new Object[] {hostAndPort, previousRole, role}));
      return true;
    }
    return false;
  }

  @Override
  public String getClusterId() throws UnsupportedOperationException {
    return "<none>";
  }

  @Override
  public void stopMonitor() {
    // do nothing since this provider doesn't implement active monitoring
  }
}
