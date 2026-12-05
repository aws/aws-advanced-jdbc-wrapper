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

package software.amazon.jdbc.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.hostlistprovider.HostListProvider;

class HostIdCacheServiceImplTest {

  private AutoCloseable closeable;

  @Mock private Connection connection;
  @Mock private PluginService pluginService;
  @Mock private Dialect dialect;
  @Mock private HostListProvider hostListProvider;

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
  }

  @AfterEach
  void cleanUp() throws Exception {
    closeable.close();
  }

  @Test
  void topologyTimeoutUsesTimeoutSqlState() throws SQLException, TimeoutException {
    final HostSpec connectionHostSpec =
        new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
            .host("sql-exception-contract-host")
            .build();
    when(pluginService.getDialect()).thenReturn(dialect);
    when(dialect.getHostId(connection)).thenReturn(Pair.create("instance-1", "instance-1"));
    when(pluginService.getAllHosts()).thenReturn(null);
    when(pluginService.getHostListProvider()).thenReturn(hostListProvider);
    final TimeoutException cause = new TimeoutException("topology refresh timed out");
    when(hostListProvider.forceRefresh()).thenThrow(cause);

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> new HostIdCacheServiceImpl()
            .getCachedHostSpec(connection, connectionHostSpec, pluginService));

    assertEquals("HYT00", exception.getSQLState());
    assertSame(cause, exception.getCause());
  }
}
