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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.util.Collections;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.dialect.GlobalAuroraTopologyDialect;
import software.amazon.jdbc.util.Messages;

class GlobalAuroraTopologyUtilsTest {

  @Mock GlobalAuroraTopologyDialect dialect;
  @Mock HostSpecBuilder hostSpecBuilder;
  @Mock Connection connection;
  @Mock Statement statement;
  @Mock HostSpec initialHostSpec;

  private AutoCloseable closeable;

  @BeforeEach
  void init() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
    when(connection.getNetworkTimeout()).thenReturn(1);
    when(connection.createStatement()).thenReturn(statement);
    when(dialect.getTopologyQuery()).thenReturn("topology query");
  }

  @AfterEach
  void cleanUp() throws Exception {
    closeable.close();
  }

  @Test
  void queryForTopology_includesSyntaxErrorMessageAndCause() throws SQLException {
    final String syntaxErrorMessage = "invalid topology syntax";
    final SQLSyntaxErrorException syntaxError = new SQLSyntaxErrorException(syntaxErrorMessage);
    when(statement.executeQuery(anyString())).thenThrow(syntaxError);
    final GlobalAuroraTopologyUtils topologyUtils =
        new GlobalAuroraTopologyUtils(dialect, hostSpecBuilder);

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> topologyUtils.queryForTopology(connection, initialHostSpec, Collections.emptyMap()));

    assertEquals("HY000", exception.getSQLState());
    assertEquals(
        Messages.get("TopologyUtils.invalidQuery", new Object[] {syntaxErrorMessage}),
        exception.getMessage());
    assertSame(syntaxError, exception.getCause());
  }
}
