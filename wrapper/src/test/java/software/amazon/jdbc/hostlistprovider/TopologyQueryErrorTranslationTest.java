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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.util.Collections;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.dialect.GlobalAuroraTopologyDialect;
import software.amazon.jdbc.dialect.TopologyDialect;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.util.Messages;

/**
 * TopologyUtils throws an error of the topology query as {@link TopologyUnavailableSQLException} when the dialect says
 * the server lacks what the query reads. Callers see the same message and SQLState either way. Which states a dialect
 * names is checked in TopologyQueryUnsupportedTest.
 */
class TopologyQueryErrorTranslationTest {

  private static final String TOPOLOGY_QUERY = "SELECT topology";
  private static final SQLException MYSQL_UNKNOWN_TABLE =
      new SQLSyntaxErrorException("Unknown table 'REPLICA_HOST_STATUS' in information_schema", "42S02", 1109);
  private static final SQLException PG_UNDEFINED_FUNCTION =
      new SQLException("function pg_catalog.aurora_replica_status() does not exist", "42883");
  private static final SQLException PG_PERMISSION_DENIED = new SQLException("permission denied", "42501");

  private final HostSpecBuilder hostSpecBuilder = new HostSpecBuilder(new SimpleHostAvailabilityStrategy());
  private final HostSpec host = hostSpecBuilder.host("db").build();
  private Connection conn;
  private Statement stmt;

  @BeforeEach
  void setUp() throws SQLException {
    conn = mock(Connection.class);
    stmt = mock(Statement.class);
    when(conn.createStatement()).thenReturn(stmt);
  }

  @Test
  void unsupportedSyntaxErrorIsStillShownAsGeneralErrorAndKeepsTheServerState() throws SQLException {
    final TopologyDialect dialect = dialectThatSaysUnsupported(MYSQL_UNKNOWN_TABLE, true);
    when(stmt.executeQuery(TOPOLOGY_QUERY)).thenThrow(MYSQL_UNKNOWN_TABLE);

    final SQLException thrown = queryForTopology(new AuroraTopologyUtils(dialect, hostSpecBuilder));

    final TopologyUnavailableSQLException unavailable = assertInstanceOf(TopologyUnavailableSQLException.class, thrown);
    assertEquals("HY000", unavailable.getSQLState());
    assertEquals(0, unavailable.getErrorCode());
    assertEquals(Messages.get("TopologyUtils.invalidQuery", new Object[] {MYSQL_UNKNOWN_TABLE.getMessage()}),
        unavailable.getMessage());
    assertSame(MYSQL_UNKNOWN_TABLE, unavailable.getCause());
    assertEquals("42S02", unavailable.getServerSqlState());
  }

  @Test
  void unsupportedOtherErrorIsShownAsTheServerReturnedIt() throws SQLException {
    final TopologyDialect dialect = dialectThatSaysUnsupported(PG_UNDEFINED_FUNCTION, true);
    when(stmt.executeQuery(TOPOLOGY_QUERY)).thenThrow(PG_UNDEFINED_FUNCTION);

    final SQLException thrown = queryForTopology(new AuroraTopologyUtils(dialect, hostSpecBuilder));

    final TopologyUnavailableSQLException unavailable = assertInstanceOf(TopologyUnavailableSQLException.class, thrown);
    assertEquals("42883", unavailable.getSQLState());
    assertEquals(PG_UNDEFINED_FUNCTION.getMessage(), unavailable.getMessage());
    assertSame(PG_UNDEFINED_FUNCTION, unavailable.getCause());
    assertEquals("42883", unavailable.getServerSqlState());
  }

  @Test
  void otherSyntaxErrorIsStillWrappedAsGeneralError() throws SQLException {
    final TopologyDialect dialect = dialectThatSaysUnsupported(MYSQL_UNKNOWN_TABLE, false);
    when(stmt.executeQuery(TOPOLOGY_QUERY)).thenThrow(MYSQL_UNKNOWN_TABLE);

    final SQLException thrown = queryForTopology(new AuroraTopologyUtils(dialect, hostSpecBuilder));

    assertEquals("HY000", thrown.getSQLState());
    assertSame(MYSQL_UNKNOWN_TABLE, thrown.getCause());
  }

  @Test
  void otherErrorIsThrownAsIs() throws SQLException {
    final TopologyDialect dialect = dialectThatSaysUnsupported(PG_PERMISSION_DENIED, false);
    when(stmt.executeQuery(TOPOLOGY_QUERY)).thenThrow(PG_PERMISSION_DENIED);

    final SQLException thrown = queryForTopology(new AuroraTopologyUtils(dialect, hostSpecBuilder));

    assertSame(PG_PERMISSION_DENIED, thrown);
  }

  @Test
  void globalAuroraQueryIsTranslatedTheSameWay() throws SQLException {
    // GlobalAuroraTopologyUtils runs its own topology query, so it has its own catch.
    final GlobalAuroraTopologyDialect dialect = mock(GlobalAuroraTopologyDialect.class);
    when(dialect.getTopologyQuery()).thenReturn(TOPOLOGY_QUERY);
    when(dialect.isTopologyQueryUnsupported(MYSQL_UNKNOWN_TABLE)).thenReturn(true);
    when(stmt.executeQuery(TOPOLOGY_QUERY)).thenThrow(MYSQL_UNKNOWN_TABLE);
    final GlobalAuroraTopologyUtils utils = new GlobalAuroraTopologyUtils(dialect, hostSpecBuilder);

    final SQLException thrown =
        assertThrows(SQLException.class, () -> utils.queryForTopology(conn, host, Collections.emptyMap()));

    assertInstanceOf(TopologyUnavailableSQLException.class, thrown);
  }

  private static TopologyDialect dialectThatSaysUnsupported(final SQLException error, final boolean unsupported) {
    final TopologyDialect dialect = mock(TopologyDialect.class);
    when(dialect.getTopologyQuery()).thenReturn(TOPOLOGY_QUERY);
    when(dialect.isTopologyQueryUnsupported(error)).thenReturn(unsupported);
    return dialect;
  }

  private SQLException queryForTopology(final TopologyUtils utils) {
    return assertThrows(SQLException.class, () -> utils.queryForTopology(conn, host, host));
  }
}
