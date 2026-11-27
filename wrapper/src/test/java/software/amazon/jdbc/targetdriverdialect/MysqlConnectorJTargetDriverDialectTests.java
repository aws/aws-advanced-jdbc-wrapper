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

package software.amazon.jdbc.targetdriverdialect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.states.AuthorizationSessionState;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect.AuthorizationStateImpact;

public class MysqlConnectorJTargetDriverDialectTests {
  @Mock private PreparedStatement mockStatement;
  @Mock private Connection mockConnection;
  @Mock private Statement mockJdbcStatement;
  @Mock private Statement mockFallbackJdbcStatement;
  @Mock private ResultSet mockResultSet;
  private final MysqlConnectorJTargetDriverDialect dialect = new MysqlConnectorJTargetDriverDialect();
  private AutoCloseable closeable;

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
  }

  @AfterEach
  void cleanUp() throws Exception {
    closeable.close();
  }

  @Test
  void testGetQueryFromPreparedStatement() {
    when(mockStatement.toString()).thenReturn("com.mysql.cj.jdbc.ClientPreparedStatement: select * from T where A=1")
      .thenReturn("com.mysql.cj.jdbc.ClientPreparedStatement: /* CACHE_PARAM(ttl=50s) */ select book0_.id as id1, "
          + "book0_.title as title2 from Book book0_ where book0_.id=1 ")
      .thenReturn("not a proper response")
      .thenReturn(null);
    assertEquals(" select * from T where A=1", dialect.getSQLQueryString(mockStatement));
    assertEquals(" /* CACHE_PARAM(ttl=50s) */ select book0_.id as id1, book0_.title as title2 from "
        + "Book book0_ where book0_.id=1 ", dialect.getSQLQueryString(mockStatement));
    assertNull(dialect.getSQLQueryString(mockStatement));
    assertNull(dialect.getSQLQueryString(mockStatement));
  }

  @Test
  void testGetStatementTextFromPreparedStatement() {
    when(mockStatement.toString())
        .thenReturn("com.mysql.cj.jdbc.ClientPreparedStatement: SET ROLE tenant_b")
        .thenReturn("com.mysql.cj.jdbc.ServerPreparedStatement[3]: USE tenant_b")
        .thenReturn("not a proper response")
        .thenReturn(null);
    assertEquals("SET ROLE tenant_b", dialect.getSQLStatementText(mockStatement));
    assertEquals("USE tenant_b", dialect.getSQLStatementText(mockStatement));
    assertNull(dialect.getSQLStatementText(mockStatement));
    assertNull(dialect.getSQLStatementText(mockStatement));
  }

  @Test
  void tracksAuthorizationStateChangesFromServerPreparedStatements() {
    when(mockStatement.toString())
        .thenReturn("com.mysql.cj.jdbc.ServerPreparedStatement[3]: USE tenant_b");
    assertEquals(
        AuthorizationStateImpact.TRACKED,
        dialect.getAuthorizationStateImpact(dialect.getSQLStatementText(mockStatement)));
  }

  @Test
  void readsAuthorizationSessionState() throws SQLException {
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString())).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getString(1)).thenReturn("application_user@client.example");
    when(mockResultSet.getString(2)).thenReturn("application_user@%");
    when(mockResultSet.getString(3)).thenReturn("`tenant_a`@`%`");
    when(mockResultSet.getString(4)).thenReturn("orders");

    assertEquals(Optional.of(new AuthorizationSessionState(
        "application_user@client.example",
        "application_user@%",
        "",
        "",
        "`tenant_a`@`%`",
        "orders")), dialect.readAuthorizationSessionState(mockConnection));
  }

  @Test
  void readsAuthorizationSessionStateWithoutRolesOnOlderMysql() throws SQLException {
    when(mockConnection.createStatement())
        .thenReturn(mockJdbcStatement, mockFallbackJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString()))
        .thenThrow(new SQLException("CURRENT_ROLE is unavailable", "42000", 1305));
    when(mockFallbackJdbcStatement.executeQuery(anyString())).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getString(1)).thenReturn("application_user@client.example");
    when(mockResultSet.getString(2)).thenReturn("application_user@%");
    when(mockResultSet.getString(3)).thenReturn("orders");

    assertEquals(Optional.of(new AuthorizationSessionState(
        "application_user@client.example",
        "application_user@%",
        "",
        "",
        "",
        "orders")), dialect.readAuthorizationSessionState(mockConnection));
  }

  @Test
  void doesNotOmitRolesForOtherAuthorizationStateQueryFailures() throws SQLException {
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString()))
        .thenThrow(new SQLException("connection unavailable", "08006", 2013));

    assertThrows(SQLException.class, () -> dialect.readAuthorizationSessionState(mockConnection));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SET ROLE tenant_a",
      "SET ROLE DEFAULT",
      "USE tenant_a",
      "RESET CONNECTION",
      "SELECT 1; /* tenant switch */ USE tenant_b",
      "SET ROLE 'tenant_a'@'%'",
      "SET SESSION AUTHORIZATION 'tenant_b'@'%'",
      "set session authorization `tenant_b`@`localhost`",
      "SET  SESSION\n AUTHORIZATION 'tenant_b'@'%'",
      "SELECT 1; SET SESSION AUTHORIZATION 'tenant_b'@'%'",
      "SET STATEMENT max_statement_time=10 FOR SET SESSION AUTHORIZATION 'tenant_b'@'%'",
      "SET STATEMENT max_statement_time=10 FOR SET ROLE tenant_b",
      "set statement sql_mode='' for use tenant_b",
      "SET STATEMENT sql_mode='NO_ZERO_DATE', max_statement_time=10\nFOR RESET CONNECTION",
      "SET STATEMENT sql_mode=';' FOR USE tenant_b"
  })
  void detectsTrackedAuthorizationStateChanges(final String sql) {
    assertEquals(AuthorizationStateImpact.TRACKED, dialect.getAuthorizationStateImpact(sql));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "CALL switch_tenant()",
      "DO @tenant_id := 'tenant_a'",
      "SET @tenant_id = 'tenant_a'",
      "EXECUTE tenant_stmt",
      "/*! USE tenant_b */",
      "/*M! SET ROLE tenant_b */",
      "CREATE TEMPORARY TABLE tenant_orders (id bigint)",
      "CREATE TEMPORARY TABLE tenant_orders SELECT * FROM orders",
      "CREATE OR REPLACE TEMPORARY TABLE tenant_orders (id bigint)",
      "handler orders READ FIRST",
      "SELECT @tenant_id := 'tenant_a'",
      "SELECT * FROM orders WHERE tenant_id = @tenant_id",
      "SELECT * FROM orders WHERE tenant_id=@`tenant id`",
      "SET@tenant_id='tenant_a'",
      "SELECT@tenant_id",
      "SELECT * FROM orders WHERE 'a'='a'OR@tenant_id='x'",
      // An unquoted account name cannot be distinguished from a variable reference.
      "SET ROLE tenant_a@localhost",
      "SET SESSION AUTHORIZATION tenant_b@localhost",
      "SET STATEMENT max_statement_time=10 FOR CALL switch_tenant()",
      "SET STATEMENT max_statement_time=10 FOR EXECUTE tenant_stmt",
      "SET STATEMENT max_statement_time=10 FOR CREATE TEMPORARY TABLE tenant_orders (id bigint)",
      "/*M! SET SESSION AUTHORIZATION 'tenant_b'@'%' */"
  })
  void detectsUntrackedAuthorizationStateChanges(final String sql) {
    assertEquals(AuthorizationStateImpact.UNTRACKED, dialect.getAuthorizationStateImpact(sql));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT LAST_INSERT_ID()",
      "SELECT found_rows()",
      "SELECT ROW_COUNT ()",
      "SELECT @@session.sql_mode",
      "SHOW SESSION VARIABLES",
      "SET STATEMENT max_statement_time=10 FOR SHOW GRANTS"
  })
  void detectsQueriesThatDependOnUntrackedSessionState(final String sql) {
    assertEquals(AuthorizationStateImpact.UNCACHEABLE, dialect.getAuthorizationStateImpact(sql));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT 1",
      "SET DEFAULT ROLE tenant_a TO application_user",
      "PREPARE tenant_stmt FROM 'USE tenant_a'",
      "DEALLOCATE PREPARE tenant_stmt",
      "SELECT 'SET ROLE tenant_a'",
      "SELECT 'SET SESSION AUTHORIZATION tenant_b'",
      "SET STATEMENT max_statement_time=10 FOR SELECT * FROM orders",
      "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
      "SET STATEMENT max_statement_time=10 FOR SELECT * FROM orders FOR UPDATE",
      "SELECT * FROM orders FOR UPDATE",
      "SELECT * FROM notes WHERE body = 'ready for use'",
      "SELECT * FROM notes WHERE body = 'waiting for call back'",
      "SELECT 1 /* USE tenant_a */",
      "SELECT * FROM users WHERE email = 'tenant@example.com'",
      "SELECT `tenant@id` FROM orders",
      "SELECT last_insert_id_column FROM orders"
  })
  void ignoresStatementsThatDoNotChangeAuthorizationSessionState(final String sql) {
    assertEquals(AuthorizationStateImpact.NONE, dialect.getAuthorizationStateImpact(sql));
  }

  @Test
  void classifiesRepeatedSetStatementPrefixesInLinearTime() {
    final StringBuilder builder = new StringBuilder();
    for (int i = 0; i < 14000; i++) {
      builder.append(";SET STATEMENT FOR ");
    }
    final String sql = builder.toString();
    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> assertEquals(AuthorizationStateImpact.NONE, dialect.getAuthorizationStateImpact(sql)));
  }

  /**
   * A connection with no network timeout gets a bounded one for the ping and has it restored
   * afterwards; the ping statement itself also gets a query timeout.
   */
  @Test
  void testPingBoundsAnUnboundedConnectionAndRestoresIt() throws SQLException {
    when(mockConnection.getNetworkTimeout()).thenReturn(0);
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString())).thenReturn(mockResultSet);

    assertTrue(dialect.ping(mockConnection));

    final InOrder inOrder = inOrder(mockConnection, mockJdbcStatement);
    inOrder.verify(mockConnection).setNetworkTimeout(any(), eq(MysqlConnectorJTargetDriverDialect.PING_TIMEOUT_MS));
    inOrder.verify(mockJdbcStatement).setQueryTimeout(MysqlConnectorJTargetDriverDialect.PING_TIMEOUT_SEC);
    inOrder.verify(mockJdbcStatement).executeQuery("/* ping */ SELECT 1");
    inOrder.verify(mockConnection).setNetworkTimeout(any(), eq(0));
  }

  @Test
  void testPingKeepsAnExistingNetworkTimeout() throws SQLException {
    when(mockConnection.getNetworkTimeout()).thenReturn(3000);
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString())).thenReturn(mockResultSet);

    assertTrue(dialect.ping(mockConnection));

    verify(mockConnection, never()).setNetworkTimeout(any(), anyInt());
    verify(mockJdbcStatement).setQueryTimeout(MysqlConnectorJTargetDriverDialect.PING_TIMEOUT_SEC);
  }

  @Test
  void testPingRestoresTheNetworkTimeoutWhenTheQueryFails() throws SQLException {
    when(mockConnection.getNetworkTimeout()).thenReturn(0);
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString())).thenThrow(new SQLException("timed out"));

    assertFalse(dialect.ping(mockConnection));

    verify(mockConnection).setNetworkTimeout(any(), eq(0));
  }
  }
}
