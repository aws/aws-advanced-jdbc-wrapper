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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class SqlMethodAnalyzerTest {
  private static final String EXECUTE_METHOD = "execute";
  private static final String EMPTY_SQL = "";

  @Mock Connection conn;


  private final SqlMethodAnalyzer sqlMethodAnalyzer = new SqlMethodAnalyzer();
  private AutoCloseable closeable;

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
  }

  @AfterEach
  void tearDown() throws Exception {
    closeable.close();
  }

  @ParameterizedTest
  @MethodSource("openTransactionQueries")
  void testOpenTransaction(final String methodName, final String sql, final boolean autocommit,
      final boolean expected)
      throws SQLException {
    final Object[] args;
    if (sql != null) {
      args = new Object[] {sql};
    } else {
      args = new Object[] {};
    }

    when(conn.getAutoCommit()).thenReturn(autocommit);
    final boolean actual = sqlMethodAnalyzer.doesOpenTransaction(conn, methodName, args);
    assertEquals(expected, actual);
  }

  @Test
  void testOpenTransactionWithEmptySqlDoesNotThrow() {
    assertDoesNotThrow(() -> sqlMethodAnalyzer.doesOpenTransaction(conn, EXECUTE_METHOD, new String[]{EMPTY_SQL}));
  }

  @Test
  void preparedStatementWithoutSqlArgumentsStartsTransactionInManualCommitMode() throws SQLException {
    final SqlMethodAnalyzer graceAnalyzer = new SqlMethodAnalyzer(true);
    assertFalse(sqlMethodAnalyzer.doesOpenTransaction(conn, "PreparedStatement.executeQuery", null));
    when(conn.getAutoCommit()).thenReturn(false);
    assertTrue(graceAnalyzer.doesOpenTransaction(conn, "PreparedStatement.executeQuery", null));
    assertTrue(graceAnalyzer.doesOpenTransaction(conn, "PreparedStatement.executeBatch", new Object[] {}));
    assertFalse(graceAnalyzer.doesOpenTransaction(conn, "Statement.execute", null));
    when(conn.getAutoCommit()).thenReturn(true);
    assertFalse(graceAnalyzer.doesOpenTransaction(conn, "PreparedStatement.executeQuery", null));
  }

  @ParameterizedTest
  @MethodSource("closeTransactionQueries")
  void testCloseTransaction(final String methodName, final String sql, final boolean expected) {
    final Object[] args;
    if (sql != null) {
      args = new Object[] {sql};
    } else {
      args = new Object[] {};
    }

    final boolean actual = sqlMethodAnalyzer.doesCloseTransaction(conn, methodName, args);
    assertEquals(expected, actual);
  }

  @Test
  void testCloseTransactionWithEmptySqlDoesNotThrow() {
    assertDoesNotThrow(() -> sqlMethodAnalyzer.doesCloseTransaction(conn, EXECUTE_METHOD, new String[]{EMPTY_SQL}));
  }

  @Test
  void testDoesSwitchAutoCommitFalseTrue() throws SQLException {
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Connection.setAutoCommit",
        new Object[] {false}));
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Statement.execute",
        new Object[] {"SET autocommit = 0"}));

    assertTrue(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Connection.setAutoCommit",
        new Object[] {true}));
    assertTrue(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Statement.execute",
        new Object[] {"SET autocommit = 1"}));

    when(conn.getAutoCommit()).thenReturn(true);

    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Connection.setAutoCommit",
        new Object[] {false}));
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Statement.execute",
        new Object[] {"SET autocommit = 0"}));
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Connection.setAutoCommit",
        new Object[] {true}));
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Statement.execute",
        new Object[] {"SET autocommit = 1"}));
    assertFalse(sqlMethodAnalyzer.doesSwitchAutoCommitFalseTrue(conn, "Statement.execute",
        new Object[] {"SET TIME ZONE 'UTC'"}));
  }

  @ParameterizedTest
  @MethodSource("isSettingAutoCommitQueries")
  void testIsStatementSettingAutoCommit(final String methodName, final String sql,
      final boolean expected) {
    final Object[] args;
    if (sql != null) {
      args = new Object[] {sql};
    } else {
      args = new Object[] {};
    }

    final boolean actual = sqlMethodAnalyzer.isStatementSettingAutoCommit(methodName, args);
    assertEquals(expected, actual);
  }

  @Test
  void testIsStatementSettingAutoCommitWithEmptySqlDoesNotThrow() {
    assertDoesNotThrow(() -> sqlMethodAnalyzer.isStatementSettingAutoCommit(EXECUTE_METHOD, new String[]{EMPTY_SQL}));
  }

  /**
   * The cheap check must never say no to a statement the exact check says yes to, otherwise a
   * caller that uses it to skip the analysis would miss a SET AUTOCOMMIT.
   */
  @ParameterizedTest
  @MethodSource("isSettingAutoCommitQueries")
  void testMayBeStatementSettingAutoCommit_neverMissesSetAutoCommit(
      final String methodName, final String sql, final boolean exact) {
    final Object[] args = sql != null ? new Object[] {sql} : new Object[] {};
    final boolean mayBe = sqlMethodAnalyzer.mayBeStatementSettingAutoCommit(methodName, args);
    if (exact) {
      assertTrue(mayBe);
    }
  }

  @ParameterizedTest
  @MethodSource("mayBeSettingAutoCommitQueries")
  void testMayBeStatementSettingAutoCommit(final String methodName, final Object[] args,
      final boolean expected) {
    assertEquals(expected, sqlMethodAnalyzer.mayBeStatementSettingAutoCommit(methodName, args));
  }

  private static Stream<Arguments> mayBeSettingAutoCommitQueries() {
    return Stream.of(
        Arguments.of("Statement.execute", new Object[] {"SET autocommit=0"}, true),
        Arguments.of("Statement.executeUpdate", new Object[] {"set AutoCommit to on"}, true),
        Arguments.of("PreparedStatement.execute", new Object[] {"/* c */ SET AUTOCOMMIT = 1"}, true),
        // A superset: the word anywhere is enough, the exact check decides.
        Arguments.of("Statement.executeQuery", new Object[] {"SELECT autocommit FROM settings"}, true),
        Arguments.of("Statement.executeQuery", new Object[] {"SELECT * FROM users WHERE id = 1"}, false),
        Arguments.of("Statement.execute", new Object[] {"BEGIN"}, false),
        Arguments.of("Statement.execute", new Object[] {"AUTOCOMMI"}, false),
        Arguments.of("Statement.execute", new Object[] {EMPTY_SQL}, false),
        // Not an execute method, or no SQL to look at.
        Arguments.of("Connection.setAutoCommit", new Object[] {true}, false),
        Arguments.of("Connection.commit", new Object[] {}, false),
        Arguments.of("Statement.execute", null, false)
    );
  }

  @ParameterizedTest
  @MethodSource("getAutoCommitQueries")
  void testGetAutoCommit(final String sql, final Boolean expected) {
    final Object[] args;
    if (sql != null) {
      args = new Object[] {sql};
    } else {
      args = new Object[] {};
    }

    final Boolean actual = sqlMethodAnalyzer.getAutoCommitValueFromSqlStatement(args);
    assertEquals(expected, actual);
  }

  @Test
  void testGetAutoCommitWithEmptySqlDoesNotThrow() {
    assertDoesNotThrow(() -> sqlMethodAnalyzer.getAutoCommitValueFromSqlStatement(new String[]{EMPTY_SQL}));
  }

  @ParameterizedTest
  @MethodSource("getIsMethodClosingSqlObjectMethods")
  void testIsMethodClosingSqlObject(final String methodName, final boolean expected) {
    final boolean actual = sqlMethodAnalyzer.isMethodClosingSqlObject(methodName);
    assertEquals(expected, actual);
  }

  private static Stream<Arguments> openTransactionQueries() {
    return Stream.of(
        Arguments.of("Statement.execute", "  bEgIn ; ", true, true),
        Arguments.of("Statement.execute", "START TRANSACTION", true, true),
        Arguments.of("Statement.execute", "START /* COMMENT */ TRANSACTION; SELECT 1;", true, true),
        Arguments.of("Statement.execute", "START/* COMMENT */TRANSACTION;", true, true),
        Arguments.of("Statement.execute", "START      /* COMMENT */    TRANSACTION;", true, true),
        Arguments.of("Statement.executeUpdate", "START   /*COMMENT*/TRANSACTION;", true, true),
        Arguments.of("Statement.executeUpdate", "/*COMMENT*/START   /*COMMENT*/TRANSACTION;", true,
            true),
        Arguments.of("Statement.executeUpdate", " /*COMMENT*/ START   /*COMMENT*/TRANSACTION;",
            true, true),
        Arguments.of("Statement.executeUpdate", " /*COMMENT*/ begin", true, true),
        // Line comments on their own line: the database honors the statement that follows them.
        Arguments.of("Statement.execute", "-- COMMENT\nBEGIN", true, true),
        Arguments.of("Statement.execute", "--COMMENT\nSTART TRANSACTION;", true, true),
        Arguments.of("Statement.execute", "-- COMMENT\r\nbegin", true, true),
        Arguments.of("Statement.execute", "# COMMENT\nbegin", true, true),
        Arguments.of("Statement.execute", "/*COMMENT*/ -- COMMENT\n begin", true, true),
        Arguments.of("Statement.execute", "BEGIN -- COMMENT", true, true),
        Arguments.of("Statement.execute", "-- COMMENT; MORE\nBEGIN", true, true),
        // A keyword on the same line as a line comment stays commented out for the database too.
        Arguments.of("Statement.execute", "-- COMMENT BEGIN", true, false),
        Arguments.of("Statement.execute", "-- BEGIN\nSELECT 1", true, false),
        // A leading line comment must not hide the SET/SHOW/USE exemption in isStatementDml.
        Arguments.of("Statement.execute", "-- COMMENT\nset autocommit = 1", false, false),
        Arguments.of("Statement.execute", "-- COMMENT\nSHOW TABLES", false, false),
        Arguments.of("Statement.execute", "-- COMMENT\nSELECT 1", false, true),
        Arguments.of("Statement.executeUpdate", "INSERT INTO test_table VALUES ('-- 1')", false,
            true),
        Arguments.of("Statement.executeUpdate", "commit", false, false),
        Arguments.of("Statement.executeQuery", " select 1", true, false),
        Arguments.of("Statement.executeQuery", " SELECT 1", false, true),
        Arguments.of("Statement.executeUpdate", " INSERT INTO test_table VALUES (1) ; ", false,
            true),
        Arguments.of("Statement.executeUpdate", " set autocommit = 1 ", false, false),
        Arguments.of("Connection.commit", null, false, false)
    );
  }

  private static Stream<Arguments> closeTransactionQueries() {
    return Stream.of(
        Arguments.of("Statement.execute", "rollback;", true),
        Arguments.of("Statement.execute", "commit;", true),
        Arguments.of("Statement.executeUpdate", "end", true),
        Arguments.of("Statement.executeUpdate", "abort;", true),
        // Two-phase commit control statements.
        Arguments.of("Statement.execute", "PREPARE TRANSACTION 'gid-1'", true),
        Arguments.of("Statement.execute", "COMMIT PREPARED 'gid-1'", true),
        Arguments.of("Statement.execute", "ROLLBACK PREPARED 'gid-1'", true),
        // "PREPARE <name> AS ..." is a prepared statement, not transaction control.
        Arguments.of("Statement.execute", "PREPARE myplan AS SELECT 1", false),
        // Line comments on their own line: the database honors the statement that follows them.
        Arguments.of("Statement.execute", "-- COMMENT\ncommit;", true),
        Arguments.of("Statement.execute", "--COMMENT\nROLLBACK", true),
        Arguments.of("Statement.execute", "-- COMMENT\r\nend", true),
        Arguments.of("Statement.execute", "# COMMENT\nabort", true),
        Arguments.of("Statement.execute", "/*COMMENT*/ -- COMMENT\n commit", true),
        // A ";" inside a line comment is not a statement separator.
        Arguments.of("Statement.execute", "-- COMMENT; MORE\nCOMMIT", true),
        Arguments.of("Statement.execute", "-- COMMENT\nPREPARE TRANSACTION 'gid-1'", true),
        // A keyword on the same line as a line comment stays commented out for the database too.
        Arguments.of("Statement.execute", "-- COMMENT COMMIT", false),
        Arguments.of("Statement.execute", "-- COMMIT\nSELECT 1", false),
        Arguments.of("Statement.execute", "select 1", false),
        Arguments.of("Statement.close", null, false),
        Arguments.of("Statement.isClosed", null, false),
        Arguments.of("Connection.commit", null, true),
        Arguments.of("Connection.rollback", null, true),
        Arguments.of("Connection.close", null, true),
        Arguments.of("Connection.abort", null, true)
    );
  }

  private static Stream<Arguments> isSettingAutoCommitQueries() {
    return Stream.of(
        Arguments.of("Connection.commit", null, false),
        Arguments.of("Statement.execute", " START  TRANSACTION   READ  ONLY", false),
        Arguments.of("Statement.execute", "  set  autocommit = 1 ; ", true),
        Arguments.of("Statement.executeUpdate", "SET AUTOCOMMIT TO OFF ;  ", true),
        Arguments.of("Statement.execute", "-- COMMENT\nset autocommit = 1", true),
        Arguments.of("Statement.execute", "-- COMMENT set autocommit = 1", false)
    );
  }

  private static Stream<Arguments> getAutoCommitQueries() {
    return Stream.of(
        Arguments.of(null, null),
        Arguments.of("SELECT 1; SET AUTOCOMMIT = 1", null),
        Arguments.of("  set autocommit to off", false),
        Arguments.of("SET AUTOCOMMIT = false", false),
        Arguments.of("SET AUTOCOMMIT to 0", false),
        Arguments.of("set autoCOMMIT = on", true),
        Arguments.of("set autoCOMMIT TO trUE", true),
        Arguments.of("  SeT  aUtOcommIT  = 1", true),
        Arguments.of("-- COMMENT\nSET AUTOCOMMIT = 1 -- COMMENT", true),
        Arguments.of("SET AUTOCOMMIT = 0 # COMMENT", false)
    );
  }

  private static Stream<Arguments> getIsMethodClosingSqlObjectMethods() {
    return Stream.of(
        Arguments.of("Statement.close", true),
        Arguments.of("Statement.closeOnCompletion", false),
        Arguments.of("Statement.isClosed", false),
        Arguments.of("Connection.commit", false),
        Arguments.of("Connection.rollback", false),
        Arguments.of("Connection.close", true),
        Arguments.of("Connection.abort", true)
    );
  }
}
