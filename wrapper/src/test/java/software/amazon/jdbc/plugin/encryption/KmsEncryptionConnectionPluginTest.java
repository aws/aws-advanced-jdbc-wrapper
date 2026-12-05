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

package software.amazon.jdbc.plugin.encryption;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.postgresql.PGResultSetMetaData;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginCallContext;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.parser.SqlContextKeys;
import software.amazon.jdbc.plugin.encryption.key.KeyManager;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataException;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataManager;
import software.amazon.jdbc.plugin.encryption.model.ColumnEncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.KeyMetadata;
import software.amazon.jdbc.plugin.encryption.service.EncryptionException;
import software.amazon.jdbc.plugin.encryption.service.EncryptionService;
import software.amazon.jdbc.plugin.sqlparser.SqlParserConnectionPlugin;
import software.amazon.jdbc.targetdriverdialect.GenericTargetDriverDialect;
import software.amazon.jdbc.targetdriverdialect.PgTargetDriverDialect;

public class KmsEncryptionConnectionPluginTest {

  private AutoCloseable closeable;
  private KmsEncryptionConnectionPlugin plugin;
  private PluginCallContext callContext;

  @Mock PluginService mockPluginService;
  @Mock KmsEncryptionUtility mockUtility;
  @Mock MetadataManager mockMetadataManager;
  @Mock KeyManager mockKeyManager;
  @Mock EncryptionService mockEncryptionService;
  @Mock PreparedStatement mockPreparedStatement;
  @Mock ResultSet mockResultSet;
  @Mock ResultSetMetaData mockResultSetMetaData;
  @Mock PGResultSetMetaData mockPgResultSetMetaData;
  @Mock Connection mockConnection;
  @Mock Statement mockStatement;

  private final byte[] testDataKey = new byte[32];
  private final byte[] testHmacKey = new byte[32];
  private final byte[] testEncrypted = new byte[]{1, 2, 3, 4, 5};

  @BeforeEach
  void setUp() throws Exception {
    closeable = MockitoAnnotations.openMocks(this);
    callContext = new PluginCallContext();

    when(mockUtility.getMetadataManager()).thenReturn(mockMetadataManager);
    when(mockUtility.getKeyManager()).thenReturn(mockKeyManager);
    when(mockUtility.getEncryptionService()).thenReturn(mockEncryptionService);
    when(mockPluginService.getTargetDriverDialect())
        .thenReturn(new GenericTargetDriverDialect());
    when(mockPluginService.getCallContext())
        .thenReturn(callContext);
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(true);

    plugin = new KmsEncryptionConnectionPlugin(mockPluginService, mockUtility);
  }

  @AfterEach
  void cleanUp() throws Exception {
    callContext.reset();
    closeable.close();
  }

  private void populateContext(String tableName, java.util.Map<Integer, String> paramMapping) {
    java.util.Set<String> tables = new java.util.HashSet<>();
    if (tableName != null) {
      tables.add(tableName);
    }
    callContext.setAttribute(SqlContextKeys.TABLES, tables);
    callContext.setAttribute(SqlContextKeys.PARAM_MAPPING,
        paramMapping != null ? paramMapping : java.util.Collections.emptyMap());
    callContext.setAttribute(SqlContextKeys.QUERY_TYPE, software.amazon.jdbc.parser.QueryType.INSERT);
    callContext.setAttribute(SqlContextKeys.CLEAN_SQL, "");
    callContext.setAttribute(SqlContextKeys.ANNOTATIONS, java.util.Collections.emptyMap());
  }

  @Test
  void test_prepareStatement_tracksContext() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    JdbcCallable<PreparedStatement, SQLException> callable = () -> mockPreparedStatement;

    populateContext("users", java.util.Collections.emptyMap());
    PreparedStatement result = plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", callable,
        "INSERT INTO users (name, ssn) VALUES (?, ?)");

    assertEquals(mockPreparedStatement, result);
  }

  private ColumnEncryptionConfig createTestConfig() {
    KeyMetadata keyMetadata = KeyMetadata.builder()
        .keyName("test-key")
        .encryptedDataKey("encrypted-key")
        .masterKeyArn("arn:aws:kms:us-east-1:123:key/abc")
        .hmacKey(testHmacKey)
        .keySpec("AES_256")
        .build();
    return ColumnEncryptionConfig.builder()
        .tableName("users").columnName("ssn").keyId(1).keyMetadata(keyMetadata).build();
  }

  @Test
  void test_setString_encryptsForEncryptedColumn() throws Exception {
    // Set up statement context by calling prepareStatement first
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    populateContext("users", java.util.Collections.singletonMap(2, "users.ssn"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (name, ssn) VALUES (?, ?)");

    ColumnEncryptionConfig config = createTestConfig();

    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(config);
    when(mockKeyManager.decryptDataKey("encrypted-key", "arn:aws:kms:us-east-1:123:key/abc"))
        .thenReturn(testDataKey);
    when(mockEncryptionService.encrypt(eq("123-45-6789"), any(), any(), anyString()))
        .thenReturn(testEncrypted);

    JdbcCallable<Void, SQLException> callable = () -> null;

    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", callable,
        2, "123-45-6789");

    // Should have set encrypted bytes via the strategy
    verify(mockPreparedStatement).setBytes(eq(2), any());
  }

  /**
   * An /*@encrypt:table.column*&#47; annotation puts a qualified identifier into the parameter
   * mapping, overwriting the bare column name the positional mapping would have supplied. Since
   * MetadataManager composes its lookup key as {@code tableName + "." + columnName}, the qualified
   * value has to be split before the lookup, or the key becomes {@code users.users.ssn} and
   * encryption is silently skipped for the annotated parameter.
   */
  @Test
  void test_setString_encryptsForAnnotationQualifiedColumn() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    populateContext("users", java.util.Collections.singletonMap(2, "users.ssn"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (name, ssn) VALUES (?, /*@encrypt:users.ssn*/ ?)");

    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey("encrypted-key", "arn:aws:kms:us-east-1:123:key/abc"))
        .thenReturn(testDataKey);
    when(mockEncryptionService.encrypt(eq("123-45-6789"), any(), any(), anyString()))
        .thenReturn(testEncrypted);

    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", () -> null,
        2, "123-45-6789");

    verify(mockPreparedStatement).setBytes(eq(2), any());
    // The table prefix must not be applied twice.
    verify(mockMetadataManager, never()).isColumnEncrypted("users", "users.ssn");
  }

  /**
   * A schema-qualified identifier must split on the last dot, so {@code public.users.ssn} resolves
   * to table {@code public.users} and column {@code ssn}.
   */
  @Test
  void test_setString_splitsSchemaQualifiedColumnOnLastDot() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    populateContext("users", java.util.Collections.singletonMap(1, "public.users.ssn"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO public.users (ssn) VALUES (/*@encrypt:public.users.ssn*/ ?)");

    when(mockMetadataManager.isColumnEncrypted("public.users", "ssn")).thenReturn(false);

    boolean[] called = {false};
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", () -> {
          called[0] = true;
          return null;
        },
        1, "123-45-6789");

    assertTrue(called[0], "Original callable should be invoked for non-encrypted column");
    verify(mockMetadataManager).isColumnEncrypted("public.users", "ssn");
  }

  /**
   * A bare column name is an annotation whose table is not certain, so its value is not encrypted.
   */
  @Test
  void test_setString_bareColumnIsNotEncrypted() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    populateContext("users", java.util.Collections.singletonMap(1, "ssn"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (ssn) VALUES (?)");

    boolean[] called = {false};
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", () -> {
          called[0] = true;
          return null;
        },
        1, "123-45-6789");

    assertTrue(called[0]);
    verify(mockMetadataManager, never()).isColumnEncrypted(anyString(), anyString());
  }

  @Test
  void test_setString_passesThrough_forNonEncryptedColumn() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);

    populateContext("users", java.util.Collections.singletonMap(1, "users.name"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (name) VALUES (?)");

    when(mockMetadataManager.isColumnEncrypted("users", "name")).thenReturn(false);

    JdbcCallable<Void, SQLException> callable = () -> null;
    boolean[] called = {false};
    JdbcCallable<Void, SQLException> trackingCallable = () -> {
      called[0] = true;
      return null;
    };

    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", trackingCallable,
        1, "Alice");

    assertTrue(called[0], "Original callable should be invoked for non-encrypted column");
  }

  @Test
  void test_setString_passesThrough_forUntrackedStatement() throws Exception {
    // Don't call prepareStatement first — no context tracked
    boolean[] called = {false};
    JdbcCallable<Void, SQLException> callable = () -> {
      called[0] = true;
      return null;
    };

    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", callable,
        1, "value");

    assertTrue(called[0], "Original callable should be invoked for untracked statement");
  }

  @Test
  void test_getString_decryptsForEncryptedColumn() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");

    ColumnEncryptionConfig config = createTestConfig(); //

    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(config);
    when(mockKeyManager.decryptDataKey("encrypted-key", "arn:aws:kms:us-east-1:123:key/abc"))
        .thenReturn(testDataKey);
    when(mockResultSet.getObject(1)).thenReturn(testEncrypted);
    when(mockResultSet.getBytes(1)).thenReturn(testEncrypted);
    when(mockEncryptionService.decrypt(any(), any(), any(), anyString(), eq(String.class)))
        .thenReturn("123-45-6789");

    JdbcCallable<String, SQLException> callable = () -> "raw-value";

    String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", callable,
        1);

    assertEquals("123-45-6789", result);
  }

  @Test
  void test_setString_zeroizesDataKey_whenEncryptionFails() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);
    populateContext("users", java.util.Collections.singletonMap(2, "users.ssn"));
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (name, ssn) VALUES (?, ?)");

    final byte[] dataKey = nonZeroKey();
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(dataKey);
    final EncryptionException failure = new EncryptionException("encrypt failed");
    when(mockEncryptionService.encrypt(any(), any(), any(), anyString())).thenThrow(failure);

    final SQLException thrown = assertThrows(SQLException.class, () -> plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString", () -> null,
        2, "123-45-6789"));

    assertSame(failure, thrown);
    assertArrayEquals(new byte[dataKey.length], dataKey);
    verify(mockPreparedStatement, never()).setBytes(anyInt(), any());
  }

  @Test
  void test_getString_zeroizesDataKey_whenDecryptionFails() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");

    final byte[] dataKey = nonZeroKey();
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(dataKey);
    when(mockResultSet.getObject(1)).thenReturn(testEncrypted);
    when(mockResultSet.getBytes(1)).thenReturn(testEncrypted);
    final EncryptionException failure = new EncryptionException("decrypt failed");
    when(mockEncryptionService.decrypt(any(), any(), any(), anyString(), eq(String.class)))
        .thenThrow(failure);

    final SQLException thrown = assertThrows(SQLException.class, () -> plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw-value",
        1));

    assertSame(failure, thrown);
    assertArrayEquals(new byte[dataKey.length], dataKey);
  }

  @Test
  void test_getString_zeroizesDataKey_afterDecryption() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");

    final byte[] dataKey = nonZeroKey();
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(dataKey);
    when(mockResultSet.getObject(1)).thenReturn(testEncrypted);
    when(mockResultSet.getBytes(1)).thenReturn(testEncrypted);
    when(mockEncryptionService.decrypt(any(), any(), any(), anyString(), eq(String.class)))
        .thenReturn("123-45-6789");

    final String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw-value",
        1);

    assertEquals("123-45-6789", result);
    assertArrayEquals(new byte[dataKey.length], dataKey);
  }

  private static byte[] nonZeroKey() {
    final byte[] key = new byte[32];
    Arrays.fill(key, (byte) 7);
    return key;
  }

  @Test
  void test_getString_passesThrough_forNonEncryptedColumn() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("name");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");
    when(mockMetadataManager.isColumnEncrypted("users", "name")).thenReturn(false);

    boolean[] called = {false};
    JdbcCallable<String, SQLException> callable = () -> {
      called[0] = true;
      return "Alice";
    };

    String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", callable,
        1);

    assertTrue(called[0]);
    assertEquals("Alice", result);
  }

  @Test
  void test_getString_byLabel_resolvesTablePerColumn() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSet.findColumn("ssn")).thenReturn(2);
    when(mockResultSetMetaData.getColumnName(2)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(2)).thenReturn("users");

    ColumnEncryptionConfig config = createTestConfig(); //

    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(config);
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(testDataKey);
    when(mockResultSet.getObject("ssn")).thenReturn(testEncrypted);
    when(mockResultSet.getBytes("ssn")).thenReturn(testEncrypted);
    when(mockEncryptionService.decrypt(any(), any(), any(), anyString(), eq(String.class)))
        .thenReturn("123-45-6789");

    String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", "ssn");

    assertEquals("123-45-6789", result);
  }

  @Test
  void test_getString_byAliasLabel_decryptsBaseColumn() throws Exception {
    // SELECT ssn AS s FROM users, read as getString("s")
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSet.findColumn("s")).thenReturn(2);
    when(mockResultSetMetaData.getColumnName(2)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(2)).thenReturn("users");
    stubEncryptedSsnDecryption();
    when(mockResultSet.getBytes("s")).thenReturn(testEncrypted);

    final String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", "s");

    assertEquals("123-45-6789", result);
    verify(mockResultSet).getBytes("s");
    verify(mockMetadataManager, never()).isColumnEncrypted("users", "s");
  }

  @Test
  void test_getString_pg_byAliasIndex_decryptsBaseColumn() throws Exception {
    // pgjdbc returns the label from getColumnName, so only the base column name identifies ssn.
    usePgDialectWithAliasedSsnAt(1);
    when(mockResultSet.getObject(1)).thenReturn(testEncrypted);
    when(mockResultSet.getBytes(1)).thenReturn(testEncrypted);

    final String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", 1);

    assertEquals("123-45-6789", result);
  }

  @Test
  void test_getString_pg_byAliasLabel_decryptsBaseColumn() throws Exception {
    usePgDialectWithAliasedSsnAt(1);
    when(mockResultSet.findColumn("s")).thenReturn(1);
    when(mockResultSet.getObject("s")).thenReturn(testEncrypted);
    when(mockResultSet.getBytes("s")).thenReturn(testEncrypted);

    final String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", "s");

    assertEquals("123-45-6789", result);
  }

  @Test
  void test_getString_pg_expressionLabelledAsEncryptedColumn_passesThrough() throws Exception {
    // SELECT upper(name) AS ssn FROM users: an expression has no table and no base column.
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSet.findColumn("ssn")).thenReturn(1);
    when(mockResultSetMetaData.isWrapperFor(PGResultSetMetaData.class)).thenReturn(true);
    when(mockResultSetMetaData.unwrap(PGResultSetMetaData.class)).thenReturn(mockPgResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("");
    when(mockPgResultSetMetaData.getBaseColumnName(1)).thenReturn("");

    final String byLabel = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "ALICE", "ssn");
    final String byIndex = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "ALICE", 1);

    assertEquals("ALICE", byLabel);
    assertEquals("ALICE", byIndex);
    verifyNoInteractions(mockMetadataManager, mockEncryptionService);
  }

  @Test
  void test_getString_pg_plainColumnLabelledAsEncryptedColumn_passesThrough() throws Exception {
    // SELECT name AS ssn FROM users: the label names an encrypted column, the base column does not.
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSet.findColumn("ssn")).thenReturn(1);
    when(mockResultSetMetaData.isWrapperFor(PGResultSetMetaData.class)).thenReturn(true);
    when(mockResultSetMetaData.unwrap(PGResultSetMetaData.class)).thenReturn(mockPgResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");
    when(mockPgResultSetMetaData.getBaseColumnName(1)).thenReturn("name");
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);

    final String byLabel = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "Alice", "ssn");
    final String byIndex = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "Alice", 1);

    assertEquals("Alice", byLabel);
    assertEquals("Alice", byIndex);
    verify(mockMetadataManager, never()).isColumnEncrypted("users", "ssn");
    verifyNoInteractions(mockEncryptionService);
  }

  @Test
  void test_getString_expressionWithLabelAsColumnName_passesThrough() throws Exception {
    // MariaDB Connector/J returns the label from getColumnName for an expression, but no table.
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSet.findColumn("ssn")).thenReturn(1);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("");

    final String byLabel = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "ALICE", "ssn");
    final String byIndex = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "ALICE", 1);

    assertEquals("ALICE", byLabel);
    assertEquals("ALICE", byIndex);
    verifyNoInteractions(mockMetadataManager, mockEncryptionService);
  }

  @Test
  void test_getString_pg_metadataNotFromPgjdbc_usesColumnName() throws Exception {
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.isWrapperFor(PGResultSetMetaData.class)).thenReturn(false);
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("users");
    stubEncryptedSsnDecryption();
    when(mockResultSet.getObject(1)).thenReturn(testEncrypted);
    when(mockResultSet.getBytes(1)).thenReturn(testEncrypted);

    final String result = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", 1);

    assertEquals("123-45-6789", result);
    verify(mockResultSetMetaData, never()).unwrap(any());
  }

  @Test
  void test_getString_unknownLabel_passesThroughToDriver() throws Exception {
    final SQLException driverError = new SQLException("The column name nope was not found");
    when(mockResultSet.findColumn("nope")).thenThrow(driverError);

    final SQLException thrown = assertThrows(SQLException.class, () -> plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> {
          throw driverError;
        }, "nope"));

    assertSame(driverError, thrown);
    verifyNoInteractions(mockMetadataManager);
  }

  @Test
  void test_getString_metadataFailure_propagates() throws Exception {
    final SQLException failure = new SQLException("metadata unavailable");
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.getTableName(1)).thenThrow(failure);
    final boolean[] called = {false};

    final SQLException thrown = assertThrows(SQLException.class, () -> plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> {
          called[0] = true;
          return "raw";
        }, 1));

    assertSame(failure, thrown);
    assertFalse(called[0], "A column that cannot be checked must not be returned as-is");
  }

  /** Stubs a PostgreSQL result set whose column {@code index} is {@code users.ssn AS s}. */
  private void usePgDialectWithAliasedSsnAt(final int index) throws Exception {
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    when(mockResultSetMetaData.isWrapperFor(PGResultSetMetaData.class)).thenReturn(true);
    when(mockResultSetMetaData.unwrap(PGResultSetMetaData.class)).thenReturn(mockPgResultSetMetaData);
    when(mockResultSetMetaData.getColumnName(index)).thenReturn("s");
    when(mockResultSetMetaData.getTableName(index)).thenReturn("users");
    when(mockPgResultSetMetaData.getBaseColumnName(index)).thenReturn("ssn");
    stubEncryptedSsnDecryption();
  }

  private void stubEncryptedSsnDecryption() throws Exception {
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(testDataKey);
    when(mockEncryptionService.decrypt(eq(testEncrypted), any(), any(), anyString(), eq(String.class)))
        .thenReturn("123-45-6789");
  }

  @Test
  void test_multiTableQuery_resolvesTablePerColumn() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    // Column 1 is from "orders" table, column 2 is from "users" table
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("order_id");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("orders");
    when(mockResultSetMetaData.getColumnName(2)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(2)).thenReturn("users");

    when(mockMetadataManager.isColumnEncrypted("orders", "order_id")).thenReturn(false);

    boolean[] called = {false};
    JdbcCallable<Integer, SQLException> callable = () -> {
      called[0] = true;
      return 42;
    };

    // Column 1 (orders.order_id) — not encrypted, passes through
    Integer result = plugin.execute(
        Integer.class, SQLException.class, mockResultSet,
        "ResultSet.getInt", callable, 1);

    assertTrue(called[0]);
    assertEquals(42, result);
  }

  @Test
  void test_multiTableQuery_encryptedColumnsFromDifferentTables() throws Exception {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetaData);
    // Column 1: orders.credit_card (encrypted), Column 2: users.ssn (encrypted)
    when(mockResultSetMetaData.getColumnName(1)).thenReturn("credit_card");
    when(mockResultSetMetaData.getTableName(1)).thenReturn("orders");
    when(mockResultSetMetaData.getColumnName(2)).thenReturn("ssn");
    when(mockResultSetMetaData.getTableName(2)).thenReturn("users");

    ColumnEncryptionConfig usersConfig = createTestConfig();
    ColumnEncryptionConfig ordersConfig = createTestConfig();

    // Both columns encrypted but in different tables
    when(mockMetadataManager.isColumnEncrypted("orders", "credit_card")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("orders", "credit_card")).thenReturn(ordersConfig);
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(usersConfig);

    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(testDataKey);
    byte[] encBytes1 = {10, 20, 30};
    byte[] encBytes2 = {40, 50, 60};
    when(mockResultSet.getObject(1)).thenReturn(encBytes1);
    when(mockResultSet.getBytes(1)).thenReturn(encBytes1);
    when(mockResultSet.getObject(2)).thenReturn(encBytes2);
    when(mockResultSet.getBytes(2)).thenReturn(encBytes2);

    when(mockEncryptionService.decrypt(eq(encBytes1), any(), any(), anyString(), eq(String.class)))
        .thenReturn("4111-1111-1111-1111");
    when(mockEncryptionService.decrypt(eq(encBytes2), any(), any(), anyString(), eq(String.class)))
        .thenReturn("123-45-6789");

    // Decrypt column 1 (orders.credit_card)
    String cc = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", 1);
    assertEquals("4111-1111-1111-1111", cc);

    // Decrypt column 2 (users.ssn) — different table, same ResultSet
    String ssn = plugin.execute(
        String.class, SQLException.class, mockResultSet,
        "ResultSet.getString", () -> "raw", 2);
    assertEquals("123-45-6789", ssn);

    // Verify the correct table was used for each column
    verify(mockMetadataManager).isColumnEncrypted("orders", "credit_card");
    verify(mockMetadataManager).isColumnEncrypted("users", "ssn");
  }

  @Test
  void test_connectionClose_clearsContexts() throws Exception {
    // Track a statement
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);
    populateContext("users", java.util.Collections.emptyMap());
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "SELECT * FROM users");

    // Close connection
    boolean[] called = {false};
    plugin.execute(
        Void.class, SQLException.class, mockConnection,
        "Connection.close", () -> {
          called[0] = true;
          return null;
        }
    );

    assertTrue(called[0], "Connection.close callable should be invoked");

    // After close, setString on the tracked statement should pass through
    boolean[] setStringCalled = {false};
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString",
        () -> {
          setStringCalled[0] = true;
          return null;
        },
        1, "value");

    assertTrue(setStringCalled[0], "Should pass through after connection close");
  }

  @Test
  void test_preparedStatementClose_removesContext() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);
    populateContext("users", java.util.Collections.emptyMap());
    plugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement", () -> mockPreparedStatement,
        "INSERT INTO users (ssn) VALUES (?)");

    // Close the prepared statement
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.close", () -> null);

    // After close, setString should pass through
    boolean[] called = {false};
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement,
        "PreparedStatement.setString",
        () -> {
          called[0] = true;
          return null;
        },
        1, "value");

    assertTrue(called[0], "Should pass through after statement close");
  }

  // ---------------------------------------------------------------------------------------------
  // Chained sqlParser + kmsEncryption tests. Only users.ssn is encrypted.
  // ---------------------------------------------------------------------------------------------

  private static final String ANNOTATION = "/*@encrypt:users.ssn*/";

  private void stubEncryptedUsersSsn() throws Exception {
    when(mockPreparedStatement.getConnection()).thenReturn(mockConnection);
    when(mockMetadataManager.isColumnEncrypted("users", "ssn")).thenReturn(true);
    when(mockMetadataManager.hasEncryptedColumns("users")).thenReturn(true);
    when(mockMetadataManager.getEncryptedTableNames()).thenReturn(Collections.singleton("users"));
    when(mockMetadataManager.getColumnConfig("users", "ssn")).thenReturn(createTestConfig());
    when(mockKeyManager.decryptDataKey(anyString(), anyString())).thenReturn(testDataKey);
    when(mockEncryptionService.encrypt(any(), any(), any(), anyString())).thenReturn(testEncrypted);
  }

  private PreparedStatement prepareChained(String sql) throws SQLException {
    SqlParserConnectionPlugin parserPlugin =
        new SqlParserConnectionPlugin(mockPluginService, new Properties());
    return parserPlugin.execute(
        PreparedStatement.class, SQLException.class, mockConnection,
        "Connection.prepareStatement",
        () -> plugin.execute(
            PreparedStatement.class, SQLException.class, mockConnection,
            "Connection.prepareStatement", () -> mockPreparedStatement, sql),
        new Object[] {sql});
  }

  /** Binds parameters 1..n with setString and returns the indexes that were encrypted. */
  private Set<Integer> boundEncrypted(int n) throws SQLException {
    return boundEncrypted(n, "PreparedStatement.setString");
  }

  private Set<Integer> boundEncrypted(int n, String methodName) throws SQLException {
    Set<Integer> encrypted = new TreeSet<>();
    for (int i = 1; i <= n; i++) {
      boolean[] passedThrough = {false};
      plugin.execute(
          Void.class, SQLException.class, mockPreparedStatement, methodName,
          () -> {
            passedThrough[0] = true;
            return null;
          },
          i, "v" + i);
      if (passedThrough[0]) {
        verify(mockPreparedStatement, never()).setBytes(eq(i), any());
      } else {
        verify(mockPreparedStatement).setBytes(eq(i), any());
        encrypted.add(i);
      }
    }
    return encrypted;
  }

  private static Set<Integer> indexes(Integer... values) {
    return new TreeSet<>(Arrays.asList(values));
  }

  /** Captures WARNING records of the KMS plugin logger while {@code action} runs. */
  private List<LogRecord> captureWarnings(ThrowingRunnable action) throws Exception {
    Logger logger = Logger.getLogger(KmsEncryptionConnectionPlugin.class.getName());
    List<LogRecord> records = new ArrayList<>();
    Handler handler = new Handler() {
      @Override
      public void publish(LogRecord record) {
        if (record.getLevel() == Level.WARNING) {
          records.add(record);
        }
      }

      @Override
      public void flush() {
      }

      @Override
      public void close() {
      }
    };
    handler.setLevel(Level.ALL);
    logger.addHandler(handler);
    try {
      action.run();
    } finally {
      logger.removeHandler(handler);
    }
    return records;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  static Stream<Arguments> chainedEncryptionCases() {
    return Stream.of(
        // (a) reporter statements
        Arguments.of("A2", "INSERT INTO users (name, ssn) VALUES ('literal-name', ?)", 1,
            indexes(1)),
        Arguments.of("B2",
            "UPDATE users SET note = 'really?', ssn = " + ANNOTATION + " ? WHERE id = 1", 1,
            indexes(1)),
        // (b) multi-row and upserts
        Arguments.of("A6", "INSERT INTO users (name, ssn) VALUES (?, ?), (?, ?)", 4,
            indexes(2, 4)),
        Arguments.of("A11",
            "INSERT INTO users (id, ssn) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET ssn = ?", 3,
            indexes(2, 3)),
        Arguments.of("A12",
            "INSERT INTO users (id, ssn) VALUES (?, ?) ON DUPLICATE KEY UPDATE ssn = ?", 3,
            indexes(2, 3)),
        // (g) controls and the remaining starred rows
        Arguments.of("A1", "INSERT INTO users (name, ssn) VALUES (?, ?)", 2, indexes(2)),
        Arguments.of("A3", "UPDATE users SET name = 'x', ssn = ? WHERE id = ?", 2, indexes(1)),
        Arguments.of("A4", "UPDATE users SET ssn = ? WHERE id = ?", 2, indexes(1)),
        Arguments.of("A7c",
            "INSERT INTO users (name, ssn) SELECT 'n', ? FROM staging WHERE id = ?", 2,
            indexes(1)),
        Arguments.of("A9", "INSERT INTO users (name, ssn) VALUES (concat(?, ?), ?)", 3,
            indexes(3)),
        Arguments.of("A16", "INSERT INTO users (\"name\", \"ssn\") VALUES (?, ?)", 2, indexes(2)),
        Arguments.of("A21", "UPDATE users SET ver = ver + 1, ssn = ? WHERE id = ?", 2,
            indexes(1)),
        Arguments.of("A22", "INSERT INTO public.users (name, ssn) VALUES ('n', ?)", 1,
            indexes(1)),
        Arguments.of("B1", "UPDATE users SET note = 'ok', ssn = " + ANNOTATION + " ? WHERE id = 1",
            1, indexes(1)),
        Arguments.of("B6", "-- why?\nUPDATE users SET ssn = " + ANNOTATION + " ? WHERE id = ?", 2,
            indexes(1)),
        Arguments.of("B7", "/* why? */ UPDATE users SET ssn = " + ANNOTATION + " ? WHERE id = ?",
            2, indexes(1)),
        Arguments.of("B11",
            "INSERT INTO users (note, name, ssn) VALUES ('" + ANNOTATION + " ?', ?, ?)", 2,
            indexes(2)),
        Arguments.of("B14",
            "INSERT INTO users (note, ssn) VALUES ('what?', " + ANNOTATION + " ?)", 1,
            indexes(1)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("chainedEncryptionCases")
  void test_chained_encryptsExactlyTheEncryptedColumnParameters(
      String id, String sql, int parameterCount, Set<Integer> expected) throws Exception {
    stubEncryptedUsersSsn();

    List<LogRecord> warnings = captureWarnings(() -> {
      assertEquals(mockPreparedStatement, prepareChained(sql));
      assertEquals(expected, boundEncrypted(parameterCount));
    });

    assertTrue(warnings.isEmpty(), "No WARNING expected for " + id);
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_chained_insertWithoutColumnList_strict_throwsAndClosesStatement() throws Exception {
    stubEncryptedUsersSsn();
    String sql = "INSERT INTO users VALUES (?, ?, ?)";

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(sql));

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertTrue(e.getMessage().contains("encryptionFailOnUnmappedParameter"), e.getMessage());
    assertFalse(e.getMessage().contains(sql), e.getMessage());
  }

  static Stream<Arguments> chainedRejectedCases() {
    return Stream.of(
        // PARAMS_IN_EXPRESSION on the encrypted column
        Arguments.of("expressionOnEncryptedColumn",
            "INSERT INTO users (name, ssn) VALUES (?, lower(?))", false),
        Arguments.of("scalarSubSelectOnEncryptedColumn",
            "UPDATE users SET ssn = (SELECT s FROM t WHERE id = ?) WHERE id = ?", false),
        // UNKNOWN_TARGET_PARAMS covering the encrypted column
        Arguments.of("rowSubSelect",
            "UPDATE users SET (name, ssn) = (SELECT a, b FROM t WHERE id = ?) WHERE id = ?",
            false),
        // FIXED_INDEX_PARAMETER
        Arguments.of("numberedPlaceholders",
            "INSERT INTO users (name, ssn) VALUES (?1, ?2)", false),
        // UNSUPPORTED_STATEMENT
        Arguments.of("replace", "REPLACE INTO users (name, ssn) VALUES (?, ?)", false),
        Arguments.of("merge",
            "MERGE INTO users u USING src s ON (u.id = s.id)"
                + " WHEN MATCHED THEN UPDATE SET u.ssn = ?",
            false),
        // PLACEHOLDER_COUNT_MISMATCH (backticks are not quotes for PostgreSQL)
        Arguments.of("countMismatch",
            "UPDATE users SET `what?` = 'x', ssn = ? WHERE id = ?", true));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("chainedRejectedCases")
  void test_chained_relevantProblem_strict_throwsAndClosesStatement(
      String id, String sql, boolean postgresDialect) throws Exception {
    stubEncryptedUsersSsn();
    if (postgresDialect) {
      when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());
    }

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(sql));

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertTrue(e.getMessage().contains("encryptionFailOnUnmappedParameter"), e.getMessage());
    assertFalse(e.getMessage().contains(sql), e.getMessage());
  }

  @Test
  void test_chained_strict_closeFailureIsSuppressed() throws Exception {
    stubEncryptedUsersSsn();
    SQLException closeFailure = new SQLException("close failed");
    doThrow(closeFailure).when(mockPreparedStatement).close();

    SQLException e = assertThrows(SQLException.class,
        () -> prepareChained("INSERT INTO users VALUES (?, ?, ?)"));

    assertEquals(1, e.getSuppressed().length);
    assertSame(closeFailure, e.getSuppressed()[0]);
  }

  @Test
  void test_chained_insertWithoutColumnList_nonStrict_logsOneWarning() throws Exception {
    stubEncryptedUsersSsn();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);
    String sql = "INSERT INTO users VALUES (?, ?, ?)";

    List<LogRecord> warnings = captureWarnings(() -> {
      assertEquals(mockPreparedStatement, prepareChained(sql));
      assertEquals(Collections.emptySet(), boundEncrypted(3));
    });

    assertEquals(1, warnings.size());
    String message = warnings.get(0).getMessage();
    assertTrue(message.contains("users"), message);
    assertFalse(message.contains(sql), message);
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_chained_problemsOnTableWithoutEncryptedColumns_prepareWithoutWarning()
      throws Exception {
    stubEncryptedUsersSsn();

    List<LogRecord> warnings = captureWarnings(() -> {
      assertEquals(mockPreparedStatement, prepareChained("INSERT INTO other_table VALUES (?, ?)"));
      assertEquals(mockPreparedStatement,
          prepareChained("INSERT INTO other_table (a, b) VALUES (lower(?), ?)"));
      assertEquals(mockPreparedStatement,
          prepareChained("UPDATE other_table SET flag = (attrs ?? 'k'), x = ? WHERE id = ?"));
    });

    assertTrue(warnings.isEmpty());
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_chained_unparsedUpdateOnEncryptedTable_strict_throws() throws Exception {
    stubEncryptedUsersSsn();

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(
        "UPDATE users SET flag = (attrs ?? 'k'), ssn = " + ANNOTATION + " ? WHERE id = ?"));

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertFalse(e.getMessage().contains("attrs"), e.getMessage());
  }

  @Test
  void test_chained_unparsedUpdateOnEncryptedTable_nonStrict_annotationStillEncrypts()
      throws Exception {
    stubEncryptedUsersSsn();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);

    List<LogRecord> warnings = captureWarnings(() -> {
      prepareChained(
          "UPDATE users SET flag = (attrs ?? 'k'), ssn = " + ANNOTATION + " ? WHERE id = ?");
      assertEquals(indexes(1), boundEncrypted(2));
    });

    assertEquals(1, warnings.size());
  }

  @Test
  void test_chained_metadataFailureDuringCheck_strict_throws() throws Exception {
    stubEncryptedUsersSsn();
    when(mockMetadataManager.hasEncryptedColumns("users"))
        .thenThrow(new MetadataException("lookup failed"));

    assertThrows(MetadataException.class,
        () -> prepareChained("INSERT INTO users VALUES (?, ?, ?)"));
    verify(mockPreparedStatement).close();
  }

  @Test
  void test_chained_metadataFailureDuringCheck_nonStrict_logsOneWarning() throws Exception {
    stubEncryptedUsersSsn();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);
    when(mockMetadataManager.hasEncryptedColumns("users"))
        .thenThrow(new MetadataException("lookup failed"));

    List<LogRecord> warnings = captureWarnings(
        () -> prepareChained("INSERT INTO users VALUES (?, ?, ?)"));

    assertEquals(1, warnings.size());
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_chained_setNString_encryptsEncryptedColumn() throws Exception {
    stubEncryptedUsersSsn();
    prepareChained("INSERT INTO users (name, ssn) VALUES (?, ?)");

    assertEquals(indexes(2), boundEncrypted(2, "PreparedStatement.setNString"));
  }

  private static final String SECRET = "123-45-6789";

  static Stream<Arguments> refusedSetters() throws Exception {
    byte[] secretBytes = SECRET.getBytes(StandardCharsets.UTF_8);
    return Stream.of(
        Arguments.of("PreparedStatement.setCharacterStream", new StringReader(SECRET)),
        Arguments.of("PreparedStatement.setNCharacterStream", new StringReader(SECRET)),
        Arguments.of("PreparedStatement.setAsciiStream", new ByteArrayInputStream(secretBytes)),
        Arguments.of("PreparedStatement.setBinaryStream", new ByteArrayInputStream(secretBytes)),
        Arguments.of("PreparedStatement.setUnicodeStream", new ByteArrayInputStream(secretBytes)),
        Arguments.of("PreparedStatement.setClob", mock(Clob.class)),
        Arguments.of("PreparedStatement.setNClob", mock(NClob.class)),
        Arguments.of("PreparedStatement.setBlob", mock(Blob.class)),
        Arguments.of("PreparedStatement.setURL", new URL("https://example.com/" + SECRET)),
        Arguments.of("PreparedStatement.setArray", mock(Array.class)),
        Arguments.of("PreparedStatement.setRef", mock(Ref.class)),
        Arguments.of("PreparedStatement.setRowId", mock(RowId.class)),
        Arguments.of("PreparedStatement.setSQLXML", mock(SQLXML.class)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("refusedSetters")
  void test_chained_refusedSetter_onEncryptedColumn_throws_elsePassesThrough(
      String setter, Object value) throws Exception {
    stubEncryptedUsersSsn();
    prepareChained("INSERT INTO users (name, ssn) VALUES (?, ?)");

    SQLException e = assertThrows(SQLException.class, () -> plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement, setter, () -> null, 2, value));
    assertEquals("0A000", e.getSQLState());
    assertTrue(e.getMessage().contains("users.ssn"), e.getMessage());
    assertTrue(e.getMessage().contains(setter), e.getMessage());
    assertFalse(e.getMessage().contains(SECRET), e.getMessage());

    boolean[] called = {false};
    plugin.execute(
        Void.class, SQLException.class, mockPreparedStatement, setter, () -> {
          called[0] = true;
          return null;
        },
        1, value);
    assertTrue(called[0], setter + " on a non-encrypted column must pass through");
    verify(mockPreparedStatement, never()).setBytes(anyInt(), any());
  }

  // ---------------------------------------------------------------------------------------------
  // Values that are not bind parameters, and SQL passed directly to execute* / addBatch
  // ---------------------------------------------------------------------------------------------

  /**
   * Runs {@code sql} through sqlParser and kmsEncryption as {@code methodName} on a plain
   * Statement, and reports whether the call reached the driver.
   */
  private boolean executeChained(String methodName, String sql) throws SQLException {
    return executeChained(methodName, mockStatement, sql);
  }

  private boolean executeChained(String methodName, Object statement, String sql) throws SQLException {
    when(mockStatement.getConnection()).thenReturn(mockConnection);
    callContext.reset();
    boolean[] called = {false};
    SqlParserConnectionPlugin parserPlugin =
        new SqlParserConnectionPlugin(mockPluginService, new Properties());
    parserPlugin.execute(
        Object.class, SQLException.class, statement, methodName,
        () -> plugin.execute(
            Object.class, SQLException.class, statement, methodName,
            () -> {
              called[0] = true;
              return null;
            },
            sql),
        new Object[] {sql});
    return called[0];
  }

  static Stream<Arguments> sqlExecutionMethods() {
    return Stream.of(
        Arguments.of("Statement.execute"),
        Arguments.of("Statement.executeQuery"),
        Arguments.of("Statement.executeUpdate"),
        Arguments.of("Statement.addBatch"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlExecutionMethods")
  void test_statement_literalIntoEncryptedColumn_throwsBeforeReachingDriver(String methodName)
      throws Exception {
    stubEncryptedUsersSsn();
    String sql = "INSERT INTO users (name, ssn) VALUES ('Alice', '123-45-6789')";

    boolean[] reached = {false};
    SQLException e = assertThrows(SQLException.class, () -> reached[0] = executeChained(methodName, sql));

    assertFalse(reached[0]);
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertTrue(e.getMessage().contains("column ssn is written with a literal"), e.getMessage());
    assertFalse(e.getMessage().contains("123-45-6789"), e.getMessage());
    assertFalse(e.getMessage().contains("encryptionFailOnUnmappedParameter"), e.getMessage());
  }

  static Stream<Arguments> statementUnencryptableWrites() {
    return Stream.of(
        Arguments.of("update", "UPDATE users SET ssn = '123' WHERE id = 1", "a literal"),
        Arguments.of("expression", "UPDATE users SET ssn = concat('1', '2')", "an expression that reads no column"),
        Arguments.of("multiRow", "INSERT INTO users (name, ssn) VALUES ('a', '1'), ('b', '2')", "a literal"),
        Arguments.of("upsertLiteral",
            "INSERT INTO users (name, ssn) VALUES ('a', NULL) ON CONFLICT (name) DO UPDATE SET ssn = 'x'",
            "a literal"),
        Arguments.of("insertSelectLiteral", "INSERT INTO users (name, ssn) SELECT 'a', '1'", "a literal"),
        Arguments.of("insertSet", "INSERT INTO users SET name = 'a', ssn = '1'", "a literal"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("statementUnencryptableWrites")
  void test_statement_unencryptableValue_throws(String id, String sql, String kind) throws Exception {
    stubEncryptedUsersSsn();

    SQLException e = assertThrows(SQLException.class, () -> executeChained("Statement.executeUpdate", sql));

    assertTrue(e.getMessage().contains("column ssn is written with " + kind), e.getMessage());
  }

  @Test
  void test_statement_multiTableUpdateOfEncryptedColumn_throws() throws Exception {
    stubEncryptedUsersSsn();
    when(mockPluginService.getTargetDriverDialect())
        .thenReturn(new software.amazon.jdbc.targetdriverdialect.MysqlConnectorJTargetDriverDialect());

    SQLException e = assertThrows(SQLException.class, () -> executeChained("Statement.executeUpdate",
        "UPDATE other o JOIN users u ON o.id = u.id SET u.ssn = 'x'"));

    assertTrue(e.getMessage().contains("column ssn is written with a literal"), e.getMessage());
  }

  @Test
  void test_otherStatementTypes_literalIntoEncryptedColumn_throws() throws Exception {
    stubEncryptedUsersSsn();
    String sql = "INSERT INTO users (name, ssn) VALUES ('a', '1')";

    // Statement.addBatch on a prepared statement is addBatch(String), which some drivers, such as
    // MySQL Connector/J, accept and send as-is.
    for (String methodName : Arrays.asList(
        "PreparedStatement.executeUpdate", "CallableStatement.execute", "CallableStatement.executeUpdate",
        "Statement.addBatch")) {
      SQLException e = assertThrows(SQLException.class,
          () -> executeChained(methodName, mockPreparedStatement, sql), methodName);
      assertTrue(e.getMessage().contains("column ssn is written with a literal"), methodName + ": " + e.getMessage());
    }
  }

  @Test
  void test_statement_unencryptableValue_throwsEvenWhenNotStrict() throws Exception {
    stubEncryptedUsersSsn();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);

    assertThrows(SQLException.class,
        () -> executeChained("Statement.execute", "UPDATE users SET ssn = '123' WHERE id = 1"));
  }

  static Stream<Arguments> statementWritesThatPass() {
    return Stream.of(
        Arguments.of("plainColumnLiteral", "INSERT INTO users (name) VALUES ('Alice')"),
        Arguments.of("plainColumnUpdate", "UPDATE users SET name = 'x' WHERE ssn IS NULL"),
        Arguments.of("nullIntoEncryptedColumn", "UPDATE users SET ssn = NULL WHERE id = 1"),
        Arguments.of("insertSelect", "INSERT INTO users (name, ssn) SELECT name, ssn FROM staging"),
        Arguments.of("insertSelectFromCte",
            "WITH s AS (SELECT 'a' AS name, ssn FROM staging) INSERT INTO users (name, ssn) SELECT name, ssn FROM s"),
        Arguments.of("otherTable", "INSERT INTO other_table (ssn) VALUES ('123')"),
        Arguments.of("select", "SELECT ssn FROM users WHERE name = 'Alice'"),
        Arguments.of("delete", "DELETE FROM users WHERE name = 'Alice'"),
        // Values that may be ciphertext, and writes the plugin cannot read that have no parameters,
        // are left to the database's HMAC check.
        Arguments.of("default", "INSERT INTO users (name, ssn) VALUES ('a', DEFAULT)"),
        Arguments.of("expressionOfColumn", "UPDATE users SET ssn = upper(name)"),
        Arguments.of("columnReference", "UPDATE users SET ssn = name"),
        Arguments.of("subquery", "UPDATE users SET ssn = (SELECT ssn FROM staging LIMIT 1)"),
        Arguments.of("upsertExcluded",
            "INSERT INTO users (name, ssn) VALUES ('a', NULL) ON CONFLICT (name) DO UPDATE SET ssn = EXCLUDED.ssn"),
        Arguments.of("dataModifyingCte",
            "WITH w AS (INSERT INTO users (ssn) VALUES ('1') RETURNING id) SELECT * FROM w"),
        Arguments.of("multiStatement", "SELECT 1; INSERT INTO users (ssn) VALUES ('1')"),
        Arguments.of("copyFrom", "COPY users (ssn) FROM '/tmp/users.csv'"),
        Arguments.of("defaultValues", "INSERT INTO users DEFAULT VALUES"),
        Arguments.of("merge",
            "MERGE INTO users u USING staging s ON (u.id = s.id) WHEN MATCHED THEN UPDATE SET ssn = s.ssn"),
        Arguments.of("noColumnList", "INSERT INTO users VALUES (1, 'Alice', '123')"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("statementWritesThatPass")
  void test_statement_writeWithoutUnencryptableValue_reachesDriver(String id, String sql) throws Exception {
    stubEncryptedUsersSsn();

    List<LogRecord> warnings = captureWarnings(() -> assertTrue(executeChained("Statement.execute", sql)));

    assertTrue(warnings.isEmpty(), id + ": " + warnings.size());
  }

  /**
   * A ? in SQL passed directly to execute is not a parameter (PostgreSQL's JSONB operators use it),
   * so the parameter-mapping checks do not apply.
   */
  static Stream<Arguments> statementSqlWithQuestionMarks() {
    return Stream.of(
        Arguments.of("jsonbOperator", "UPDATE users SET name = 'x' WHERE tags ? 'vip'"),
        Arguments.of("noColumnList", "INSERT INTO users VALUES (?, ?, ?)"),
        Arguments.of("multiStatement", "SELECT 1; INSERT INTO users (ssn) VALUES (?)"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("statementSqlWithQuestionMarks")
  void test_statement_questionMarks_reachDriverWithoutWarning(String id, String sql) throws Exception {
    stubEncryptedUsersSsn();
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());

    List<LogRecord> warnings = captureWarnings(() -> assertTrue(executeChained("Statement.execute", sql)));

    assertTrue(warnings.isEmpty(), id + ": " + warnings.size());
  }

  @Test
  void test_statement_withoutClientConstants_readsNoMetadata() throws Exception {
    stubEncryptedUsersSsn();

    assertTrue(executeChained("Statement.executeQuery", "SELECT ssn FROM users WHERE name = 'Alice'"));
    assertTrue(executeChained("Statement.executeUpdate", "UPDATE users SET ssn = name"));

    verify(mockMetadataManager, never()).isColumnEncrypted(anyString(), anyString());
    verify(mockMetadataManager, never()).hasEncryptedColumns(anyString());
  }

  @Test
  void test_statement_initializesWithStatementConnection() throws Exception {
    stubEncryptedUsersSsn();

    executeChained("Statement.executeQuery", "SELECT 1");

    verify(mockUtility).ensureInitializedWithConnection(mockConnection);
  }

  @Test
  void test_statement_withoutParseContext_throws() throws Exception {
    SQLException e = assertThrows(SQLException.class, () -> plugin.execute(
        Object.class, SQLException.class, mockStatement, "Statement.execute", () -> null,
        "INSERT INTO users (ssn) VALUES ('1')"));

    assertTrue(e.getMessage().contains("sqlParser"), e.getMessage());
  }

  @Test
  void test_statement_executeBatchWithoutSql_reachesDriver() throws Exception {
    boolean[] called = {false};
    plugin.execute(Object.class, SQLException.class, mockStatement, "Statement.executeBatch", () -> {
      called[0] = true;
      return null;
    });

    assertTrue(called[0]);
  }

  @Test
  void test_preparedStatementExecuteWithSql_checksThatSql() throws Exception {
    stubEncryptedUsersSsn();
    prepareChained("SELECT * FROM users WHERE id = ?");

    assertThrows(SQLException.class, () -> executeChained(
        "PreparedStatement.executeUpdate", mockPreparedStatement, "UPDATE users SET ssn = '1'"));
  }

  @Test
  void test_prepare_literalIntoEncryptedColumn_throwsAndClosesEvenWhenNotStrict() throws Exception {
    stubEncryptedUsersSsn();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);

    SQLException e = assertThrows(SQLException.class,
        () -> prepareChained("INSERT INTO users (name, ssn) VALUES (?, '123-45-6789')"));

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("column ssn is written with a literal"), e.getMessage());
    assertFalse(e.getMessage().contains("123-45-6789"), e.getMessage());
  }

  @Test
  void test_prepare_upsertExcluded_encryptsBoundValue() throws Exception {
    stubEncryptedUsersSsn();

    assertEquals(mockPreparedStatement, prepareChained(
        "INSERT INTO users (name, ssn) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET ssn = EXCLUDED.ssn"));
    assertEquals(indexes(2), boundEncrypted(2));
    verify(mockPreparedStatement, never()).close();
  }

  static Stream<Arguments> preparedUnreadableWritesWithParameters() {
    return Stream.of(
        Arguments.of("dataModifyingCte",
            "WITH w AS (INSERT INTO users (name, ssn) VALUES (?, ?) RETURNING id) SELECT * FROM w"),
        Arguments.of("multiStatement", "SELECT 1; INSERT INTO users (name, ssn) VALUES (?, ?)"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("preparedUnreadableWritesWithParameters")
  void test_prepare_unreadableWriteWithParameters_strict_throws(String id, String sql) throws Exception {
    stubEncryptedUsersSsn();

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(sql));

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
  }

  @Test
  void test_prepare_insertSelectFromEncryptedColumn_isPrepared() throws Exception {
    stubEncryptedUsersSsn();

    assertEquals(mockPreparedStatement,
        prepareChained("INSERT INTO users (name, ssn) SELECT ?, ssn FROM users WHERE id = ?"));
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_subscribedMethods_containsSqlExecutionMethods() {
    Set<String> methods = plugin.getSubscribedMethods();

    for (String method : Arrays.asList(
        "Statement.execute", "Statement.executeQuery", "Statement.executeUpdate", "Statement.addBatch",
        "PreparedStatement.execute", "PreparedStatement.executeQuery", "PreparedStatement.executeUpdate",
        "CallableStatement.execute", "CallableStatement.executeQuery", "CallableStatement.executeUpdate")) {
      assertTrue(methods.contains(method), method);
    }
    // addBatch() of a prepared batch shares these names; keeping it out of the pipeline keeps batches fast.
    assertFalse(methods.contains("PreparedStatement.addBatch"));
    assertFalse(methods.contains("CallableStatement.addBatch"));
  }

  @Test
  void test_subscribedMethods_containsNewSetters() {
    Set<String> methods = plugin.getSubscribedMethods();

    for (String setter : Arrays.asList(
        "PreparedStatement.setNString",
        "PreparedStatement.setCharacterStream",
        "PreparedStatement.setNCharacterStream",
        "PreparedStatement.setAsciiStream",
        "PreparedStatement.setBinaryStream",
        "PreparedStatement.setClob",
        "PreparedStatement.setNClob",
        "PreparedStatement.setBlob",
        "PreparedStatement.setUnicodeStream",
        "PreparedStatement.setURL",
        "PreparedStatement.setArray",
        "PreparedStatement.setRef",
        "PreparedStatement.setRowId",
        "PreparedStatement.setSQLXML")) {
      assertTrue(methods.contains(setter), setter);
    }
  }

  @Test
  void test_subscribedMethods_containsExpectedMethods() {
    java.util.Set<String> methods = plugin.getSubscribedMethods();

    assertTrue(methods.contains("Connection.prepareStatement"));
    assertTrue(methods.contains("Connection.close"));
    assertTrue(methods.contains("PreparedStatement.close"));
    assertTrue(methods.contains("PreparedStatement.setString"));
    assertTrue(methods.contains("PreparedStatement.setInt"));
    assertTrue(methods.contains("ResultSet.getString"));
    assertTrue(methods.contains("ResultSet.getInt"));
    assertTrue(methods.contains("ResultSet.getObject"));
  }

  // ---------------------------------------------------------------------------------------------
  // Multi-table statements, bare and aliased columns, and executable comments.
  // ---------------------------------------------------------------------------------------------

  private void useMysqlDialect() {
    when(mockPluginService.getTargetDriverDialect())
        .thenReturn(new software.amazon.jdbc.targetdriverdialect.MysqlConnectorJTargetDriverDialect());
  }

  static Stream<Arguments> chainedMultiTableCases() {
    return Stream.of(
        Arguments.of("joinSecondTable",
            "UPDATE other o JOIN users u ON o.id = u.id SET o.note = ?, u.ssn = ? WHERE o.id = ?", 3,
            indexes(2)),
        Arguments.of("joinFirstTable",
            "UPDATE users u JOIN other o ON o.id = u.id SET o.ssn = ?, u.ssn = ? WHERE o.id = ?", 3,
            indexes(2)),
        Arguments.of("comma", "UPDATE other o, users u SET u.ssn = ? WHERE o.id = u.id", 1,
            indexes(1)),
        Arguments.of("tableNames",
            "UPDATE other JOIN users ON other.id = users.id SET users.ssn = ?", 1, indexes(1)),
        Arguments.of("parenthesizedJoin",
            "UPDATE other o JOIN (users u JOIN things t ON u.id = t.id) ON o.id = u.id SET u.ssn = ?",
            1, indexes(1)),
        Arguments.of("parenthesizedComma", "UPDATE other o, (users u) SET u.ssn = ? WHERE o.id = u.id",
            1, indexes(1)),
        Arguments.of("bareAnnotation",
            "UPDATE other o JOIN users u ON o.id = u.id SET u.ssn = /*@encrypt:ssn*/ ? WHERE o.id = ?",
            2, indexes(1)),
        Arguments.of("aliasAnnotation",
            "SELECT * FROM users u WHERE lower(u.ssn) = /*@encrypt:u.ssn*/ ?", 1, indexes(1)),
        Arguments.of("selectJoinQualifier",
            "SELECT * FROM other o JOIN users u ON o.id = u.id WHERE u.ssn = ?", 1, indexes(1)),
        Arguments.of("selectJoinOtherQualifier",
            "SELECT * FROM users u JOIN other o ON o.id = u.id WHERE o.ssn = ?", 1, indexes()),
        // Columns whose table is not certain are not encrypted.
        Arguments.of("selectJoinUnqualified",
            "SELECT * FROM other o JOIN users u ON o.id = u.id WHERE ssn = ?", 1, indexes()),
        Arguments.of("selectDerivedTable",
            "SELECT * FROM (SELECT * FROM users) d WHERE d.ssn = ?", 1, indexes()),
        Arguments.of("selectCommonTableExpression",
            "WITH d AS (SELECT * FROM users) SELECT * FROM d WHERE ssn = ?", 1, indexes()),
        Arguments.of("selectBareAnnotationSeveralTables",
            "SELECT * FROM other o JOIN users u ON o.id = u.id WHERE lower(u.ssn) = /*@encrypt:ssn*/ ?",
            1, indexes()));
  }

  static Stream<Arguments> chainedUncertainWriteCases() {
    return Stream.of(
        Arguments.of("unqualifiedSet",
            "UPDATE other o JOIN users u ON o.id = u.id SET ssn = ? WHERE o.id = 1"),
        Arguments.of("bareAnnotationInExpression",
            "UPDATE other o JOIN users u ON o.id = u.id SET o.note = lower(/*@encrypt:ssn*/ ?)"),
        Arguments.of("aliasesDifferingInCase",
            "UPDATE users a JOIN other A ON a.id = A.id SET a.ssn = ?"),
        Arguments.of("annotationOverridingEncryptedColumn",
            "INSERT INTO users (ssn) SELECT /*@encrypt:o.ssn*/ ? FROM other o"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("chainedUncertainWriteCases")
  void test_chained_writeColumnWithUncertainTable_strict_throws(String id, String sql) throws Exception {
    stubEncryptedUsersSsn();
    useMysqlDialect();

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(sql), id);

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertTrue(e.getMessage().contains("encryptionFailOnUnmappedParameter"), e.getMessage());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("chainedUncertainWriteCases")
  void test_chained_writeColumnWithUncertainTable_nonStrict_warnsAndDoesNotEncrypt(String id, String sql)
      throws Exception {
    stubEncryptedUsersSsn();
    useMysqlDialect();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);

    List<LogRecord> warnings = captureWarnings(() -> {
      assertEquals(mockPreparedStatement, prepareChained(sql));
      assertEquals(indexes(), boundEncrypted(1), id);
    });

    assertEquals(1, warnings.size(), id);
  }


  static Stream<Arguments> chainedExecutableCommentCases() {
    return Stream.of(
        Arguments.of("versioned", "UPDATE users SET /*!50000 name = ?, */ ssn = ? WHERE id = ?"),
        Arguments.of("unversioned", "UPDATE users SET /*! name = ?, */ ssn = ? WHERE id = ?"),
        Arguments.of("mariadb", "UPDATE users SET /*M!100100 name = ?, */ ssn = ? WHERE id = ?"),
        Arguments.of("insert", "INSERT INTO users (id, ssn) VALUES (? /*!50000 + ? */, ?)"),
        Arguments.of("encryptedSecondTable",
            "UPDATE other o JOIN users u ON o.id = u.id SET /*!50000 o.note = ?, */ u.ssn = ?"),
        Arguments.of("annotationOnly",
            "UPDATE other SET /*!50000 a = ?, */ b = /*@encrypt:users.ssn*/ ? WHERE id = ?"),
        Arguments.of("unparsed", "UPDATE users SET ssn = /*!50000 ? */ WHERE id = ?"),
        Arguments.of("onlyPlaceholderInComment",
            "UPDATE users SET ssn = COALESCE(/*!?,*/ ssn) WHERE id = 1"),
        Arguments.of("selectWithAnnotation",
            "SELECT * FROM users WHERE /*!50000 id = ? AND */ ssn = /*@encrypt:users.ssn*/ ?"),
        Arguments.of("bareAnnotation",
            "INSERT INTO other (a, b) SELECT /*!50000 ?, */ id, name FROM users"
                + " WHERE ssn = /*@encrypt:ssn*/ ?"),
        Arguments.of("structureOnly",
            "UPDATE users SET nickname /*!12345 = nickname, ssn */ = ? WHERE id = 1"),
        Arguments.of("columnListStructure", "INSERT INTO users (name /*!, ssn */) VALUES (?, ?)"),
        Arguments.of("tableOnlyInComment", "UPDATE other SET a = ? /*!50000 , users.ssn = ? */"),
        Arguments.of("tableInSubquery",
            "SELECT * FROM other WHERE uid IN (SELECT id FROM users WHERE ssn = ?) /*! AND x = ? */"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("chainedExecutableCommentCases")
  void test_chained_executableComment_throwsAndClosesEvenWhenNotStrict(String id, String sql)
      throws Exception {
    stubEncryptedUsersSsn();
    useMysqlDialect();
    when(mockUtility.isFailOnUnmappedParameter()).thenReturn(false);

    SQLException e = assertThrows(SQLException.class, () -> prepareChained(sql), id);

    verify(mockPreparedStatement).close();
    assertTrue(e.getMessage().contains("users"), e.getMessage());
    assertTrue(e.getMessage().contains("executable comment"), e.getMessage());
    assertFalse(e.getMessage().contains(sql), e.getMessage());
  }

  @Test
  void test_chained_executableCommentOnTableWithoutEncryptedColumns_isPrepared() throws Exception {
    stubEncryptedUsersSsn();
    useMysqlDialect();

    assertEquals(mockPreparedStatement,
        prepareChained("UPDATE other SET /*!50000 name = ?, */ note = ? WHERE id = ?"));
    assertEquals(indexes(), boundEncrypted(3));
    verify(mockPreparedStatement, never()).close();
  }

  @Test
  void test_chained_executableCommentWithoutPlaceholder_encrypts() throws Exception {
    stubEncryptedUsersSsn();
    useMysqlDialect();

    assertEquals(mockPreparedStatement,
        prepareChained("UPDATE /*!50000 LOW_PRIORITY */ users SET ssn = ? WHERE id = ?"));
    assertEquals(indexes(1), boundEncrypted(2));
  }

  @Test
  void test_chained_executableCommentForPostgres_isAnOrdinaryComment() throws Exception {
    stubEncryptedUsersSsn();
    when(mockPluginService.getTargetDriverDialect()).thenReturn(new PgTargetDriverDialect());

    assertEquals(mockPreparedStatement,
        prepareChained("UPDATE users SET /*! name = ?, */ ssn = ? WHERE id = ?"));
    // The PostgreSQL dialect does not bind ciphertext with setBytes, so pass-through is checked.
    Set<Integer> passedThrough = new TreeSet<>();
    for (int i = 1; i <= 2; i++) {
      final int index = i;
      plugin.execute(Void.class, SQLException.class, mockPreparedStatement,
          "PreparedStatement.setString", () -> {
            passedThrough.add(index);
            return null;
          }, i, "v" + i);
    }
    assertEquals(indexes(2), passedThrough);
  }
}
