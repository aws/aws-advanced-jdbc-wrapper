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

package software.amazon.jdbc.plugin.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.net.MalformedURLException;
import java.net.URL;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.TimeZone;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.WrapperUtils;

@SuppressWarnings("unchecked")
public class CachedResultSetTest {
  private CachedResultSet testResultSet;
  @Mock
  ResultSet mockResultSet;
  @Mock
  ResultSetMetaData mockResultSetMetadata;
  private AutoCloseable closeable;
  private static final Calendar estCal = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));
  private TimeZone defaultTimeZone;

  // Column values: label, name, typeName, type, displaySize, precision, tableName,
  // scale, schemaName, isAutoIncrement, isCaseSensitive, isCurrency, isDefinitelyWritable,
  // isNullable, isReadOnly, isSearchable, isSigned, isWritable
  private static final Object[][] testColumnMetadata = {
      {"fieldNull", "fieldNull", "String", Types.VARCHAR, 10, 2, "table", 1, "public", false, false, false, false, 1,
          true, true, false, false},
      {"fieldInt", "fieldInt", "Integer", Types.INTEGER, 10, 2, "table", 1, "public", true, false, false, false, 0,
          false, true, true, true},
      {"fieldString", "fieldString", "String", Types.VARCHAR, 10, 2, "table", 1, "public", false, false, false, false,
          0, false, true, false, true},
      {"fieldBoolean", "fieldBoolean", "Boolean", Types.BOOLEAN, 10, 2, "table", 1, "public", false, false, false,
          false, 0, false, true, false, true},
      {"fieldByte", "fieldByte", "Byte", Types.TINYINT, 10, 2, "table", 1, "public", false, false, false, false, 1,
          true, true, false, false},
      {"fieldShort", "fieldShort", "Short", Types.SMALLINT, 10, 2, "table", 1, "public", false, false, false, false,
          1, true, true, false, false},
      {"fieldLong", "fieldLong", "Long", Types.BIGINT, 10, 2, "table", 1, "public", false, false, false, false, 1,
          false, true, false, false},
      {"fieldFloat", "fieldFloat", "Float", Types.REAL, 10, 2, "table", 1, "public", false, false, false, false, 0,
          true, true, false, false},
      {"fieldDouble", "fieldDouble", "Double", Types.DOUBLE, 10, 2, "table", 1, "public", false, false, false, false,
          1, true, true, false, false},
      {"fieldBigDecimal", "fieldBigDecimal", "BigDecimal", Types.DECIMAL, 10, 2, "table", 1, "public", false, false,
          false, false, 0, true, true, false, false},
      {"fieldDate", "fieldDate", "Date", Types.DATE, 10, 2, "table", 1, "public", false, false, false, false, 1, true,
          true, false, false},
      {"fieldTime", "fieldTime", "Time", Types.TIME, 10, 2, "table", 1, "public", false, false, false, false, 1, true,
          true, false, false},
      {"fieldDateTime", "fieldDateTime", "Timestamp", Types.TIMESTAMP, 10, 2, "table", 1, "public", false, false,
          false, false, 0, true, true, false, false},
      {"fieldSqlXml", "fieldSqlXml", "SqlXml", Types.SQLXML, 100, 1, "table", 1, "public", false, false, false, false,
          0, true, true, false, false}
  };

  private static final Object[][] testColumnValues = {
      {null, null},
      {1, 123456},
      {"John Doe", "Tony Stark"},
      {true, false},
      {(byte) 100, (byte) 70}, // Letter d and F in ASCII
      {(short) 55, (short) 135},
      {2 ^ 33L, -2 ^ 35L},
      {3.14159f, -233.14159f},
      {2345.23345d, -2344355.4543d},
      {new BigDecimal("15.33"), new BigDecimal("-12.45")},
      {Date.valueOf("2025-03-15"), Date.valueOf("1102-01-15")},
      {Time.valueOf("22:54:00"), Time.valueOf("01:10:00")},
      {Timestamp.valueOf("2025-03-15 22:54:00"), Timestamp.valueOf("1950-01-18 21:50:05")},
      {new CachedSQLXML("<root><item>A</item></root>"), new CachedSQLXML("<root><element1>Value "
          + "A</element1><element2>Value B</element2></root>")}
  };

  private void mockGetMetadataFields(int column, int testMetadataCol) throws SQLException {
    when(mockResultSetMetadata.getCatalogName(column)).thenReturn("");
    when(mockResultSetMetadata.getColumnClassName(column)).thenReturn("MyClass" + testMetadataCol);
    when(mockResultSetMetadata.getColumnLabel(column)).thenReturn((String) testColumnMetadata[testMetadataCol][0]);
    when(mockResultSetMetadata.getColumnName(column)).thenReturn((String) testColumnMetadata[testMetadataCol][1]);
    when(mockResultSetMetadata.getColumnTypeName(column)).thenReturn((String) testColumnMetadata[testMetadataCol][2]);
    when(mockResultSetMetadata.getColumnType(column)).thenReturn((Integer) testColumnMetadata[testMetadataCol][3]);
    when(mockResultSetMetadata.getColumnDisplaySize(column))
        .thenReturn((Integer) testColumnMetadata[testMetadataCol][4]);
    when(mockResultSetMetadata.getPrecision(column)).thenReturn((Integer) testColumnMetadata[testMetadataCol][5]);
    when(mockResultSetMetadata.getTableName(column)).thenReturn((String) testColumnMetadata[testMetadataCol][6]);
    when(mockResultSetMetadata.getScale(column)).thenReturn((Integer) testColumnMetadata[testMetadataCol][7]);
    when(mockResultSetMetadata.getSchemaName(column)).thenReturn((String) testColumnMetadata[testMetadataCol][8]);
    when(mockResultSetMetadata.isAutoIncrement(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][9]);
    when(mockResultSetMetadata.isCaseSensitive(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][10]);
    when(mockResultSetMetadata.isCurrency(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][11]);
    when(mockResultSetMetadata.isDefinitelyWritable(column))
        .thenReturn((Boolean) testColumnMetadata[testMetadataCol][12]);
    when(mockResultSetMetadata.isNullable(column)).thenReturn((Integer) testColumnMetadata[testMetadataCol][13]);
    when(mockResultSetMetadata.isReadOnly(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][14]);
    when(mockResultSetMetadata.isSearchable(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][15]);
    when(mockResultSetMetadata.isSigned(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][16]);
    when(mockResultSetMetadata.isWritable(column)).thenReturn((Boolean) testColumnMetadata[testMetadataCol][17]);
  }

  @BeforeEach
  void setUp() {
    closeable = MockitoAnnotations.openMocks(this);
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
    defaultTimeZone = TimeZone.getDefault();
  }

  @AfterEach
  void cleanUp() {
    TimeZone.setDefault(defaultTimeZone);
  }

  void setUpDefaultTestResultSet() throws SQLException {
    // Create the default CachedResultSet for testing
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(testColumnMetadata.length);
    for (int i = 0; i < testColumnMetadata.length; i++) {
      mockGetMetadataFields(1 + i, i);
      when(mockResultSet.getObject(1 + i)).thenReturn(testColumnValues[i][0], testColumnValues[i][1]);
    }
    when(mockResultSet.next()).thenReturn(true, true, false);
    testResultSet = new CachedResultSet(mockResultSet);
  }

  private void verifyDefaultMetadata(ResultSet rs) throws SQLException {
    ResultSetMetaData md = rs.getMetaData();
    for (int i = 0; i < md.getColumnCount(); i++) {
      assertEquals("", md.getCatalogName(i + 1));
      assertEquals("MyClass" + i, md.getColumnClassName(i + 1));
      assertEquals(testColumnMetadata[i][0], md.getColumnLabel(i + 1));
      assertEquals(testColumnMetadata[i][1], md.getColumnName(i + 1));
      assertEquals(testColumnMetadata[i][2], md.getColumnTypeName(i + 1));
      assertEquals(testColumnMetadata[i][3], md.getColumnType(i + 1));
      assertEquals(testColumnMetadata[i][4], md.getColumnDisplaySize(i + 1));
      assertEquals(testColumnMetadata[i][5], md.getPrecision(i + 1));
      assertEquals(testColumnMetadata[i][6], md.getTableName(i + 1));
      assertEquals(testColumnMetadata[i][7], md.getScale(i + 1));
      assertEquals(testColumnMetadata[i][8], md.getSchemaName(i + 1));
      assertEquals(testColumnMetadata[i][9], md.isAutoIncrement(i + 1));
      assertEquals(testColumnMetadata[i][10], md.isCaseSensitive(i + 1));
      assertEquals(testColumnMetadata[i][11], md.isCurrency(i + 1));
      assertEquals(testColumnMetadata[i][12], md.isDefinitelyWritable(i + 1));
      assertEquals(testColumnMetadata[i][13], md.isNullable(i + 1));
      assertEquals(testColumnMetadata[i][14], md.isReadOnly(i + 1));
      assertEquals(testColumnMetadata[i][15], md.isSearchable(i + 1));
      assertEquals(testColumnMetadata[i][16], md.isSigned(i + 1));
      assertEquals(testColumnMetadata[i][17], md.isWritable(i + 1));
    }
  }

  private void verifyDefaultRow(ResultSet rs, int row) throws SQLException {
    assertFalse(rs.wasNull());
    assertNull(rs.getObject(1)); // fieldNull
    assertEquals(1, rs.findColumn("fieldNull"));
    assertTrue(rs.wasNull());
    assertEquals((int) testColumnValues[1][row], rs.getInt(2)); // fieldInt
    assertFalse(rs.wasNull());
    assertEquals((int) testColumnValues[1][row], rs.getInt("fieldInt"));
    assertEquals(2, rs.findColumn("fieldInt"));
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[2][row], rs.getString(3)); // fieldString
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[2][row], rs.getString("fieldString"));
    assertEquals(3, rs.findColumn("fieldString"));
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[3][row], rs.getBoolean(4)); // fieldBoolean
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[3][row], rs.getBoolean("fieldBoolean"));
    assertEquals(4, rs.findColumn("fieldBoolean"));
    assertFalse(rs.wasNull());
    assertEquals((byte) testColumnValues[4][row], rs.getByte(5)); // fieldByte
    assertFalse(rs.wasNull());
    assertEquals((byte) testColumnValues[4][row], rs.getByte("fieldByte"));
    assertEquals(5, rs.findColumn("fieldByte"));
    assertFalse(rs.wasNull());
    assertEquals((short) testColumnValues[5][row], rs.getShort(6)); // fieldShort
    assertFalse(rs.wasNull());
    assertEquals((short) testColumnValues[5][row], rs.getShort("fieldShort"));
    assertEquals(6, rs.findColumn("fieldShort"));
    assertFalse(rs.wasNull());
    assertNull(rs.getObject("fieldNull"));
    assertTrue(rs.wasNull());
    assertEquals((Long) testColumnValues[6][row], rs.getLong(7)); // fieldLong
    assertFalse(rs.wasNull());
    assertEquals((Long) testColumnValues[6][row], rs.getLong("fieldLong"));
    assertEquals(7, rs.findColumn("fieldLong"));
    assertFalse(rs.wasNull());
    assertEquals((float) testColumnValues[7][row], rs.getFloat(8), 0); // fieldFloat
    assertFalse(rs.wasNull());
    assertEquals((float) testColumnValues[7][row], rs.getFloat("fieldFloat"), 0);
    assertEquals(8, rs.findColumn("fieldFloat"));
    assertFalse(rs.wasNull());
    assertEquals((double) testColumnValues[8][row], rs.getDouble(9));  // fieldDouble
    assertFalse(rs.wasNull());
    assertEquals((double) testColumnValues[8][row], rs.getDouble("fieldDouble"));
    assertEquals(9, rs.findColumn("fieldDouble"));
    assertFalse(rs.wasNull());
    assertEquals(0, rs.getBigDecimal(10).compareTo((BigDecimal) testColumnValues[9][row])); // fieldBigDecimal
    assertFalse(rs.wasNull());
    assertEquals(0, rs.getBigDecimal("fieldBigDecimal").compareTo((BigDecimal) testColumnValues[9][row]));
    assertEquals(10, rs.findColumn("fieldBigDecimal"));
    assertFalse(rs.wasNull());
    assertNull(rs.getObject(1)); // fieldNull
    assertTrue(rs.wasNull());
    assertEquals(testColumnValues[10][row], rs.getDate(11)); // fieldDate
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[10][row], rs.getDate("fieldDate"));
    assertEquals(11, rs.findColumn("fieldDate"));
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[11][row], rs.getTime(12)); // fieldTime
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[11][row], rs.getTime("fieldTime"));
    assertEquals(12, rs.findColumn("fieldTime"));
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[12][row], rs.getTimestamp(13)); // fieldDateTime
    assertFalse(rs.wasNull());
    assertEquals(testColumnValues[12][row], rs.getTimestamp("fieldDateTime"));
    assertEquals(13, rs.findColumn("fieldDateTime"));
    assertFalse(rs.wasNull());
    String sqlXmlString = ((SQLXML) testColumnValues[13][row]).getString();
    assertEquals(sqlXmlString, rs.getSQLXML(14).getString()); // fieldSqlXml
    assertFalse(rs.wasNull());
    assertEquals(sqlXmlString, rs.getSQLXML("fieldSqlXml").getString());
    assertEquals(14, rs.findColumn("fieldSqlXml"));
    assertFalse(rs.wasNull());
    verifyNonexistingField(rs);
  }

  private void verifyNonexistingField(ResultSet rs) {
    try {
      rs.getObject("nonExistingField");
      throw new IllegalStateException("Expected an exception due to column doesn't exist");
    } catch (SQLException e) {
      // Expected an exception if the column doesn't exist
    }
    try {
      rs.findColumn("nonExistingField");
      throw new IllegalStateException("Expected an exception due to column doesn't exist");
    } catch (SQLException e) {
      // Expected an exception if the column doesn't exist
    }
  }

  @Test
  void test_duplicate_column_labels_round_trip() throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(2);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("id");
    when(mockResultSetMetadata.getColumnLabel(2)).thenReturn("id");
    when(mockResultSet.next()).thenReturn(true, false);
    when(mockResultSet.getObject(1)).thenReturn(10);
    when(mockResultSet.getObject(2)).thenReturn(20);
    final CachedResultSet source = new CachedResultSet(mockResultSet);

    try (ResultSet decoded = CachedResultSet.deserializeFromByteArray(source.serializeIntoByteArray())) {
      assertTrue(decoded.next());
      assertEquals(10, decoded.getInt(1));
      assertEquals(20, decoded.getInt(2));
      assertEquals(10, decoded.getInt("id"));
      assertThrows(SQLException.class, () -> decoded.getInt(3));
    }
  }

  @Test
  void test_oversized_metadata_array_is_rejected() throws SQLException {
    setUpDefaultTestResultSet();
    final byte[] data = new CachedResultSet(testResultSet).serializeIntoByteArray();

    // After the Field[] class name come: serialVersionUID (8), flags (1), field count (2),
    // end-of-annotation (1), null superclass (1), then the array length.
    final byte[] name = "[Lsoftware.amazon.jdbc.plugin.cache.CachedResultSetMetaData$Field;"
        .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    int lengthOffset = -1;
    for (int i = 0; i + name.length <= data.length && lengthOffset < 0; i++) {
      if (java.util.Arrays.equals(java.util.Arrays.copyOfRange(data, i, i + name.length), name)) {
        lengthOffset = i + name.length + 13;
      }
    }
    assertTrue(lengthOffset > 0);
    java.nio.ByteBuffer.wrap(data).putInt(lengthOffset, Integer.MAX_VALUE);

    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(data));
  }

  @Test
  void test_oversized_cell_array_is_rejected() throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("value");
    when(mockResultSet.next()).thenReturn(true, false);
    when(mockResultSet.getObject(1)).thenReturn(new byte[]{1});
    final byte[] data = new CachedResultSet(mockResultSet).serializeIntoByteArray();
    // The entry ends with the cell, and a serialized byte array ends with its length and contents.
    java.nio.ByteBuffer.wrap(data).putInt(data.length - Integer.BYTES - 1, Integer.MAX_VALUE);

    // Cells are decoded when the entry is read, so the entry is refused and the plugin falls back.
    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(data));
  }

  @Test
  void test_deeply_nested_cell_uses_configured_limit() throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("value");
    when(mockResultSet.next()).thenReturn(true, false);
    Object value = "leaf";
    for (int i = 0; i < 21; i++) {
      value = new Object[]{value};
    }
    when(mockResultSet.getObject(1)).thenReturn(value);
    final CacheDeserializationConfig defaultConfig = CacheDeserializationConfig.STRICT;
    final CacheDeserializationConfig raisedLimit = new CacheDeserializationConfig(false, false, 64);
    // A writer with the default limit refuses the value; one with a raised limit caches it.
    assertThrows(SQLException.class, () -> new CachedResultSet(mockResultSet, defaultConfig).serializeIntoByteArray());
    when(mockResultSet.next()).thenReturn(true, false);
    final byte[] data = new CachedResultSet(mockResultSet, raisedLimit).serializeIntoByteArray();
    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(data, defaultConfig));

    final CachedResultSet accepted =
        (CachedResultSet) CachedResultSet.deserializeFromByteArray(data, raisedLimit);
    assertTrue(accepted.next());
    assertTrue(accepted.getObject(1) instanceof Object[]);
  }

  @Test
  void test_truncated_result_cannot_fit_all_cell_lengths() throws SQLException {
    final AtomicInteger rows = new AtomicInteger(600);
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("id");
    when(mockResultSet.next()).thenAnswer(call -> rows.getAndDecrement() > 0);
    when(mockResultSet.getObject(1)).thenReturn(1);
    final byte[] data = new CachedResultSet(mockResultSet).serializeIntoByteArray();
    // The 600 cell lengths alone need 2,400 bytes.
    final byte[] truncated = Arrays.copyOf(data, 2048);
    final SQLException error = assertThrows(
        SQLException.class, () -> CachedResultSet.deserializeFromByteArray(truncated));
    assertEquals(Messages.get("CachedResultSet.invalidDimensions"), error.getMessage());
  }

  @Test
  void test_truncated_result_cannot_fit_value_length() throws SQLException {
    final AtomicInteger rows = new AtomicInteger(1);
    final char[] value = new char[4000];
    Arrays.fill(value, 'x');
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("id");
    when(mockResultSet.next()).thenAnswer(call -> rows.getAndDecrement() > 0);
    when(mockResultSet.getObject(1)).thenReturn(new String(value));
    final byte[] data = new CachedResultSet(mockResultSet).serializeIntoByteArray();
    // The value alone is longer than half of the entry.
    final byte[] truncated = Arrays.copyOf(data, data.length / 2);
    final SQLException error = assertThrows(
        SQLException.class, () -> CachedResultSet.deserializeFromByteArray(truncated));
    assertEquals(Messages.get("CachedResultSet.invalidDimensions"), error.getMessage());
  }

  @Test
  void test_relative_past_last_row_does_not_wrap() throws SQLException {
    final AtomicInteger rows = new AtomicInteger(2);
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("id");
    when(mockResultSet.next()).thenAnswer(call -> rows.getAndDecrement() > 0);
    when(mockResultSet.getObject(1)).thenReturn(1);
    final CachedResultSet cached = new CachedResultSet(mockResultSet);
    assertTrue(cached.next());
    assertTrue(cached.next());
    assertFalse(cached.relative(Integer.MAX_VALUE));
    assertTrue(cached.isAfterLast());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 4097})
  void test_zero_column_result_round_trip(int rowCount) throws SQLException {
    final AtomicInteger remaining = new AtomicInteger(rowCount);
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(0);
    when(mockResultSet.next()).thenAnswer(call -> remaining.getAndDecrement() > 0);
    final CachedResultSet source = new CachedResultSet(mockResultSet);
    final byte[] data = source.serializeIntoByteArray();
    final CachedResultSet decoded = (CachedResultSet) CachedResultSet.deserializeFromByteArray(data);

    assertEquals(0, decoded.getMetaData().getColumnCount());
    assertTrue(decoded.isBeforeFirst());
    assertEquals(rowCount > 0, decoded.last());
    assertEquals(rowCount, decoded.getRow());
    if (rowCount > 0) {
      assertTrue(decoded.isLast());
      assertThrows(SQLException.class, () -> decoded.getObject(1));
      assertThrows(SQLException.class, () -> decoded.getObject(-1));
      assertFalse(decoded.relative(Integer.MAX_VALUE));
      assertTrue(decoded.isAfterLast());
      assertTrue(decoded.previous());
      assertEquals(rowCount, decoded.getRow());
    }
    assertFalse(decoded.next());
    decoded.beforeFirst();
    for (int row = 1; row <= rowCount; row++) {
      assertTrue(decoded.next());
      assertEquals(row, decoded.getRow());
    }
    assertFalse(decoded.next());
    assertArrayEquals(data, decoded.serializeIntoByteArray());
    // The row count alone represents all zero-column rows in both directions.
    assertTrue(source.rows.isEmpty());
    assertTrue(decoded.rows.isEmpty());
  }

  @Test
  void test_cells_smaller_than_a_serialized_null_are_rejected() throws Exception {
    final byte[][] zeroLengthCells = new byte[1000][];
    Arrays.fill(zeroLengthCells, new byte[0]);
    final byte[] cellWithoutStreamHeader = {0, 0, 0, 0, 0x70};
    for (byte[] entry : new byte[][] {entryWithCells(zeroLengthCells), entryWithCells(cellWithoutStreamHeader)}) {
      final SQLException error = assertThrows(
          SQLException.class, () -> CachedResultSet.deserializeFromByteArray(entry));
      assertEquals(Messages.get("CachedResultSet.invalidDimensions"), error.getMessage());
    }
  }

  @Test
  void test_only_array_backed_collections_are_deserialized() throws Exception {
    final ArrayList<String> list = new ArrayList<>(Arrays.asList("a", null));
    final HashMap<String, String> map = new HashMap<>();
    map.put("k", null);
    assertEquals(list, readCell(serialize(list)));
    assertEquals(map, readCell(serialize(map)));
    assertThrows(SQLException.class, () -> readCell(serialize(new LinkedList<>(list))));
    assertThrows(SQLException.class, () -> readCell(serialize(new TreeSet<>(Arrays.asList("a")))));
  }

  @Test
  void test_small_max_depth_still_reads_entries() throws Exception {
    final CacheDeserializationConfig shallow = new CacheDeserializationConfig(false, false, 1);
    final ResultSet decoded = CachedResultSet.deserializeFromByteArray(entryWithCells(serialize("hi")), shallow);
    assertTrue(decoded.next());
    assertEquals("hi", decoded.getObject(1));
  }

  @Test
  void test_cell_that_fails_while_rebuilding_throws_sql_exception() throws Exception {
    final ArrayList<Object> list = new ArrayList<>();
    final HashSet<Object> set = new HashSet<>();
    set.add(list); // added while empty, so writing never hashes the cycle
    list.add(list);
    final SQLException selfReference = assertThrows(SQLException.class, () -> readCell(serialize(set)));
    assertTrue(selfReference.getCause() instanceof StackOverflowError);

    final byte[] date = serialize(java.time.LocalDate.of(2024, 5, 17));
    // java.time.Ser writes a LocalDate as type byte 3, int year, byte month, byte day, then the end-of-data marker.
    date[date.length - 3] = 13;
    final SQLException outOfRange = assertThrows(SQLException.class, () -> readCell(date));
    assertTrue(outOfRange.getCause() instanceof java.time.DateTimeException);
  }

  @Test
  void test_entry_that_fails_while_rebuilding_throws_sql_exception() throws Exception {
    final ArrayList<Object> list = new ArrayList<>();
    final HashSet<Object> set = new HashSet<>();
    set.add(list); // added while empty, so writing never hashes the cycle
    list.add(list);
    // An entry that is a self-referencing set instead of a column description.
    final SQLException error = assertThrows(
        SQLException.class, () -> CachedResultSet.deserializeFromByteArray(serialize(set)));
    assertTrue(error.getCause() instanceof StackOverflowError);
  }

  @Test
  void test_read_only_and_empty_collections_are_cached() throws Exception {
    final Object[] values = {
        java.util.Collections.unmodifiableMap(
            new java.util.LinkedHashMap<>(java.util.Collections.singletonMap("k", "v"))),
        java.util.Collections.unmodifiableList(new ArrayList<>(Arrays.asList("a", "b"))),
        java.util.Collections.unmodifiableSet(new HashSet<>(Arrays.asList("a"))),
        java.util.Collections.emptyMap(), java.util.Collections.emptyList(), java.util.Collections.emptySet()};
    for (Object value : values) {
      assertEquals(value, readCellFromWriter(value), value.getClass().getName());
    }
    // The wrapped collection is still checked on its own.
    final Object wrappedLinkedList = java.util.Collections.unmodifiableList(new LinkedList<>(Arrays.asList("a")));
    assertThrows(SQLException.class, () -> readCell(serialize(wrappedLinkedList)));
  }

  @Test
  void test_primitive_array_longer_than_its_bytes_is_rejected() throws Exception {
    final byte[] cell = serialize(new long[] {1});
    // A serialized long[] ends with its four-byte length and eight bytes per element.
    final java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(cell);
    assertEquals(1, buffer.getInt(cell.length - 12));
    // As many elements as the cell has bytes, but each element needs eight.
    buffer.putInt(cell.length - 12, cell.length);
    final SQLException error = assertThrows(SQLException.class, () -> readCell(cell));
    assertTrue(error.getCause() instanceof java.io.InvalidClassException, String.valueOf(error.getCause()));
  }

  @Test
  void test_nested_arrays_share_one_budget() throws Exception {
    final byte[] cell = serialize(new Object[] {new Object[0], new Object[0]});
    // Each inner array is a new-array marker, a reference to the outer class, and a four-byte length.
    assertEquals(0x75, cell[cell.length - 20]);
    assertEquals(0x75, cell[cell.length - 10]);
    final java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(cell);
    // Each length alone fits in the cell; together they do not.
    buffer.putInt(cell.length - 14, cell.length - 2);
    buffer.putInt(cell.length - 4, cell.length - 2);
    final SQLException error = assertThrows(SQLException.class, () -> readCell(cell));
    assertTrue(error.getCause() instanceof java.io.InvalidClassException, String.valueOf(error.getCause()));
  }

  @Test
  void test_small_collections_still_read() throws Exception {
    final ArrayList<Object> maps = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      final HashMap<String, String> map = new HashMap<>();
      map.put("k" + i, null);
      maps.add(map);
    }
    maps.add(new HashSet<>(Arrays.asList("only")));
    assertEquals(maps, readCell(serialize(maps)));
  }

  static class LinkageFailingValue implements Serializable {
    private static final long serialVersionUID = 1L;

    private void readObject(java.io.ObjectInputStream in) throws IOException, ClassNotFoundException {
      in.defaultReadObject();
      throw new NoClassDefFoundError("a class this value depends on is missing");
    }
  }

  @Test
  void test_linkage_error_while_rebuilding_throws_sql_exception() throws Exception {
    WrapperUtils.skipWrappingForClasses.add(LinkageFailingValue.class);
    try {
      final byte[] value = serialize(new LinkageFailingValue());
      final SQLException inCell = assertThrows(SQLException.class, () -> readCell(value));
      assertTrue(inCell.getCause() instanceof NoClassDefFoundError);
      final SQLException asEntry = assertThrows(
          SQLException.class, () -> CachedResultSet.deserializeFromByteArray(value));
      assertTrue(asEntry.getCause() instanceof NoClassDefFoundError);
    } finally {
      WrapperUtils.skipWrappingForClasses.remove(LinkageFailingValue.class);
    }
  }

  @Test
  void test_value_that_refers_back_to_itself_is_rejected() throws Exception {
    final ArrayList<Object> list = new ArrayList<>();
    list.add(list);
    final SQLException inCell = assertThrows(SQLException.class, () -> readCell(serialize(list)));
    assertTrue(inCell.getCause() instanceof java.io.InvalidObjectException, String.valueOf(inCell.getCause()));
    final SQLException asEntry = assertThrows(
        SQLException.class, () -> CachedResultSet.deserializeFromByteArray(serialize(list)));
    assertTrue(asEntry.getCause() instanceof java.io.InvalidObjectException, String.valueOf(asEntry.getCause()));
  }

  @Test
  void test_get_string_of_lists_that_contain_each_other_throws_sql_exception() throws Exception {
    // ArrayList.toString prints a list that holds itself directly as "(this Collection)", but not a longer cycle.
    // The cycle sits below the top-level value, so reading it unshared still succeeds.
    final ArrayList<Object> first = new ArrayList<>();
    final ArrayList<Object> second = new ArrayList<>();
    first.add(second);
    second.add(first);
    final ArrayList<Object> top = new ArrayList<>(Arrays.asList(first));
    final ResultSet decoded = CachedResultSet.deserializeFromByteArray(entryWithCells(serialize(top)));
    assertTrue(decoded.next());
    final SQLException error = assertThrows(SQLException.class, () -> decoded.getString(1));
    assertTrue(error.getCause() instanceof StackOverflowError, String.valueOf(error.getCause()));
  }

  @Test
  void test_cells_this_reader_cannot_use_make_the_entry_a_miss() throws Exception {
    // A value an older writer cached, and a value deeper than this connection allows.
    final byte[] olderEntry =
        entryWithCells(serialize(new java.util.TreeMap<>(java.util.Collections.singletonMap("k", "v"))));
    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(olderEntry));
    final byte[] decimal = entryWithCells(serialize(new BigDecimal("1.25")));
    assertThrows(SQLException.class,
        () -> CachedResultSet.deserializeFromByteArray(decimal, new CacheDeserializationConfig(false, false, 1)));
  }

  @Test
  void test_writer_refuses_values_the_reader_rejects() throws Exception {
    for (Object value : new Object[] {
        new java.util.TreeMap<>(java.util.Collections.singletonMap("k", "v")),
        new LinkedList<>(Arrays.asList("a")),
        new URL("http://example.invalid/path")}) {
      final SQLException error =
          assertThrows(SQLException.class, () -> liveResultHolding(value).serializeIntoByteArray());
      assertTrue(error.getCause() instanceof java.io.InvalidClassException, value.getClass() + ": " + error.getCause());
    }
    WrapperUtils.skipWrappingForClasses.add(ThirdPartyType.class);
    try {
      assertEquals("ok", ((ThirdPartyType) readCellFromWriter(new ThirdPartyType("ok"))).value);
    } finally {
      WrapperUtils.skipWrappingForClasses.remove(ThirdPartyType.class);
    }
  }

  @Test
  void test_writer_reads_back_values_the_reader_could_refuse() throws Exception {
    final ArrayList<Object> selfReferencing = new ArrayList<>();
    selfReferencing.add(selfReferencing);
    for (Object value : new Object[] {nestedLists(21), selfReferencing}) {
      assertThrows(SQLException.class, () -> liveResultHolding(value).serializeIntoByteArray());
    }
    assertEquals(nestedLists(19), readCellFromWriter(nestedLists(19)));
    // Below the depth of a flat value, every cell is read back.
    when(mockResultSet.next()).thenReturn(true, false);
    when(mockResultSet.getObject(1)).thenReturn(new BigDecimal("1.25"));
    final CachedResultSet shallow = new CachedResultSet(mockResultSet, new CacheDeserializationConfig(false, false, 2));
    assertThrows(SQLException.class, shallow::serializeIntoByteArray);
  }

  // An ArrayList nested `levels` deep, holding one string at the bottom.
  private static ArrayList<Object> nestedLists(final int levels) {
    ArrayList<Object> value = new ArrayList<>(Arrays.asList("leaf"));
    for (int i = 1; i < levels; i++) {
      value = new ArrayList<>(Arrays.asList(value));
    }
    return value;
  }

  // A one-row, one-column result read from a live ResultSet.
  private CachedResultSet liveResultHolding(final Object value) throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    when(mockResultSetMetadata.getColumnLabel(1)).thenReturn("value");
    when(mockResultSet.next()).thenReturn(true, false);
    when(mockResultSet.getObject(1)).thenReturn(value);
    return new CachedResultSet(mockResultSet);
  }

  private Object readCellFromWriter(final Object value) throws SQLException {
    final byte[] entry = liveResultHolding(value).serializeIntoByteArray();
    final ResultSet decoded = CachedResultSet.deserializeFromByteArray(entry);
    assertTrue(decoded.next());
    return decoded.getObject(1);
  }

  // Writes a one-column cache entry with one row per serialized cell.
  private byte[] entryWithCells(final byte[]... cells) throws SQLException, IOException {
    final CachedResultSetMetaData metadata = new CachedResultSetMetaData(
        new CachedResultSetMetaData.Field[] {new CachedResultSetMetaData.Field(mockResultSetMetadata, 1)});
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
         ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(metadata);
      out.writeInt(cells.length);
      for (byte[] cell : cells) {
        out.writeInt(cell.length);
        out.write(cell);
      }
      out.flush();
      return bytes.toByteArray();
    }
  }

  // Reads one serialized cell back through a cache entry.
  private Object readCell(final byte[] serializedCell) throws SQLException, IOException {
    final ResultSet decoded = CachedResultSet.deserializeFromByteArray(entryWithCells(serializedCell));
    assertTrue(decoded.next());
    return decoded.getObject(1);
  }

  private static byte[] serialize(final Object value) throws IOException {
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
         ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(value);
      out.flush();
      return bytes.toByteArray();
    }
  }

  @Test
  void test_basic_cached_result_set() throws Exception {
    // Basic verification of the test result set
    setUpDefaultTestResultSet();
    verifyDefaultMetadata(testResultSet);
    assertEquals(0, testResultSet.getRow());
    assertTrue(testResultSet.next());
    assertEquals(1, testResultSet.getRow());
    verifyDefaultRow(testResultSet, 0);
    assertTrue(testResultSet.next());
    assertEquals(2, testResultSet.getRow());
    verifyDefaultRow(testResultSet, 1);
    assertFalse(testResultSet.next());
    assertEquals(0, testResultSet.getRow());
    assertNull(testResultSet.getWarnings());
    testResultSet.clearWarnings();
    assertNull(testResultSet.getWarnings());
    testResultSet.beforeFirst();
    // Test serialization and de-serialization of the result set
    byte[] serializedData = testResultSet.serializeIntoByteArray();
    ResultSet rs = CachedResultSet.deserializeFromByteArray(serializedData);
    verifyDefaultMetadata(rs);
    assertTrue(rs.next());
    verifyDefaultRow(rs, 0);
    assertTrue(rs.next());
    verifyDefaultRow(rs, 1);
    assertFalse(rs.next());
    assertNull(rs.getWarnings());
    rs.relative(-10); // We should be before the start of the rows
    assertTrue(rs.isBeforeFirst());
    assertEquals(0, rs.getRow());
    rs.relative(10); // We should be after the end of the rows
    assertTrue(rs.isAfterLast());
    assertEquals(0, rs.getRow());
    rs.absolute(-10); // We should be before the start of the rows
    assertTrue(rs.isBeforeFirst());
    assertFalse(rs.absolute(100)); // Jump to after the end of the rows
    assertTrue(rs.isAfterLast());
    assertEquals(0, rs.getRow());
    assertFalse(rs.absolute(0)); // Go to the beginning of rows
    assertTrue(rs.isBeforeFirst());
    assertTrue(rs.next()); // We are at first row
    verifyDefaultRow(rs, 0);
    rs.relative(1); // Advances to next row
    verifyDefaultRow(rs, 1);
    assertTrue(rs.previous()); // Go back to first row
    verifyDefaultRow(rs, 0);
    assertFalse(rs.previous());
    assertTrue(rs.absolute(2)); // Jump to second row
    verifyDefaultRow(rs, 1);
    assertTrue(rs.first()); // go to first row
    verifyDefaultRow(rs, 0);
    assertEquals(1, rs.getRow());
    assertTrue(rs.last()); // go to last row
    verifyDefaultRow(rs, 1);
    assertEquals(2, rs.getRow());
  }

  @Test
  void test_get_special_bigDecimal() throws SQLException {
    // Create the default CachedResultSet for testing
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 9);
    when(mockResultSet.getObject(1)).thenReturn(
        12450.567,
        -132.45,
        "142.346",
        "invalid",
        null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, false);
    CachedResultSet rs = new CachedResultSet(mockResultSet);

    assertTrue(rs.next());
    assertEquals(0, rs.getBigDecimal(1).compareTo(new BigDecimal("12450.567")));

    assertTrue(rs.next());
    assertEquals(0, rs.getBigDecimal(1).compareTo(new BigDecimal("-132.45")));
    assertTrue(rs.next());
    assertEquals(0, rs.getBigDecimal(1).compareTo(new BigDecimal("142.346")));
    assertTrue(rs.next());
    try {
      rs.getBigDecimal(1);
      fail("Invalid value should cause a test failure");
    } catch (IllegalArgumentException e) {
      // pass
    }
    // Value is null
    assertTrue(rs.next());
    assertNull(rs.getBigDecimal(1));
  }

  @Test
  void test_get_special_timestamp() throws SQLException {
    // Create the default CachedResultSet for testing
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 12);
    when(mockResultSet.getObject(1)).thenReturn(
        1504844311000L,
        LocalDateTime.of(1981, 3, 10, 1, 10, 20),
        OffsetDateTime.parse("2025-08-10T10:00:00+03:00"),
        ZonedDateTime.parse("2024-07-30T10:00:00+02:00[Europe/Berlin]"),
        "2015-03-15 12:50:04",
        "invalidDateTime",
        null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, true, true, false);
    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Timestamp from a number
    assertTrue(cachedRs.next());
    assertEquals(new Timestamp(1504844311000L), cachedRs.getTimestamp(1));
    // Timestamp from LocalDateTime
    assertTrue(cachedRs.next());
    assertEquals(Timestamp.valueOf("1981-03-10 01:10:20"), cachedRs.getTimestamp(1));
    assertEquals(Timestamp.valueOf("1981-03-09 22:10:20"), cachedRs.getTimestamp(1, estCal));
    // Timestamp from OffsetDateTime (containing time zone info)
    assertTrue(cachedRs.next());
    assertEquals(Timestamp.valueOf("2025-08-10 00:00:00"), cachedRs.getTimestamp(1));
    assertEquals(Timestamp.valueOf("2025-08-10 00:00:00"), cachedRs.getTimestamp(1, estCal));
    // Timestmap from ZonedDateTime (containing time zone info)
    assertTrue(cachedRs.next());
    assertEquals(Timestamp.valueOf("2024-07-30 01:00:00"), cachedRs.getTimestamp(1));
    assertEquals(Timestamp.valueOf("2024-07-30 01:00:00"), cachedRs.getTimestamp(1, estCal));
    // Timestamp from String
    assertTrue(cachedRs.next());
    assertEquals(Timestamp.valueOf("2015-03-15 12:50:04"), cachedRs.getTimestamp(1));
    assertEquals(Timestamp.valueOf("2015-03-15 12:50:04"), cachedRs.getTimestamp(1, estCal));
    assertTrue(cachedRs.next());
    try {
      cachedRs.getTimestamp(1);
      fail("Invalid timestamp should cause a test failure");
    } catch (IllegalArgumentException e) {
      // pass
    }
    // Timestamp is null
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getTimestamp(1));
  }

  @Test
  void test_get_special_time() throws SQLException {
    // Create the default CachedResultSet for testing
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 11);
    when(mockResultSet.getObject(1)).thenReturn(
        4362000L,
        LocalTime.of(10, 20, 30),
        OffsetTime.of(12, 15, 30, 0, ZoneOffset.UTC),
        new Timestamp(1755621000000L), // Date and time (GMT): Tuesday, August 19, 2025 4:30:00 PM
        new Timestamp(1735713000000L), // Date and time (GMT): Wednesday, January 1, 2025 6:30:00 AM
        new Timestamp(0L), // 1970-01-01 00:00:00 UTC (epoch)
        new Timestamp(Timestamp.valueOf(LocalDateTime.now().plusYears(1).withHour(9).withMinute(30).withSecond(0)
            .withNano(0)).getTime()), // Future Date: next year same date at 9:30 AM
        "15:34:20",
        "InvalidTime",
        null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, true,
        true, true, true, true, false);
    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Time from a number
    assertTrue(cachedRs.next());
    assertEquals(new Time(4362000L), cachedRs.getTime(1));
    // Time from LocalTime
    assertTrue(cachedRs.next());
    assertEquals(Time.valueOf("10:20:30"), cachedRs.getTime(1));
    assertEquals(Time.valueOf("07:20:30"), cachedRs.getTime(1, estCal));
    // Time from OffsetTime
    assertTrue(cachedRs.next());
    // OffsetTime.of(12, 15, 30, 0, ZoneOffset.UTC) converted to default timezone
    OffsetTime offsetTimeUtc = OffsetTime.of(12, 15, 30, 0, ZoneOffset.UTC);
    ZonedDateTime expectedDefaultTz = offsetTimeUtc.atDate(LocalDate.now())
        .atZoneSameInstant(TimeZone.getDefault().toZoneId());
    assertEquals(Time.valueOf(expectedDefaultTz.toLocalTime()), cachedRs.getTime(1));
    // OffsetTime converted to EST timezone
    ZonedDateTime expectedEstTz = offsetTimeUtc.atDate(LocalDate.now())
        .atZoneSameInstant(estCal.getTimeZone().toZoneId());
    assertEquals(Time.valueOf(expectedEstTz.toLocalTime()), cachedRs.getTime(1, estCal));
    // Time from Timestamp
    assertTrue(cachedRs.next());
    Timestamp timestampOne = new Timestamp(1755621000000L);
    // Compare underlying millis
    assertEquals(timestampOne.getTime(), cachedRs.getTime(1).getTime());
    // Compare logical wall-clock time
    assertEquals(LocalTime.of(9, 30, 0), cachedRs.getTime(1).toLocalTime());
    assertEquals(LocalTime.of(6, 30, 0), cachedRs.getTime(1, estCal).toLocalTime());
    // Time from Timestamp Edge Case
    assertTrue(cachedRs.next());
    Timestamp timestampTwo = new Timestamp(1735713000000L);
    assertEquals(timestampTwo.getTime(), cachedRs.getTime(1).getTime());
    assertEquals(LocalTime.of(22, 30, 0), cachedRs.getTime(1).toLocalTime());
    assertEquals(LocalTime.of(19, 30, 0), cachedRs.getTime(1, estCal).toLocalTime());
    // Epoch time of 0
    assertTrue(cachedRs.next());
    assertEquals(new Time(0), cachedRs.getTime(1));
    assertEquals(0L, cachedRs.getTime(1).getTime());
    assertEquals(LocalTime.of(16, 0, 0), cachedRs.getTime(1).toLocalTime());
    assertEquals(LocalTime.of(13, 0, 0), cachedRs.getTime(1, estCal).toLocalTime());
    // Future date
    assertTrue(cachedRs.next());
    Timestamp futureTimestamp =
        new Timestamp(Timestamp.valueOf(LocalDateTime.now().plusYears(1).withHour(9).withMinute(30).withSecond(0)
            .withNano(0)).getTime());
    assertEquals(futureTimestamp.getTime(), cachedRs.getTime(1).getTime());
    assertEquals(LocalTime.of(9, 30, 0), cachedRs.getTime(1).toLocalTime());
    assertEquals(LocalTime.of(6, 30, 0), cachedRs.getTime(1, estCal).toLocalTime());
    // Timestamp from String
    assertTrue(cachedRs.next());
    assertEquals(Time.valueOf("15:34:20"), cachedRs.getTime(1));
    assertEquals(Time.valueOf("15:34:20"), cachedRs.getTime(1, estCal));
    assertTrue(cachedRs.next());
    try {
      cachedRs.getTime(1);
      fail("Invalid time should cause a test failure");
    } catch (IllegalArgumentException e) {
      // pass
    }
    // Time is null
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getTime(1));
  }

  @Test
  void test_get_special_date() throws SQLException {
    // Create the default CachedResultSet for testing
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 10);
    when(mockResultSet.getObject(1)).thenReturn(
        1515944311000L,
        -1000000000L,
        LocalDate.of(2010, 10, 30),
        new Timestamp(1755621000000L), // Date and time (GMT): Tuesday, August 19, 2025 4:30:00 PM
        new Timestamp(1735713000000L), // Date and time (GMT): Wednesday, January 1, 2025 6:30:00 AM
        new Timestamp(1755673200000L), // Date and time (GMT): Wednesday, August 20, 2025 7:00:00 AM --> PDT Aug 20 12AM
        new Timestamp(1735718400000L), // Date and time (GMT): Wednesday, January 1, 2025 8:00:00 AM --> PST Jan 1 12AM
        new Timestamp(0L), // 1970-01-01 00:00:00 UTC (epoch)
        "2025-03-15",
        "InvalidDate",
        null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, true, true,
        true, true, true, true, false);
    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Date from a number
    assertTrue(cachedRs.next());
    Date date = cachedRs.getDate(1);
    assertEquals(new Date(1515944311000L), date);
    assertTrue(cachedRs.next());
    assertEquals(new Date(-1000000000L), cachedRs.getDate(1));
    // Date from LocalDate

    assertTrue(cachedRs.next());
    assertEquals(Date.valueOf("2010-10-30"), cachedRs.getDate(1));
    assertEquals(Date.valueOf("2010-10-29"), cachedRs.getDate(1, estCal));
    // Date from Timestamp
    assertTrue(cachedRs.next());
    Timestamp tsForDate1 = new Timestamp(1755621000000L);
    assertEquals(new Date(tsForDate1.getTime()), cachedRs.getDate(1));
    assertEquals(LocalDate.of(2025, 8, 19), cachedRs.getDate(1).toLocalDate());
    assertEquals(LocalDate.of(2025, 8, 19), cachedRs.getDate(1, estCal).toLocalDate());
    assertTrue(cachedRs.next());
    Timestamp tsForDate2 = new Timestamp(1735713000000L);
    assertEquals(new Date(tsForDate2.getTime()), cachedRs.getDate(1));
    assertEquals(LocalDate.of(2024, 12, 31), cachedRs.getDate(1).toLocalDate());
    assertEquals(LocalDate.of(2024, 12, 31), cachedRs.getDate(1, estCal).toLocalDate());
    // Date from Timestamp Edge Case
    assertTrue(cachedRs.next());
    Timestamp tsForDate3 = new Timestamp(1755673200000L);
    assertEquals(new Date(tsForDate3.getTime()), cachedRs.getDate(1));
    assertEquals(LocalDate.of(2025, 8, 20), cachedRs.getDate(1).toLocalDate());
    assertEquals(LocalDate.of(2025, 8, 19), cachedRs.getDate(1, estCal).toLocalDate());
    assertTrue(cachedRs.next());
    Timestamp tsForDate4 = new Timestamp(1735718400000L);
    assertEquals(new Date(tsForDate4.getTime()), cachedRs.getDate(1));
    assertEquals(LocalDate.of(2025, 1, 1), cachedRs.getDate(1).toLocalDate());
    assertEquals(LocalDate.of(2024, 12, 31), cachedRs.getDate(1, estCal).toLocalDate());
    assertTrue(cachedRs.next());
    Timestamp tsForDate5 = new Timestamp(0L);
    assertEquals(new Date(tsForDate5.getTime()), cachedRs.getDate(1));
    assertEquals(new Date(0L), cachedRs.getDate(1));
    assertEquals(LocalDate.of(1969, 12, 31), cachedRs.getDate(1).toLocalDate());
    assertEquals(LocalDate.of(1969, 12, 31), cachedRs.getDate(1, estCal).toLocalDate());
    // Date from String
    assertTrue(cachedRs.next());
    assertEquals(Date.valueOf("2025-03-15"), cachedRs.getDate(1));
    assertEquals(Date.valueOf("2025-03-15"), cachedRs.getDate(1, estCal));
    assertTrue(cachedRs.next());
    try {
      cachedRs.getDate(1);
      fail("Invalid date should cause a test failure");
    } catch (IllegalArgumentException e) {
      // pass
    }
    // Date is null
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getDate(1));
  }

  @Test
  void test_get_nstring() throws SQLException {
    // Setup single column with String metadata
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);
    when(mockResultSet.getObject(1)).thenReturn("test string", 123, null);
    when(mockResultSet.next()).thenReturn(true, true, true, false);
    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test string value - both index and label versions
    assertTrue(cachedRs.next());
    assertEquals("test string", cachedRs.getNString(1));
    assertFalse(cachedRs.wasNull());
    assertEquals("test string", cachedRs.getNString("fieldString"));
    assertFalse(cachedRs.wasNull());

    // Test number conversion
    assertTrue(cachedRs.next());
    assertEquals("123", cachedRs.getNString(1));
    assertFalse(cachedRs.wasNull());

    // Test null handling
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getNString(1));
    assertTrue(cachedRs.wasNull());
  }

  @Test
  void test_get_bytes() throws SQLException {
    // Setup single column with String metadata
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 4);
    // Test data
    byte[] testBytes = {1, 2, 3, 4, 5};
    when(mockResultSet.getObject(1)).thenReturn(testBytes, "not bytes", 123, null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, false);
    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test bytes values - both index and label versions
    assertTrue(cachedRs.next());
    assertArrayEquals(testBytes, cachedRs.getBytes(1));
    assertFalse(cachedRs.wasNull());
    assertArrayEquals(testBytes, cachedRs.getBytes("fieldByte"));
    assertFalse(cachedRs.wasNull());

    // Test non-byte array input (should convert to bytes)
    assertTrue(cachedRs.next());
    assertArrayEquals("not bytes".getBytes(), cachedRs.getBytes(1));
    assertFalse(cachedRs.wasNull());

    // Test number input (should convert to bytes)
    assertTrue(cachedRs.next());
    assertArrayEquals("123".getBytes(), cachedRs.getBytes(1));
    assertFalse(cachedRs.wasNull());

    // Test null handling
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getBytes(1));
    assertTrue(cachedRs.wasNull());
  }

  @Test
  void test_get_boolean() throws SQLException {
    // Setup single column with String metadata
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 3);
    // Test data: boolean, numbers, strings, null
    when(mockResultSet.getObject(1)).thenReturn(
        true, false, 0, 1, -5, "true", "false", "invalid", null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, true, true, true, true, false);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test actual boolean values - both index and label versions
    assertTrue(cachedRs.next());
    assertTrue(cachedRs.getBoolean(1));
    assertFalse(cachedRs.wasNull());
    assertTrue(cachedRs.getBoolean("fieldBoolean"));

    assertTrue(cachedRs.next());
    assertFalse(cachedRs.getBoolean(1));
    assertFalse(cachedRs.wasNull());

    // Test number conversions: 0 = true, non-zero = false
    assertTrue(cachedRs.next());
    assertFalse(cachedRs.getBoolean(1)); // 0 → false

    assertTrue(cachedRs.next());
    assertTrue(cachedRs.getBoolean(1)); // 1 → true

    assertTrue(cachedRs.next());
    assertTrue(cachedRs.getBoolean(1)); // -5 → true

    // Test string conversions
    assertTrue(cachedRs.next());
    assertTrue(cachedRs.getBoolean(1)); // "true" → true

    assertTrue(cachedRs.next());
    assertFalse(cachedRs.getBoolean(1)); // "false" → false

    assertTrue(cachedRs.next());
    assertFalse(cachedRs.getBoolean(1)); // "invalid" → false (parseBoolean)

    // Test null handling
    assertTrue(cachedRs.next());
    assertFalse(cachedRs.getBoolean(1)); // null → false
    assertTrue(cachedRs.wasNull());
  }

  @Test
  void test_get_URL() throws SQLException {
    // Setup single column with string metadata (URLs stored as strings)
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);

    // Test data: URL object, valid URL string, invalid URL string, null
    // URL object setup
    URL testUrl = null;
    try {
      testUrl = new URL("https://example.com");
    } catch (MalformedURLException e) {
      fail("Test setup failed");
    }

    when(mockResultSet.getObject(1)).thenReturn(
        testUrl, "https://valid.com", "invalid-url", null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, false);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test actual URL object - both index and label versions
    assertTrue(cachedRs.next());
    assertEquals(testUrl, cachedRs.getURL(1));
    assertFalse(cachedRs.wasNull());
    assertEquals(testUrl, cachedRs.getURL("fieldString"));

    // Test valid URL string conversion
    assertTrue(cachedRs.next());
    URL validURL = null;
    try {
      validURL = new URL("https://valid.com");
    } catch (MalformedURLException e) {
      fail("Failed setting up new valid URL");
    }
    assertEquals(validURL, cachedRs.getURL(1));
    assertFalse(cachedRs.wasNull());

    // Test invalid URL string (should throw SQLException)
    assertTrue(cachedRs.next());
    assertThrows(SQLException.class, () -> cachedRs.getURL(1));

    // Test null handling
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getURL(1));
    assertTrue(cachedRs.wasNull());
  }

  @Test
  void test_get_sql_xml() throws SQLException {
    String longXml =
        "<product>\n"
            + "        <manufacturer>TechCorp</manufacturer>\n"
            + "<specs>\n"
            + "            <cpu>Intel i7</cpu>\n"
            + "            <ram>16GB</ram>\n"
            + "            <storage>512GB SSD</storage>\n"
            + "</specs>\n"
            + "        <price>1200.00</price>\n"
            + "</product>";
    final SQLXML testXml = new CachedSQLXML("<book><title>PostgreSQL Guide</title><author>John Doe</author></book>");
    final SQLXML testXml2 = new CachedSQLXML(longXml);
    final SQLXML invalidXml = new CachedSQLXML("<root>A<blah>");
    // Setup single column with string metadata (URLs stored as strings)
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 13);
    when(mockResultSet.getObject(1)).thenReturn(testXml, testXml2, invalidXml, "invalid-xml", null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, false);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test actual SQLXML objects - both index and label versions
    assertTrue(cachedRs.next());
    assertEquals(testXml.getString(), cachedRs.getSQLXML(1).getString());
    assertFalse(cachedRs.wasNull());
    assertEquals(testXml.getString(), cachedRs.getSQLXML("fieldSqlXml").getString());

    assertTrue(cachedRs.next());
    assertEquals(testXml2.getString(), cachedRs.getSQLXML(1).getString());
    assertFalse(cachedRs.wasNull());
    assertEquals(testXml2.getString(), cachedRs.getSQLXML("fieldSqlXml").getString());

    assertTrue(cachedRs.next());
    assertEquals(invalidXml.getString(), cachedRs.getSQLXML(1).getString());
    assertFalse(cachedRs.wasNull());
    assertEquals(invalidXml.getString(), cachedRs.getSQLXML("fieldSqlXml").getString());

    assertTrue(cachedRs.next());
    assertEquals("invalid-xml", cachedRs.getSQLXML(1).getString());
    assertEquals("invalid-xml", cachedRs.getSQLXML("fieldSqlXml").getString());
    assertFalse(cachedRs.wasNull());

    assertTrue(cachedRs.next());
    assertNull(cachedRs.getSQLXML(1));
    assertTrue(cachedRs.wasNull());
    assertNull(cachedRs.getSQLXML("fieldSqlXml"));
    assertTrue(cachedRs.wasNull());

    assertFalse(cachedRs.next());
  }


  @Test
  void test_get_object_with_index_and_type() throws SQLException {
    // Setup single column with string metadata (mixed data types)
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);

    // Test data: string, integer, boolean, null
    when(mockResultSet.getObject(1)).thenReturn("test", 123, true, null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, false);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test valid type conversions
    assertTrue(cachedRs.next());
    assertEquals("test", cachedRs.getObject(1, String.class));
    assertFalse(cachedRs.wasNull());

    assertTrue(cachedRs.next());
    assertEquals(Integer.valueOf(123), cachedRs.getObject(1, Integer.class));
    assertFalse(cachedRs.wasNull());

    assertTrue(cachedRs.next());
    assertEquals(Boolean.TRUE, cachedRs.getObject(1, Boolean.class));
    assertFalse(cachedRs.wasNull());

    // Test null handling
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getObject(1, String.class));
    assertTrue(cachedRs.wasNull());

    // Test invalid type conversion (should throw ClassCastException)
    cachedRs.beforeFirst();
    // Wraps around
    assertTrue(cachedRs.next());
    assertThrows(ClassCastException.class, () -> cachedRs.getObject(1, Integer.class));
  }

  @Test
  void test_get_object_with_label_and_type() throws SQLException {
    // Setup single column with string metadata (mixed data types)
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);

    // Test data: string, integer, boolean, HashSet (unsupported type), null
    HashSet<String> testSet = new HashSet<>();
    testSet.add("item1");
    testSet.add("item2");

    when(mockResultSet.getObject(1)).thenReturn("test", 123, true, testSet, null);
    when(mockResultSet.next()).thenReturn(true, true, true, true, true, false);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test valid type conversions
    assertTrue(cachedRs.next());
    assertEquals("test", cachedRs.getObject("fieldString", String.class));
    assertFalse(cachedRs.wasNull());

    assertTrue(cachedRs.next());
    assertEquals(Integer.valueOf(123), cachedRs.getObject("fieldString", Integer.class));
    assertFalse(cachedRs.wasNull());

    assertTrue(cachedRs.next());
    assertEquals(Boolean.TRUE, cachedRs.getObject("fieldString", Boolean.class));
    assertFalse(cachedRs.wasNull());

    // Test unsupported data type (HashSet) - should work with getObject()
    assertTrue(cachedRs.next());
    HashSet<String> retrievedSet = cachedRs.getObject("fieldString", HashSet.class);
    assertEquals(testSet, retrievedSet);
    assertFalse(cachedRs.wasNull());

    // Test null handling
    assertTrue(cachedRs.next());
    assertNull(cachedRs.getObject("fieldString", String.class));
    assertTrue(cachedRs.wasNull());

    // Test invalid type conversion (should throw ClassCastException)
    cachedRs.beforeFirst();
    // Wraps around
    assertTrue(cachedRs.next());
    assertThrows(ClassCastException.class, () -> cachedRs.getObject(1, Integer.class));
  }

  @Test
  void test_unwrap() throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test valid unwrap to ResultSet interface
    ResultSet unwrappedResultSet = cachedRs.unwrap(ResultSet.class);
    assertSame(cachedRs, unwrappedResultSet);

    // Test valid unwrap to CachedResultSet class
    CachedResultSet unwrappedCachedResultSet = cachedRs.unwrap(CachedResultSet.class);
    assertSame(cachedRs, unwrappedCachedResultSet);

    // Test invalid unwrap attempts should throw SQLException
    assertThrows(SQLException.class, () -> cachedRs.unwrap(String.class));
    assertThrows(SQLException.class, () -> cachedRs.unwrap(Integer.class));
  }

  static class MaliciousPayload implements Serializable {
    private static final long serialVersionUID = 1L;
    static final AtomicBoolean CODE_EXECUTED = new AtomicBoolean(false);

    private void readObject(java.io.ObjectInputStream in) throws IOException, ClassNotFoundException {
      in.defaultReadObject();
      CODE_EXECUTED.set(true);
    }
  }

  @Test
  void test_malicious_payload_blocked_in_deserialize_from_byte_array() throws IOException {
    MaliciousPayload.CODE_EXECUTED.set(false);

    byte[] maliciousBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(new MaliciousPayload());
      oos.flush();
      maliciousBytes = baos.toByteArray();
    }

    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(maliciousBytes));
    assertFalse(MaliciousPayload.CODE_EXECUTED.get(),
        "Malicious readObject() must not execute before the class is blocked");
  }

  @Test
  void test_wrong_metadata_type_throws_in_deserialize() throws IOException {
    // Serialize a non-CachedResultSetMetaData object in place of metadata
    byte[] corruptedBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject("not-a-metadata-object");
      oos.flush();
      corruptedBytes = baos.toByteArray();
    }
    assertThrows(SQLException.class, () -> CachedResultSet.deserializeFromByteArray(corruptedBytes));
  }

  @Test
  void test_primitive_array_round_trip() throws Exception {
    Object[] primitiveArrays = {
        new int[]{1, 2, 3},
        new long[]{100L, 200L},
        new double[]{1.1, 2.2},
        new float[]{3.3f, 4.4f},
        new short[]{10, 20},
        new char[]{'a', 'b'},
        new boolean[]{true, false}
    };
    for (Object arr : primitiveArrays) {
      byte[] serialized;
      try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
           ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(arr);
        oos.flush();
        serialized = baos.toByteArray();
      }
      CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
      row.putRaw(1, serialized);
      // Verify deserialization succeeded and type is preserved
      assertNotNull(row.get(1));
      assertEquals(arr.getClass(), row.get(1).getClass());
    }
  }

  @Test
  void test_object_array_round_trip() throws Exception {
    Object[][] objectArrays = {
        new String[]{"a", "b"},
        new Integer[]{1, 2},
        new Long[]{1L, 2L},
        new Double[]{1.0, 2.0},
        new Float[]{1.0f, 2.0f},
        new Short[]{1, 2},
        new Byte[]{1, 2},
        new Boolean[]{true, false},
        new BigDecimal[]{new BigDecimal("1.23"), new BigDecimal("4.56")}
    };
    for (Object arr : objectArrays) {
      byte[] serialized;
      try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
           ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(arr);
        oos.flush();
        serialized = baos.toByteArray();
      }
      CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
      row.putRaw(1, serialized);
      assertArrayEquals((Object[]) arr, (Object[]) row.get(1));
    }
  }

  @Test
  void test_blocked_type_rejected_in_lazy_deserialization() throws Exception {
    byte[] blockedBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(new MaliciousPayload());
      oos.flush();
      blockedBytes = baos.toByteArray();
    }

    CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
    row.putRaw(1, blockedBytes);

    assertThrows(SQLException.class, () -> row.get(1));
  }

  static class ThirdPartyType implements Serializable {
    private static final long serialVersionUID = 1L;
    final String value;

    ThirdPartyType(String value) {
      this.value = value;
    }
  }

  @Test
  void test_user_registered_class_allowed_in_deserialization() throws Exception {
    WrapperUtils.skipWrappingForClasses.add(ThirdPartyType.class);
    try {
      byte[] serialized;
      try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
           ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(new ThirdPartyType("test"));
        oos.flush();
        serialized = baos.toByteArray();
      }
      CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
      row.putRaw(1, serialized);
      Object result = row.get(1);
      assertNotNull(result);
      assertEquals(ThirdPartyType.class, result.getClass());
      assertEquals("test", ((ThirdPartyType) result).value);
    } finally {
      WrapperUtils.skipWrappingForClasses.remove(ThirdPartyType.class);
    }
  }

  @Test
  void test_user_registered_package_allowed_in_deserialization() throws Exception {
    String packageName = ThirdPartyType.class.getPackage().getName();
    WrapperUtils.skipWrappingForPackages.add(packageName);
    try {
      byte[] serialized;
      try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
           ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(new ThirdPartyType("test"));
        oos.flush();
        serialized = baos.toByteArray();
      }
      CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
      row.putRaw(1, serialized);
      Object result = row.get(1);
      assertNotNull(result);
      assertEquals(ThirdPartyType.class, result.getClass());
    } finally {
      WrapperUtils.skipWrappingForPackages.remove(packageName);
    }
  }

  @Test
  void test_is_wrapper_for() throws SQLException {
    when(mockResultSet.getMetaData()).thenReturn(mockResultSetMetadata);
    when(mockResultSetMetadata.getColumnCount()).thenReturn(1);
    mockGetMetadataFields(1, 2);

    CachedResultSet cachedRs = new CachedResultSet(mockResultSet);

    // Test valid wrapper checks
    assertTrue(cachedRs.isWrapperFor(ResultSet.class));
    assertTrue(cachedRs.isWrapperFor(CachedResultSet.class));

    // Test invalid wrapper checks
    assertFalse(cachedRs.isWrapperFor(String.class));
    assertFalse(cachedRs.isWrapperFor(Integer.class));

    // Test null class parameter
    assertFalse(cachedRs.isWrapperFor(null));
  }

  /**
   * Verifies that java.net.URL is not deserialized from cache data by default. URL is intentionally
   * not on the allowlist because its equality/hash semantics involve network resolution, which is
   * not appropriate for values reconstructed from untrusted input.
   */
  @Test
  public void testUrlDeserializationBlocked() throws Exception {
    byte[] urlBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(new URL("http://example.invalid/path"));
      oos.flush();
      urlBytes = baos.toByteArray();
    }

    CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
    row.putRaw(1, urlBytes);

    SQLException ex = assertThrows(SQLException.class, () -> row.get(1));
    assertTrue(ex.getCause() instanceof ClassNotFoundException,
        "Expected ClassNotFoundException as the cause.");
  }

  /**
   * Verifies that opting in via a per-connection CacheDeserializationConfig restores URL
   * deserialization, so users with a legitimate need for URL columns retain an escape hatch.
   */
  @Test
  public void testUrlDeserializationAllowedWhenFlagEnabled() throws Exception {
    byte[] urlBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(new URL("http://example.invalid/path"));
      oos.flush();
      urlBytes = baos.toByteArray();
    }

    CachedResultSet.CachedRow row =
        new CachedResultSet.CachedRow(1, new CacheDeserializationConfig(true, false));
    row.putRaw(1, urlBytes);

    Object result = row.get(1);
    assertNotNull(result);
    assertTrue(result instanceof URL);
  }

  /**
   * Verifies that dynamic proxies are not deserialized from cache data. This locks in the
   * SafeObjectInputStream.resolveProxyClass override so a future refactor cannot silently
   * reopen a proxy-based allowlist bypass.
   */
  @Test
  public void testProxyDeserializationBlocked() throws Exception {
    // Build a serialized proxy that implements an allowlisted interface (java.util.Map) and is
    // backed by a benign, serializable InvocationHandler. The proxy claims a synthetic class
    // name; deserialization goes through resolveProxyClass rather than resolveClass.
    java.lang.reflect.InvocationHandler handler = new NoOpSerializableHandler();
    Object proxy = java.lang.reflect.Proxy.newProxyInstance(
        java.util.Map.class.getClassLoader(),
        new Class<?>[]{java.util.Map.class},
        handler);

    byte[] proxyBytes;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(proxy);
      oos.flush();
      proxyBytes = baos.toByteArray();
    }

    CachedResultSet.CachedRow row = new CachedResultSet.CachedRow(1);
    row.putRaw(1, proxyBytes);

    SQLException ex = assertThrows(SQLException.class, () -> row.get(1));
    assertTrue(ex.getCause() instanceof ClassNotFoundException,
        "Expected ClassNotFoundException as the cause.");
  }

  public static class NoOpSerializableHandler
      implements java.lang.reflect.InvocationHandler, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public Object invoke(Object proxy, java.lang.reflect.Method method, Object[] args) {
      return null;
    }
  }
}

