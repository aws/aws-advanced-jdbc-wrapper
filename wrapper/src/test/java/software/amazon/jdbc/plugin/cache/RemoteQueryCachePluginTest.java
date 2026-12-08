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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.NodeChangeOptions;
import software.amazon.jdbc.OldConnectionSuggestedAction;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.states.AuthorizationSessionState;
import software.amazon.jdbc.states.SessionStateService;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect.AuthorizationStateImpact;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.monitoring.MonitorService;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;

@SuppressWarnings({"unchecked", "deprecation"})
public class RemoteQueryCachePluginTest {
  private static final AuthorizationSessionState TENANT_A_STATE = new AuthorizationSessionState(
      "application_user",
      "tenant_a",
      "\"tenant_a\", public",
      "[\"pg_catalog\",\"tenant_a\",\"public\"]");

  private static final AuthorizationSessionState TENANT_B_STATE = new AuthorizationSessionState(
      "application_user",
      "tenant_b",
      "\"tenant_b\", public",
      "[\"pg_catalog\",\"tenant_b\",\"public\"]");

  private Properties props;
  private final String methodName = "Statement.executeQuery";
  private AutoCloseable closeable;

  private RemoteQueryCachePlugin plugin;
  @Mock
  FullServicesContainer mockServicesContainer;
  @Mock
  PluginService mockPluginService;
  @Mock
  TelemetryFactory mockTelemetryFactory;
  @Mock
  MonitorService mockMonitorService;
  @Mock
  TelemetryCounter mockCacheHitCounter;
  @Mock
  TelemetryCounter mockCacheMissCounter;
  @Mock
  TelemetryCounter mockTotalQueryCounter;
  @Mock
  TelemetryCounter mockMalformedHintCounter;
  @Mock
  TelemetryCounter mockCacheBypassCounter;
  @Mock
  TelemetryContext mockTelemetryContext;
  @Mock
  ResultSet mockResult1;
  @Mock
  ResultSet mockResult2;
  @Mock
  Statement mockStatement;
  @Mock
  PreparedStatement mockPreparedStatement;
  @Mock
  ResultSetMetaData mockMetaData;
  @Mock
  Connection mockConnection;
  @Mock
  SessionStateService mockSessionStateService;
  @Mock
  TargetDriverDialect mockTargetDriverDialect;
  @Mock
  DatabaseMetaData mockDbMetadata;
  @Mock
  CacheConnection mockCacheConn;
  @Mock
  JdbcCallable mockCallable;

  @BeforeEach
  void setUp() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
    props = new Properties();
    props.setProperty("wrapperPlugins", "remoteQueryCache");
    props.setProperty("cacheEndpointAddrRw", "localhost:6379");
    // Setup mock services container
    when(mockServicesContainer.getPluginService()).thenReturn(mockPluginService);
    when(mockServicesContainer.getTelemetryFactory()).thenReturn(mockTelemetryFactory);
    when(mockServicesContainer.getMonitorService()).thenReturn(mockMonitorService);
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.getTargetDriverDialect()).thenReturn(mockTargetDriverDialect);
    when(mockTargetDriverDialect.getAuthorizationStateImpact(anyString()))
        .thenReturn(AuthorizationStateImpact.NONE);
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockTelemetryFactory.createCounter("remoteQueryCache.cache.hit")).thenReturn(mockCacheHitCounter);
    when(mockTelemetryFactory.createCounter("remoteQueryCache.cache.miss")).thenReturn(mockCacheMissCounter);
    when(mockTelemetryFactory.createCounter("remoteQueryCache.cache.totalQueries")).thenReturn(mockTotalQueryCounter);
    when(mockTelemetryFactory.createCounter("remoteQueryCache.cache.malformedHints"))
        .thenReturn(mockMalformedHintCounter);
    when(mockTelemetryFactory.createCounter("remoteQueryCache.cache.bypass")).thenReturn(mockCacheBypassCounter);
    when(mockTelemetryFactory.openTelemetryContext(anyString(), any())).thenReturn(mockTelemetryContext);
    when(mockResult1.getMetaData()).thenReturn(mockMetaData);
    when(mockResult2.getMetaData()).thenReturn(mockMetaData);
    when(mockMetaData.getColumnCount()).thenReturn(1);
    when(mockMetaData.getColumnLabel(1)).thenReturn("fooName");
  }

  @AfterEach
  void cleanUp() throws Exception {
    closeable.close();
  }

  @Test
  void test_getTTLFromQueryHint() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Null and empty query hint content are not cacheable
    assertNull(plugin.getTtlForQuery(null));
    assertNull(plugin.getTtlForQuery(""));
    assertNull(plugin.getTtlForQuery("    "));
    // Valid CACHE_PARAM cases - these are the hint contents after /*+ and before */
    assertEquals(300, plugin.getTtlForQuery("CACHE_PARAM(ttl=300s)"));
    assertEquals(100, plugin.getTtlForQuery("CACHE_PARAM(ttl=100s)"));
    assertEquals(35, plugin.getTtlForQuery("CACHE_PARAM(ttl=35s)"));

    // Case insensitive
    assertEquals(200, plugin.getTtlForQuery("cache_param(ttl=200s)"));
    assertEquals(150, plugin.getTtlForQuery("Cache_Param(ttl=150s)"));
    assertEquals(200, plugin.getTtlForQuery("cache_param(tTl=200s)"));
    assertEquals(150, plugin.getTtlForQuery("Cache_Param(ttl=150S)"));
    assertEquals(200, plugin.getTtlForQuery("cache_param(TTL=200S)"));

    // CACHE_PARAM anywhere in hint content (mixed with other hint directives)
    assertEquals(250, plugin.getTtlForQuery("INDEX(table1 idx1) CACHE_PARAM(ttl=250s)"));
    assertEquals(200, plugin.getTtlForQuery("CACHE_PARAM(ttl=200s) USE_NL(t1 t2)"));
    assertEquals(180, plugin.getTtlForQuery("FIRST_ROWS(10) CACHE_PARAM(ttl=180s) PARALLEL(4)"));
    assertEquals(200, plugin.getTtlForQuery("foo=bar,CACHE_PARAM(ttl=200s),baz=qux"));

    // Maximum TTL enforcement
    assertEquals(15552000, plugin.getTtlForQuery("CACHE_PARAM(ttl=1000000000s)"));

    // Whitespace handling
    assertEquals(400, plugin.getTtlForQuery("CACHE_PARAM( ttl=400s )"));
    assertEquals(500, plugin.getTtlForQuery("CACHE_PARAM(ttl = 500s)"));
    assertEquals(200, plugin.getTtlForQuery("CACHE_PARAM( ttl = 200s , key = test )"));

    // Invalid cases - no CACHE_PARAM in hint content
    assertNull(plugin.getTtlForQuery("INDEX(table1 idx1)"));
    assertNull(plugin.getTtlForQuery("FIRST_ROWS(100)"));
    assertNull(plugin.getTtlForQuery("cachettl=300s")); // old format
    assertNull(plugin.getTtlForQuery("NO_CACHE"));

    // Missing parentheses
    assertNull(plugin.getTtlForQuery("CACHE_PARAM ttl=300s"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=300s"));

    // Multiple parameters (future-proofing)
    assertEquals(300, plugin.getTtlForQuery("CACHE_PARAM(ttl=300s, key=test)"));

    // Large TTL values should work
    assertEquals(999999, plugin.getTtlForQuery("CACHE_PARAM(ttl=999999s)"));
    assertEquals(86400, plugin.getTtlForQuery("CACHE_PARAM(ttl=86400s)")); // 24 hours
  }

  @Test
  void test_getTTLFromQueryHint_MalformedHints() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Test malformed cases
    assertNull(plugin.getTtlForQuery("CACHE_PARAM()"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=abc)"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=300)")); // missing 's'

    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=)"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(invalid_format)"));

    // Invalid TTL values (negative and zero) does not count toward malformed hints
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=0s)"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=-10s)"));
    assertNull(plugin.getTtlForQuery("CACHE_PARAM(ttl=-1s)"));

    // Verify counter was incremented 8 times (5 original + 3 new)
    verify(mockMalformedHintCounter, times(5)).inc();
  }

  @Test
  void test_execute_noCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is not cacheable
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{"select * from mytable where ID = 2"});

    // Mock result set containing 1 row
    when(mockResult1.next()).thenReturn(true, true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1", "bar1");
    compareResults(mockResult1, rs);
    verify(mockPluginService, times(1)).isInTransaction();
    verify(mockCallable).call();
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    verify(mockCacheMissCounter, never()).inc();
    // Verify TelemetryContext behavior for no-caching scenario
    verify(mockTelemetryFactory).openTelemetryContext("jdbc-database-query", TelemetryTraceLevel.NESTED);
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryContext).closeContext();
  }

  @Test
  void test_execute_emptyQuery_noCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is not cacheable
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{});

    // Mock result set containing 1 row
    when(mockResult1.next()).thenReturn(true, true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1", "bar1");
    compareResults(mockResult1, rs);
    verify(mockPluginService, times(1)).isInTransaction();
    verify(mockCallable).call();
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    verify(mockCacheMissCounter, never()).inc();
    // Verify TelemetryContext behavior for no-caching scenario
    verify(mockTelemetryFactory).openTelemetryContext("jdbc-database-query", TelemetryTraceLevel.NESTED);
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryContext).closeContext();
  }

  @Test
  void test_execute_emptyPreparedStatement_noCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is not cacheable
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockTargetDriverDialect.getSQLQueryString(mockPreparedStatement))
        .thenReturn("", (String) null);
    when(mockCallable.call()).thenReturn(mockResult1);

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockPreparedStatement,
        methodName, mockCallable, new String[]{});
    // Mock result set containing 1 row
    when(mockResult1.next()).thenReturn(true, true, false, true, true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1", "bar1", "bar1", "bar1");
    compareResults(mockResult1, rs);

    rs = plugin.execute(ResultSet.class, SQLException.class, mockPreparedStatement,
        methodName, mockCallable, new String[]{});
    // Mock result set containing 1 row
    compareResults(mockResult1, rs);

    verify(mockPluginService, times(2)).isInTransaction();
    verify(mockPluginService, times(2)).getTargetDriverDialect();
    verify(mockCallable, times(2)).call();
    verify(mockTotalQueryCounter, times(2)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheBypassCounter, times(2)).inc();
    verify(mockCacheMissCounter, never()).inc();
    // Verify TelemetryContext behavior for no-caching scenario
    verify(mockTelemetryFactory, times(2)).openTelemetryContext("jdbc-database-query", TelemetryTraceLevel.NESTED);
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryContext, times(2)).closeContext();
  }

  @Test
  void test_execute_noCachingWhenQueryHintIsNotPrefix() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    // A hint after the start of the query would otherwise drop the preceding SQL from the cache key.
    for (final String query : new String[] {
        "select * from A /*+CACHE_PARAM(ttl=50s)*/ where id = 1",
        "select * from A where id = 1 /*+CACHE_PARAM(ttl=50s)*/"}) {
      final ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
          methodName, mockCallable, new String[] {query});
      assertSame(mockResult1, rs);
    }

    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockCacheBypassCounter, times(2)).inc();
  }

  @Test
  void test_execute_cachesWhenPreparedStatementTextQuotesPrefixHint() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // MariaDB reports prepared statement text as "'<sql>', parameters:[...]}".
    final String expectedCacheKey = cacheKey("mysql", null, "", "select * from A', parameters:[]}");
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("mysql"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockTargetDriverDialect.getSQLQueryString(mockPreparedStatement))
        .thenReturn("'/*+CACHE_PARAM(ttl=50s)*/ select * from A', parameters:[]}");
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(false);

    plugin.execute(ResultSet.class, SQLException.class, mockPreparedStatement,
        methodName, mockCallable, new String[] {});

    verify(mockCacheConn).readFromCache(expectedCacheKey);
  }

  @Test
  void test_execute_noCachingLongQuery() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is not cacheable
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable,
        new String[]{"/* CACHE_PARAM(ttl=20s) */ select * from T " + RandomStringUtils.randomAlphanumeric(16350)});

    // Mock result set containing 1 row
    when(mockResult1.next()).thenReturn(true, true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1", "bar1");
    compareResults(mockResult1, rs);
    verify(mockCallable).call();
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    verify(mockCacheMissCounter, never()).inc();
    // Verify TelemetryContext behavior for no-caching scenario
    verify(mockTelemetryFactory).openTelemetryContext("jdbc-database-query", TelemetryTraceLevel.NESTED);
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryContext).closeContext();
  }

  @Test
  void test_entryWithAnUnreadableCellFallsBackToTheDatabase() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    // An entry an older wrapper wrote with a TreeMap value, which this reader no longer accepts.
    final java.util.TreeMap<String, String> oldValue = new java.util.TreeMap<>();
    oldValue.put("k", "v");
    final byte[] olderEntry = olderWriterEntry(oldValue);
    when(mockCacheConn.readFromCache(anyString())).thenReturn(olderEntry);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockMetaData.getColumnCount()).thenReturn(1);
    when(mockMetaData.getColumnLabel(1)).thenReturn("value");
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("from-database");
    final String[] query = {"/*+CACHE_PARAM(ttl=50s)*/ SELECT value FROM A"};

    final ResultSet result = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);

    assertTrue(result.next());
    assertEquals("from-database", result.getObject(1));
    verify(mockCallable).call();
  }

  // A one-row, one-column entry laid out as every wrapper version writes it, holding any value.
  private byte[] olderWriterEntry(final Object value) throws Exception {
    final java.io.ByteArrayOutputStream cell = new java.io.ByteArrayOutputStream();
    try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(cell)) {
      out.writeObject(value);
    }
    final ResultSetMetaData columns = mock(ResultSetMetaData.class);
    when(columns.getColumnCount()).thenReturn(1);
    when(columns.getColumnLabel(1)).thenReturn("value");
    final CachedResultSetMetaData metadata = new CachedResultSetMetaData(
        new CachedResultSetMetaData.Field[] {new CachedResultSetMetaData.Field(columns, 1)});
    final java.io.ByteArrayOutputStream entry = new java.io.ByteArrayOutputStream();
    try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(entry)) {
      out.writeObject(metadata);
      out.writeInt(1);
      out.writeInt(cell.size());
      out.write(cell.toByteArray());
    }
    return entry.toByteArray();
  }

  @ParameterizedTest
  @ValueSource(strings = {"nested 21 levels", "contains itself"})
  void test_valueTheReaderWouldRefuseIsNotCached(String shape) throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockMetaData.getColumnCount()).thenReturn(1);
    when(mockMetaData.getColumnLabel(1)).thenReturn("value");
    java.util.List<Object> value = new java.util.ArrayList<>(java.util.Collections.singletonList("leaf"));
    if (shape.equals("contains itself")) {
      value.add(value);
    } else {
      for (int i = 1; i < 21; i++) {
        value = new java.util.ArrayList<>(java.util.Collections.singletonList(value));
      }
    }
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn(value);
    final String[] query = {"/*+CACHE_PARAM(ttl=50s)*/ SELECT value FROM A"};

    final ResultSet result = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);

    assertTrue(result.next());
    assertTrue(result.getObject(1) == value);
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  @Test
  void test_valueTooDeepToSerializeIsReturnedWithoutCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockMetaData.getColumnCount()).thenReturn(1);
    when(mockMetaData.getColumnLabel(1)).thenReturn("value");
    java.util.List<Object> deep = new java.util.ArrayList<>();
    final java.util.List<Object> top = deep;
    for (int i = 0; i < 20_000; i++) {
      final java.util.List<Object> next = new java.util.ArrayList<>();
      deep.add(next);
      deep = next;
    }
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn(top);
    final String[] query = {"/*+CACHE_PARAM(ttl=50s)*/ SELECT value FROM A"};

    final ResultSet result = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);

    assertTrue(result.next());
    assertTrue(result.getObject(1) == top);
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  @Test
  void test_unreadableValueIsReturnedWithoutCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockMetaData.getColumnCount()).thenReturn(1);
    when(mockMetaData.getColumnLabel(1)).thenReturn("value");
    final java.util.TreeMap<String, String> value = new java.util.TreeMap<>();
    value.put("k", "v");
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn(value);
    final String[] query = {"/*+CACHE_PARAM(ttl=50s)*/ SELECT value FROM A"};

    final ResultSet result = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);

    assertTrue(result.next());
    assertEquals(value, result.getObject(1));
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  @Test
  void test_zeroColumnResultIsServedFromCache() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockMetaData.getColumnCount()).thenReturn(0);
    final int rowCount = 4097;
    final AtomicInteger remaining = new AtomicInteger(rowCount);
    when(mockResult1.next()).thenAnswer(call -> remaining.getAndDecrement() > 0);
    final String[] query = {"/*+CACHE_PARAM(ttl=50s)*/ SELECT FROM A"};
    final ResultSet fromDatabase = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);
    assertTrue(fromDatabase.isBeforeFirst());
    assertTrue(fromDatabase.last());
    assertEquals(rowCount, fromDatabase.getRow());
    final ArgumentCaptor<String> key = ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<byte[]> value = ArgumentCaptor.forClass(byte[].class);
    verify(mockCacheConn).writeToCache(key.capture(), value.capture(), eq(50));
    when(mockCacheConn.readFromCache(key.getValue())).thenReturn(value.getValue());

    final ResultSet fromCache = plugin.execute(
        ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable, query);
    assertTrue(fromCache.isBeforeFirst());
    assertTrue(fromCache.absolute(-1));
    assertEquals(rowCount, fromCache.getRow());
    assertFalse(fromCache.next());
    verify(mockCallable).call();
    verify(mockCacheMissCounter).inc();
    verify(mockCacheHitCounter).inc();
  }

  @Test
  void test_execute_cachingMissAndHit() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    final String expectedCacheKey = cacheKey("mysql", null, "", "select * from A");
    // Query is not cacheable
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.empty()).thenReturn(Optional.of("mysql"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockConnection.getCatalog()).thenReturn("mysql");
    when(mockConnection.getSchema()).thenReturn(null);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);

    // Result set contains 1 row
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1");

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{"/*+CACHE_PARAM(ttl=50s)*/ select * from A"});

    // Cached result set contains 1 row
    assertTrue(rs.next());
    assertEquals("bar1", rs.getString("fooName"));
    assertFalse(rs.next());

    rs.beforeFirst();
    byte[] serializedTestResultSet = ((CachedResultSet) rs).serializeIntoByteArray();
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(serializedTestResultSet);

    ResultSet rs2 = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{" /*+CACHE_PARAM(ttl=50s)*/select * from A"});

    assertTrue(rs2.next());
    assertEquals("bar1", rs2.getString("fooName"));
    assertFalse(rs2.next());
    verify(mockPluginService, times(3)).getCurrentConnection();
    verify(mockConnection, never()).getAutoCommit();
    verify(mockPluginService, times(2)).isInTransaction();
    verify(mockCacheConn, times(2)).readFromCache(expectedCacheKey);
    verify(mockPluginService, times(3)).getSessionStateService();
    verify(mockSessionStateService, times(3)).getCatalog();
    verify(mockSessionStateService, times(3)).getSchema();
    verify(mockConnection).getCatalog();
    verify(mockConnection).getSchema();
    verify(mockSessionStateService).setCatalog("mysql");
    verify(mockCallable).call();
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockTotalQueryCounter, times(2)).inc();
    verify(mockCacheMissCounter, times(1)).inc();
    verify(mockCacheHitCounter, times(1)).inc();
    verify(mockCacheBypassCounter, never()).inc();
    // Verify TelemetryContext behavior for cache miss and hit scenario
    // First call: Cache miss + Database call
    verify(mockTelemetryFactory, times(2)).openTelemetryContext(eq("jdbc-cache-lookup"),
        eq(TelemetryTraceLevel.NESTED));
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Cache context calls: 1 miss (setSuccess(false)) + 1 hit (setSuccess(true))
    verify(mockTelemetryContext, times(1)).setSuccess(false); // Cache miss
    verify(mockTelemetryContext, times(1)).setSuccess(true);  // Cache hit
    // Context closure: 2 cache contexts + 1 database context = 3 total
    verify(mockTelemetryContext, times(3)).closeContext();
  }

  @Test
  void test_cachingMissAndHit_preparedStatement() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    final String expectedCacheKey = cacheKey("mysql", null, "", "select * from A");
    // Query is a cache miss
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.empty()).thenReturn(Optional.of("mysql"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockConnection.getCatalog()).thenReturn("mysql");
    when(mockConnection.getSchema()).thenReturn(null);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);

    // Result set contains 1 row
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1");
    when(mockTargetDriverDialect.getSQLQueryString(mockPreparedStatement))
        .thenReturn("/* CACHE_PARAM(ttl=50s) */ select * from A");

    // Now query is a cache hit
    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockPreparedStatement,
        methodName, mockCallable, new String[]{});

    // Cached result set contains 1 row
    assertTrue(rs.next());
    assertEquals("bar1", rs.getString("fooName"));
    assertFalse(rs.next());

    rs.beforeFirst();
    byte[] serializedTestResultSet = ((CachedResultSet) rs).serializeIntoByteArray();
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(serializedTestResultSet);

    ResultSet rs2 = plugin.execute(ResultSet.class, SQLException.class, mockPreparedStatement,
        methodName, mockCallable, new String[]{});

    assertTrue(rs2.next());
    assertEquals("bar1", rs2.getString("fooName"));
    assertFalse(rs2.next());
    verify(mockPluginService, times(3)).getCurrentConnection();
    verify(mockPluginService, times(2)).isInTransaction();
    verify(mockCacheConn, times(2)).readFromCache(expectedCacheKey);
    verify(mockPluginService, times(3)).getSessionStateService();
    verify(mockSessionStateService, times(3)).getCatalog();
    verify(mockSessionStateService, times(3)).getSchema();
    verify(mockConnection).getCatalog();
    verify(mockConnection).getSchema();
    verify(mockSessionStateService).setCatalog("mysql");
    verify(mockCallable).call();
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockTotalQueryCounter, times(2)).inc();
    verify(mockCacheMissCounter, times(1)).inc();
    verify(mockCacheHitCounter, times(1)).inc();
    verify(mockCacheBypassCounter, never()).inc();
    // Verify TelemetryContext behavior for cache miss and hit scenario
    // First call: Cache miss + Database call
    verify(mockTelemetryFactory, times(2)).openTelemetryContext(eq("jdbc-cache-lookup"),
        eq(TelemetryTraceLevel.NESTED));
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Cache context calls: 1 miss (setSuccess(false)) + 1 hit (setSuccess(true))
    verify(mockTelemetryContext, times(1)).setSuccess(false); // Cache miss
    verify(mockTelemetryContext, times(1)).setSuccess(true);  // Cache hit
    // Context closure: 2 cache contexts + 1 database context = 3 total
    verify(mockTelemetryContext, times(3)).closeContext();
  }

  @Test
  void test_transaction_cacheQuery() throws Exception {
    props.setProperty("user", "dbuser");
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is cacheable
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.isInTransaction()).thenReturn(true);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.empty());
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockConnection.getCatalog()).thenReturn("postgres");
    when(mockConnection.getSchema()).thenReturn("public");
    when(mockCallable.call()).thenReturn(mockResult1);

    // Result set contains 1 row
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1");

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{"/*+ CACHE_PARAM(ttl=300s) */ select * from T"});

    assertSame(mockResult1, rs);
    verify(mockPluginService, never()).getCurrentConnection();
    verify(mockPluginService).isInTransaction();
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCallable).call();
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheMissCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    // Verify TelemetryContext behavior for transaction scenario
    // In transaction: No cache lookup attempted, only database call
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Context closure: Only 1 database context
    verify(mockTelemetryContext, times(1)).closeContext();
  }

  @Test
  void test_transaction_cacheQuery_multiple_query_params() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is cacheable
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.isInTransaction()).thenReturn(true);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.empty());
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockConnection.getCatalog()).thenReturn(null);
    when(mockConnection.getSchema()).thenReturn("mysql");
    when(mockCallable.call()).thenReturn(mockResult1);

    // Result set contains 1 row
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1");

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement, methodName, mockCallable,
        new String[]{"/*+ CACHE_PARAM(ttl=300s, otherParam=abc) */ select * from T"});

    assertSame(mockResult1, rs);
    verify(mockPluginService, never()).getCurrentConnection();
    verify(mockPluginService).isInTransaction();
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCallable).call();
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheMissCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    // Verify TelemetryContext behavior for transaction scenario
    // In transaction: No cache lookup attempted, only database call
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Context closure: Only 1 database context
    verify(mockTelemetryContext, times(1)).closeContext();
  }

  @Test
  void test_transaction_noCaching() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Query is not cacheable
    when(mockPluginService.isInTransaction()).thenReturn(true);
    when(mockCallable.call()).thenReturn(mockResult1);
    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        "Statement.execute", mockCallable, new String[]{"delete from mytable"});

    // Mock result set containing 1 row
    when(mockResult1.next()).thenReturn(true, true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1", "bar1");
    compareResults(mockResult1, rs);
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCallable).call();
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheMissCounter, never()).inc();
    verify(mockCacheBypassCounter, times(1)).inc();
    // Verify TelemetryContext behavior for transaction scenario
    // In transaction: No cache lookup attempted, only database call
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Context closure: Only 1 database context
    verify(mockTelemetryContext, times(1)).closeContext();
  }

  @Test
  void test_JdbcCacheBypassCount_malformed_hint() throws Exception {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Setup - not in transaction with malformed cache hint
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    // Query with malformed cache hint - should increment both malformed and bypass counters
    String queryWithMalformedHint = "/*+ CACHE_PARAM(ttl=invalid) */ SELECT * FROM users WHERE id = 123";
    plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{queryWithMalformedHint});
    // Verify malformed counter incremented first
    verify(mockMalformedHintCounter, times(1)).inc();
    // Verify bypass counter incremented (because configuredQueryTtl becomes null)
    verify(mockCacheBypassCounter, times(1)).inc();
    // Verify cache flow counters were NOT called
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheMissCounter, never()).inc();
    // Verify TelemetryContext behavior for transaction scenario
    // In transaction: No cache lookup attempted, only database call
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Context closure: Only 1 database context
    verify(mockTelemetryContext, times(1)).closeContext();
  }

  @Test
  void test_JdbcCacheBypassCount_double_bypass_prevention() throws Exception {
    props.setProperty("user", "testuser");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    // Setup - query that meets MULTIPLE bypass conditions
    when(mockPluginService.isInTransaction()).thenReturn(true); // Bypass condition #1
    when(mockCallable.call()).thenReturn(mockResult1);

    // Mock result set for caching
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("testdata");

    // Query that is BOTH too large AND in transaction - double bypass conditions
    String largeQueryInTransaction = "/*+ CACHE_PARAM(ttl=300s) */ SELECT * FROM table WHERE data = '"
        + RandomStringUtils.randomAlphanumeric(16384) + "'"; // >16KB AND in transaction

    // Execute
    plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{largeQueryInTransaction});

    // Verify bypass counter incremented EXACTLY ONCE (not twice)
    verify(mockCacheBypassCounter, times(1)).inc();

    // Verify cache flow counters were NOT called
    verify(mockTotalQueryCounter, times(1)).inc();
    verify(mockCacheHitCounter, never()).inc();
    verify(mockCacheMissCounter, never()).inc();

    // Verify malformed counter not called (hint is valid, just large query)
    verify(mockMalformedHintCounter, never()).inc();
    // Verify TelemetryContext behavior for transaction scenario
    // In transaction: No cache lookup attempted, only database call
    verify(mockTelemetryFactory, never()).openTelemetryContext(eq("jdbc-cache-lookup"), any());
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    // Context closure: Only 1 database context
    verify(mockTelemetryContext, times(1)).closeContext();
  }

  @Test
  void test_execute_multipleCacheHits() throws Exception {
    props.setProperty("user", "user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    final String expectedCacheKey = cacheKey(null, "public", "user", "select * from A");
    when(mockPluginService.getCurrentConnection()).thenReturn(mockConnection);
    when(mockPluginService.isInTransaction()).thenReturn(false);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.empty());
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty()).thenReturn(Optional.of("public"));
    when(mockConnection.getSchema()).thenReturn("public");
    when(mockConnection.getCatalog()).thenReturn(null);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);

    // Result set contains 1 row
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("bar1");

    ResultSet rs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
        methodName, mockCallable, new String[]{"/*+CACHE_PARAM(ttl=50s)*/ select * from A"});

    // Cached result set contains 1 row
    assertTrue(rs.next());
    assertEquals("bar1", rs.getString("fooName"));
    assertFalse(rs.next());

    rs.beforeFirst();
    byte[] serializedTestResultSet = ((CachedResultSet) rs).serializeIntoByteArray();
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(serializedTestResultSet);

    for (int i = 0; i < 10; i++) {
      ResultSet curRs = plugin.execute(ResultSet.class, SQLException.class, mockStatement,
          methodName, mockCallable, new String[]{" /*+CACHE_PARAM(ttl=50s)*/select * from A"});

      assertTrue(curRs.next());
      assertEquals("bar1", curRs.getString("fooName"));
      assertFalse(curRs.next());
    }

    verify(mockPluginService, times(12)).getCurrentConnection();
    verify(mockPluginService, times(11)).isInTransaction();
    verify(mockCacheConn, times(11)).readFromCache(expectedCacheKey);
    verify(mockPluginService, times(12)).getSessionStateService();
    verify(mockSessionStateService, times(12)).getCatalog();
    verify(mockSessionStateService, times(12)).getSchema();
    verify(mockConnection).getSchema();
    verify(mockConnection).getCatalog();
    verify(mockSessionStateService).setSchema("public");
    verify(mockCallable).call();
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockTotalQueryCounter, times(11)).inc();
    verify(mockCacheMissCounter, times(1)).inc();
    verify(mockCacheHitCounter, times(10)).inc();
    verify(mockCacheBypassCounter, never()).inc();
    // Verify TelemetryContext behavior for cache miss and hit scenario
    verify(mockTelemetryFactory, times(11)).openTelemetryContext(eq("jdbc-cache-lookup"),
        eq(TelemetryTraceLevel.NESTED));
    verify(mockTelemetryFactory, times(1)).openTelemetryContext(eq("jdbc-database-query"),
        eq(TelemetryTraceLevel.NESTED));
    verify(mockTelemetryContext, times(1)).setSuccess(false); // Cache miss
    verify(mockTelemetryContext, times(10)).setSuccess(true);  // Cache hit
    // Context closure: 2 cache contexts + 1 database context = 3 total
    verify(mockTelemetryContext, times(12)).closeContext();
  }

  @Test
  void test_execute_partitionsCacheByPostgresqlAuthorizationState() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final AuthorizationSessionState tenantAState = new AuthorizationSessionState(
        "application_user",
        "tenant_a",
        "\"tenant_a\", public",
        "[\"pg_catalog\",\"tenant_a\",\"public\"]");
    final AuthorizationSessionState tenantBState = new AuthorizationSessionState(
        "application_user",
        "tenant_b",
        "\"tenant_b\", public",
        "[\"pg_catalog\",\"tenant_b\",\"public\"]");
    final String tenantAKey =
        cacheKey("orders_db", "public", "application_user", tenantAState, query);
    final String tenantBKey =
        cacheKey("orders_db", "public", "application_user", tenantBState, query);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockSessionStateService.getAuthorizationState())
        .thenReturn(Optional.of(tenantAState), Optional.of(tenantBState));
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(tenantAKey)).thenReturn(null);
    when(mockCacheConn.readFromCache(tenantBKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1, mockResult2);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-a-order");
    when(mockResult2.next()).thenReturn(true, false);
    when(mockResult2.getObject(1)).thenReturn("tenant-b-order");

    final ResultSet tenantAResult = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});
    final ResultSet tenantBResult = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertNotEquals(tenantAKey, tenantBKey);
    assertTrue(tenantAResult.next());
    assertEquals("tenant-a-order", tenantAResult.getString("fooName"));
    assertTrue(tenantBResult.next());
    assertEquals("tenant-b-order", tenantBResult.getString("fooName"));
    verify(mockCacheConn).readFromCache(tenantAKey);
    verify(mockCacheConn).readFromCache(tenantBKey);
    verify(mockCacheConn).writeToCache(eq(tenantAKey), any(), eq(50));
    verify(mockCacheConn).writeToCache(eq(tenantBKey), any(), eq(50));
  }

  @Test
  void test_execute_partitionsCacheByMysqlAuthorizationState() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final AuthorizationSessionState tenantAState = new AuthorizationSessionState(
        "application_user@client.example",
        "application_user@%",
        "",
        "",
        "`tenant_a`@`%`",
        "orders");
    final AuthorizationSessionState tenantBState = new AuthorizationSessionState(
        "application_user@client.example",
        "application_user@%",
        "",
        "",
        "`tenant_b`@`%`",
        "orders");
    final String tenantAKey =
        cacheKey("orders", null, "application_user", tenantAState, query);
    final String tenantBKey =
        cacheKey("orders", null, "application_user", tenantBState, query);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockSessionStateService.getAuthorizationState())
        .thenReturn(Optional.of(tenantAState), Optional.of(tenantBState));
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.empty());
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(tenantAKey)).thenReturn(null);
    when(mockCacheConn.readFromCache(tenantBKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1, mockResult2);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-a-order");
    when(mockResult2.next()).thenReturn(true, false);
    when(mockResult2.getObject(1)).thenReturn("tenant-b-order");

    final ResultSet tenantAResult = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});
    final ResultSet tenantBResult = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertNotEquals(tenantAKey, tenantBKey);
    assertTrue(tenantAResult.next());
    assertEquals("tenant-a-order", tenantAResult.getString("fooName"));
    assertTrue(tenantBResult.next());
    assertEquals("tenant-b-order", tenantBResult.getString("fooName"));
    verify(mockCacheConn).readFromCache(tenantAKey);
    verify(mockCacheConn).readFromCache(tenantBKey);
    verify(mockCacheConn).writeToCache(eq(tenantAKey), any(), eq(50));
    verify(mockCacheConn).writeToCache(eq(tenantBKey), any(), eq(50));
  }

  @Test
  void test_execute_doesNotCacheWhenConnectionChangesDuringCacheMiss() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final AuthorizationSessionState authorizationState = new AuthorizationSessionState(
        "application_user",
        "tenant_a",
        "\"tenant_a\", public",
        "[\"pg_catalog\",\"tenant_a\",\"public\"]");
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", authorizationState, query);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getAuthorizationState())
        .thenReturn(Optional.of(authorizationState));
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenAnswer(invocation -> {
      plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.CONNECTION_OBJECT_CHANGED));
      return mockResult1;
    });

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertSame(mockResult1, result);
    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  @Test
  void test_notifyConnectionChanged_refreshesAuthorizationStateForPhysicalConnections()
      throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final AuthorizationSessionState authorizationState = new AuthorizationSessionState(
        "application_user",
        "tenant_a",
        "\"tenant_a\", public",
        "[\"pg_catalog\",\"tenant_a\",\"public\"]");
    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getAuthorizationState())
        .thenReturn(Optional.of(authorizationState));

    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION)));
    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.CONNECTION_OBJECT_CHANGED)));
    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.HOSTNAME)));

    verify(mockSessionStateService, times(2)).enableAuthorizationStateTracking();
    verify(mockSessionStateService, times(2)).refreshAuthorizationState();
    assertTrue(plugin.getSubscribedMethods().contains(JdbcMethod.CONNECTION_SETCATALOG.methodName));
  }

  @Test
  void test_notifyConnectionChanged_marksAuthorizationStateUnknownWhenRefreshFails()
      throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    doThrow(new SQLException("authorization state unavailable"))
        .when(mockSessionStateService).refreshAuthorizationState();

    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION)));

    verify(mockSessionStateService).enableAuthorizationStateTracking();
    verify(mockSessionStateService).markAuthorizationStateUnknown();
  }

  @Test
  void test_execute_refreshesAuthorizationStateAfterSetRole() throws Exception {
    configureAuthorizationTracking();
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockTargetDriverDialect.getAuthorizationStateImpact("SET ROLE tenant_a"))
        .thenReturn(AuthorizationStateImpact.TRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"SET ROLE tenant_a"});

    verify(mockSessionStateService).refreshAuthorizationState();
    verify(mockSessionStateService, never()).markAuthorizationStateUnknown();
  }

  @Test
  void test_execute_getsSqlFromPreparedStatementForAuthorizationTracking() throws Exception {
    configureAuthorizationTracking();
    final String sql = "SET ROLE tenant_a";
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockTargetDriverDialect.getSQLStatementText(mockPreparedStatement)).thenReturn(sql);
    when(mockTargetDriverDialect.getAuthorizationStateImpact(sql))
        .thenReturn(AuthorizationStateImpact.TRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockPreparedStatement,
        JdbcMethod.PREPAREDSTATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {});

    verify(mockTargetDriverDialect).getSQLStatementText(mockPreparedStatement);
    verify(mockSessionStateService).refreshAuthorizationState();
  }

  @Test
  void test_execute_marksAuthorizationStateUntrackedWhenPreparedStatementSqlIsUnavailable()
      throws Exception {
    configureAuthorizationTracking();
    when(mockTargetDriverDialect.getSQLStatementText(mockPreparedStatement)).thenReturn(null);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockPreparedStatement,
        JdbcMethod.PREPAREDSTATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {});

    verify(mockSessionStateService).markAuthorizationStateUntracked();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(any());
  }

  @Test
  void test_execute_marksAuthorizationStateUnknownInsideTransaction() throws Exception {
    configureAuthorizationTracking();
    when(mockConnection.getAutoCommit()).thenReturn(false);
    when(mockTargetDriverDialect.getAuthorizationStateImpact(
        "SET LOCAL search_path TO tenant_a, public"))
        .thenReturn(AuthorizationStateImpact.TRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"SET LOCAL search_path TO tenant_a, public"});

    verify(mockSessionStateService).markAuthorizationStateUnknown();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
  }

  @Test
  void test_execute_refreshesAuthorizationStateAfterCommit() throws Exception {
    configureAuthorizationTracking();
    when(mockConnection.getAutoCommit()).thenReturn(true);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockConnection,
        JdbcMethod.CONNECTION_COMMIT.methodName,
        mockCallable,
        new Object[] {});

    verify(mockSessionStateService).refreshAuthorizationState();
  }

  @ParameterizedTest
  @ValueSource(strings = {"Connection.setCatalog", "Connection.setSchema"})
  void test_execute_refreshesAuthorizationStateAfterDatabaseContextSetter(
      final String methodName) throws Exception {
    configureAuthorizationTracking();
    when(mockConnection.getAutoCommit()).thenReturn(true);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockConnection,
        methodName,
        mockCallable,
        new Object[] {"tenant_a"});

    verify(mockCallable).call();
    verify(mockSessionStateService).refreshAuthorizationState();
  }

  @Test
  void test_execute_doesNotTrackAuthorizationStateWhenTrackingIsDisabled() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"SET ROLE tenant_a"});

    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(anyString());
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockSessionStateService, never()).markAuthorizationStateUnknown();
    verify(mockSessionStateService, never()).markAuthorizationStateUntracked();
  }

  @Test
  void test_execute_marksOpaqueAuthorizationStateUntracked() throws Exception {
    configureAuthorizationTracking();
    final String sql = "SET app.tenant_id = 'tenant-a'";
    when(mockTargetDriverDialect.getAuthorizationStateImpact(sql))
        .thenReturn(AuthorizationStateImpact.UNTRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {sql});

    verify(mockSessionStateService).markAuthorizationStateUntracked();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
  }

  @Test
  void test_execute_marksAuthorizationStateUntrackedBeforeFailedBatch() throws Exception {
    configureAuthorizationTracking();
    final BatchUpdateException expectedException = new BatchUpdateException();
    when(mockCallable.call()).thenThrow(expectedException);

    final BatchUpdateException actualException = assertThrows(
        BatchUpdateException.class,
        () -> plugin.execute(
            Void.class,
            BatchUpdateException.class,
            mockStatement,
            JdbcMethod.STATEMENT_EXECUTEBATCH.methodName,
            mockCallable,
            new Object[] {}));

    assertSame(expectedException, actualException);
    verify(mockSessionStateService).markAuthorizationStateUntracked();
    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(anyString());
    verify(mockSessionStateService, never()).markAuthorizationStateUnknown();
  }

  @Test
  void test_execute_marksAuthorizationStateUnknownAfterFailedStateChange() throws Exception {
    configureAuthorizationTracking();
    final String sql = "USE tenant_b; SELECT * FROM missing_table";
    final SQLException expectedException = new SQLException();
    when(mockTargetDriverDialect.getAuthorizationStateImpact(sql))
        .thenReturn(AuthorizationStateImpact.TRACKED);
    when(mockCallable.call()).thenThrow(expectedException);

    final SQLException actualException = assertThrows(
        SQLException.class,
        () -> plugin.execute(
            Void.class,
            SQLException.class,
            mockStatement,
            JdbcMethod.STATEMENT_EXECUTE.methodName,
            mockCallable,
            new Object[] {sql}));

    assertSame(expectedException, actualException);
    verify(mockSessionStateService).markAuthorizationStateUnknown();
    verify(mockSessionStateService, never()).markAuthorizationStateUntracked();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
  }

  @Test
  void test_notifyConnectionChanged_doesNotTrackUnsupportedDialects() throws SQLException {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(false);

    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION)));

    verify(mockSessionStateService, never()).enableAuthorizationStateTracking();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
  }

  @Test
  void test_execute_bypassesCacheForUnsupportedDialectWhenDatabaseMultiTenancyIsEnabled()
      throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(false);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ select * from orders"});

    assertSame(mockResult1, result);
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  @Test
  void test_notifyConnectionChanged_preservesLegacyBehaviorByDefault() throws SQLException {
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);

    assertEquals(
        OldConnectionSuggestedAction.NO_OPINION,
        plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION)));

    verify(mockSessionStateService, never()).enableAuthorizationStateTracking();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertEquals(6, plugin.getSubscribedMethods().size());
    assertFalse(plugin.getSubscribedMethods().contains(JdbcMethod.CONNECTION_COMMIT.methodName));
  }

  @Test
  void test_execute_cachesWhenDatabaseMultiTenancyIsDisabled() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "false");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", query);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-order");

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertTrue(result.next());
    assertEquals("tenant-order", result.getString("fooName"));
    assertFalse(result.next());
    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockSessionStateService, times(2)).getCatalog();
    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(anyString());
    verify(mockSessionStateService, never()).hasUntrackedAuthorizationState();
    verify(mockSessionStateService, never()).getAuthorizationState();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
  }

  @Test
  void test_execute_cachesCallableStatementWhenDatabaseMultiTenancyIsDisabled() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "false");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "call get_orders()";
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", query);

    when(mockTargetDriverDialect.getSQLQueryString(mockPreparedStatement))
        .thenReturn("/*+CACHE_PARAM(ttl=50s)*/ " + query);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-order");

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockPreparedStatement,
        "CallableStatement.executeQuery",
        mockCallable,
        new Object[] {});

    assertTrue(result.next());
    assertEquals("tenant-order", result.getString("fooName"));
    assertFalse(result.next());
    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(anyString());
  }

  @Test
  void test_execute_cachesMultiStatementQueryWhenDatabaseMultiTenancyIsDisabled() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "false");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders; select * from audit_log";
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", query);

    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-order");

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertTrue(result.next());
    assertEquals("tenant-order", result.getString("fooName"));
    assertFalse(result.next());
    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
    verify(mockTargetDriverDialect, never()).getAuthorizationStateImpact(anyString());
  }

  @Test
  void test_execute_preservesLegacyTransactionWriteWhenDatabaseMultiTenancyIsDisabled()
      throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "false");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", query);

    when(mockPluginService.isInTransaction()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-order");

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertTrue(result.next());
    assertEquals("tenant-order", result.getString("fooName"));
    assertFalse(result.next());
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
  }

  @Test
  void test_execute_usesPreviouslyAcquiredPostgresqlAuthorizationState() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    props.setProperty("user", "application_user");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    final String query = "select * from orders";
    final AuthorizationSessionState authorizationState = new AuthorizationSessionState(
        "application_user",
        "tenant_a",
        "\"tenant_a\", public",
        "[\"pg_catalog\",\"tenant_a\",\"public\"]");
    final String expectedCacheKey =
        cacheKey("orders_db", "public", "application_user", authorizationState, query);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getAuthorizationState())
        .thenReturn(Optional.of(authorizationState));
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCacheConn.readFromCache(expectedCacheKey)).thenReturn(null);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-a-order");

    plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
  }

  @Test
  void test_execute_bypassesCacheWhenAuthorizationStateCannotBeRead() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.getAuthorizationState()).thenReturn(Optional.empty());
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ select * from orders"});

    assertSame(mockResult1, result);
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockCacheBypassCounter).inc();
  }

  @Test
  void test_execute_bypassesCacheForUntrackedAuthorizationState() throws Exception {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);

    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.hasUntrackedAuthorizationState()).thenReturn(true);
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ select * from orders"});

    assertSame(mockResult1, result);
    verify(mockSessionStateService, never()).getAuthorizationState();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockCacheBypassCounter).inc();
  }

  @Test
  void test_execute_bypassesCacheForAuthorizationStateChangingQuery() throws Exception {
    configureAuthorizationTracking();

    final String query = "SELECT set_config('search_path', 'tenant_a, public', false)";
    when(mockTargetDriverDialect.getAuthorizationStateImpact(anyString()))
        .thenReturn(AuthorizationStateImpact.UNTRACKED);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertSame(mockResult1, result);
    verify(mockSessionStateService).markAuthorizationStateUntracked();
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockCacheBypassCounter).inc();
  }

  @Test
  void test_execute_bypassesCacheForSessionDependentQueryWithoutChangingState() throws Exception {
    configureAuthorizationTracking();
    // Provide everything a cache key needs, so only the UNCACHEABLE classification prevents caching.
    when(mockSessionStateService.getAuthorizationState()).thenReturn(Optional.of(
        new AuthorizationSessionState(
            "application_user",
            "tenant_a",
            "\"tenant_a\", public",
            "[\"pg_catalog\",\"tenant_a\",\"public\"]")));
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);

    final String query = "SELECT * FROM orders WHERE tenant_id = current_setting('app.tenant_id')";
    when(mockTargetDriverDialect.getAuthorizationStateImpact(anyString()))
        .thenReturn(AuthorizationStateImpact.UNCACHEABLE);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ " + query});

    assertSame(mockResult1, result);
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
    verify(mockSessionStateService, never()).markAuthorizationStateUntracked();
    verify(mockSessionStateService, never()).markAuthorizationStateUnknown();
    verify(mockSessionStateService, never()).refreshAuthorizationState();
    verify(mockCacheBypassCounter).inc();
  }

  void compareResults(final ResultSet expected, final ResultSet actual) throws SQLException {
    int i = 1;
    while (expected.next() && actual.next()) {
      assertEquals(expected.getObject(i), actual.getObject(i));
      i++;
    }
  }

  @Test
  void test_notifyConnectionChanged_withAutoCommitOffMarksStateUnknownWithoutQuery()
      throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    when(mockConnection.getAutoCommit()).thenReturn(false);

    plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.CONNECTION_OBJECT_CHANGED));

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());
    assertHintedQueryBypassesCache();
  }

  @Test
  void test_notifyConnectionChanged_insideTransactionMarksStateUnknownWithoutQuery()
      throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockPluginService.isInTransaction()).thenReturn(true);

    plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.CONNECTION_OBJECT_CHANGED));

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());
  }

  @ParameterizedTest
  @ValueSource(strings = {"Connection.commit", "Connection.rollback"})
  void test_execute_transactionEndWithAutoCommitOffMarksKnownStateUnknown(
      final String transactionMethod) throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(false);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockConnection,
        transactionMethod,
        mockCallable,
        new Object[] {});

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());
    assertHintedQueryBypassesCache();
  }

  @ParameterizedTest
  @ValueSource(strings = {"COMMIT", "ROLLBACK"})
  void test_execute_transactionEndStatementWithAutoCommitOffMarksKnownStateUnknown(
      final String sql) throws Exception {
    // MySQL and MariaDB report these statements as having no authorization impact.
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(false);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {sql});

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());
    assertHintedQueryBypassesCache();
  }

  @Test
  void test_execute_postgresqlCommitStatementWithAutoCommitOffMarksStateUnknown()
      throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(false);
    when(mockTargetDriverDialect.getAuthorizationStateImpact("COMMIT"))
        .thenReturn(AuthorizationStateImpact.TRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"COMMIT"});

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());
  }

  @Test
  void test_execute_setAutoCommitTrueAfterTransactionRefreshesKnownState() throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(false, true);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockConnection,
        JdbcMethod.CONNECTION_SETAUTOCOMMIT.methodName,
        mockCallable,
        new Object[] {true});

    verify(mockSessionStateService).refreshAuthorizationState();
    assertSame(TENANT_B_STATE, state.get());
  }

  @Test
  void test_execute_setAutoCommitStatementAfterTransactionRefreshesKnownState() throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(false, true);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"SET autocommit=1"});

    verify(mockSessionStateService).refreshAuthorizationState();
    assertSame(TENANT_B_STATE, state.get());
  }

  @Test
  void test_execute_setRoleInsideBeginStaysUnknownUntilCommit() throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    state.set(TENANT_A_STATE);
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockPluginService.isInTransaction()).thenReturn(true);
    when(mockTargetDriverDialect.getAuthorizationStateImpact("SET ROLE tenant_b"))
        .thenReturn(AuthorizationStateImpact.TRACKED);

    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"SET ROLE tenant_b"});

    verify(mockSessionStateService, never()).refreshAuthorizationState();
    assertNull(state.get());

    when(mockPluginService.isInTransaction()).thenReturn(false);
    plugin.execute(
        Void.class,
        SQLException.class,
        mockStatement,
        JdbcMethod.STATEMENT_EXECUTE.methodName,
        mockCallable,
        new Object[] {"COMMIT"});

    verify(mockSessionStateService).refreshAuthorizationState();
    assertSame(TENANT_B_STATE, state.get());
  }

  @Test
  void test_execute_poolTurningAutoCommitOffAfterConnectStopsCachingAfterCommit()
      throws Exception {
    configureAuthorizationTracking();
    final AtomicReference<AuthorizationSessionState> state = useStatefulAuthorizationState();
    when(mockConnection.getAutoCommit()).thenReturn(true);

    // The state is read at connect, before the pool turns auto-commit off.
    plugin.notifyConnectionChanged(EnumSet.of(NodeChangeOptions.INITIAL_CONNECTION));
    assertSame(TENANT_B_STATE, state.get());

    when(mockConnection.getAutoCommit()).thenReturn(false);
    plugin.execute(
        Void.class,
        SQLException.class,
        mockConnection,
        JdbcMethod.CONNECTION_COMMIT.methodName,
        mockCallable,
        new Object[] {});

    verify(mockSessionStateService, times(1)).refreshAuthorizationState();
    assertNull(state.get());
    assertHintedQueryBypassesCache();
  }

  @Test
  void test_execute_multiTenancyCacheKeyHasStableFormat() throws Exception {
    props.setProperty("user", "application_user");
    configureAuthorizationTracking();
    final String expectedCacheKey = "9:orders_db6:public16:application_user"
        + "16:application_user8:tenant_a18:\"tenant_a\", public"
        + "34:[\"pg_catalog\",\"tenant_a\",\"public\"]0:0:20:select * from orders";

    when(mockSessionStateService.getAuthorizationState()).thenReturn(Optional.of(TENANT_A_STATE));
    when(mockSessionStateService.getCatalog()).thenReturn(Optional.of("orders_db"));
    when(mockSessionStateService.getSchema()).thenReturn(Optional.of("public"));
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCallable.call()).thenReturn(mockResult1);
    when(mockResult1.next()).thenReturn(true, false);
    when(mockResult1.getObject(1)).thenReturn("tenant-a-order");

    plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ select * from orders"});

    verify(mockCacheConn).readFromCache(expectedCacheKey);
    verify(mockCacheConn).writeToCache(eq(expectedCacheKey), any(), eq(50));
  }

  /**
   * Backs the mocked session state service with a real value: a refresh reads
   * {@link #TENANT_B_STATE}, and marking the state unknown clears it.
   */
  private AtomicReference<AuthorizationSessionState> useStatefulAuthorizationState()
      throws SQLException {
    final AtomicReference<AuthorizationSessionState> state = new AtomicReference<>();
    when(mockSessionStateService.getAuthorizationState())
        .thenAnswer(invocation -> Optional.ofNullable(state.get()));
    doAnswer(invocation -> {
      state.set(TENANT_B_STATE);
      return null;
    }).when(mockSessionStateService).refreshAuthorizationState();
    doAnswer(invocation -> {
      state.set(null);
      return null;
    }).when(mockSessionStateService).markAuthorizationStateUnknown();
    return state;
  }

  private void assertHintedQueryBypassesCache() throws Exception {
    when(mockConnection.getMetaData()).thenReturn(mockDbMetadata);
    when(mockCallable.call()).thenReturn(mockResult1);

    final ResultSet result = plugin.execute(
        ResultSet.class,
        SQLException.class,
        mockStatement,
        methodName,
        mockCallable,
        new String[] {"/*+CACHE_PARAM(ttl=50s)*/ select * from orders"});

    assertSame(mockResult1, result);
    verify(mockCacheConn, never()).readFromCache(anyString());
    verify(mockCacheConn, never()).writeToCache(anyString(), any(), anyInt());
  }

  private void configureAuthorizationTracking() {
    props.setProperty("cacheEnableDatabaseMultiTenancy", "true");
    plugin = new RemoteQueryCachePlugin(mockServicesContainer, props);
    plugin.setCacheConnection(mockCacheConn);
    when(mockTargetDriverDialect.supportsAuthorizationSessionState()).thenReturn(true);
    when(mockPluginService.getSessionStateService()).thenReturn(mockSessionStateService);
    when(mockSessionStateService.isAuthorizationStateTrackingEnabled()).thenReturn(true);
  }

  private static String cacheKey(
      final String catalog,
      final String schema,
      final String user,
      final String query) {
    return String.join(
        "_",
        catalog == null ? "null" : catalog,
        schema == null ? "null" : schema,
        user,
        query == null ? "null" : query);
  }

  private static String cacheKey(
      final String catalog,
      final String schema,
      final String user,
      final AuthorizationSessionState authorizationState,
      final String query) {
    final StringBuilder cacheKey = new StringBuilder();
    appendCacheKeyPart(cacheKey, catalog);
    appendCacheKeyPart(cacheKey, schema);
    appendCacheKeyPart(cacheKey, user);
    if (authorizationState != null) {
      appendCacheKeyPart(cacheKey, authorizationState.getSessionUser());
      appendCacheKeyPart(cacheKey, authorizationState.getCurrentUser());
      appendCacheKeyPart(cacheKey, authorizationState.getSearchPath());
      appendCacheKeyPart(cacheKey, authorizationState.getResolvedSearchPath());
      appendCacheKeyPart(cacheKey, authorizationState.getActiveRoles());
      appendCacheKeyPart(cacheKey, authorizationState.getCurrentDatabase());
    }
    appendCacheKeyPart(cacheKey, query);
    return cacheKey.toString();
  }

  private static void appendCacheKeyPart(final StringBuilder cacheKey, final String value) {
    if (value == null) {
      cacheKey.append("-1:");
      return;
    }
    cacheKey.append(value.length()).append(':').append(value);
  }
}
