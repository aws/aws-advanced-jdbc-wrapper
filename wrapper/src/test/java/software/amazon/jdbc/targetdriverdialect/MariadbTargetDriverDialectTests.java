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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.MariaDbDataSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.states.AuthorizationSessionState;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect.AuthorizationStateImpact;

public class MariadbTargetDriverDialectTests {
  @Mock private PreparedStatement mockStatement;
  @Mock private Connection mockConnection;
  @Mock private Statement mockJdbcStatement;
  @Mock private ResultSet mockResultSet;
  private final MariadbTargetDriverDialect dialect = new MariadbTargetDriverDialect();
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
    when(mockStatement.toString()).thenReturn("ClientPreparedStatement{sql:'select * from T where A=1', parameters:[]}")
      .thenReturn("ClientPreparedStatement{sql:'/* CACHE_PARAM(ttl=50s) */ select id, title from "
          + "Book b where b.id=1', parameters:[]} ")
      .thenReturn("not a proper response").thenReturn(null);
    assertEquals("'select * from T where A=1', parameters:[]}", dialect.getSQLQueryString(mockStatement));
    assertEquals("'/* CACHE_PARAM(ttl=50s) */ select id, title from Book b where b.id=1', parameters:[]} ",
        dialect.getSQLQueryString(mockStatement));
    assertNull(dialect.getSQLQueryString(mockStatement));
    assertNull(dialect.getSQLQueryString(mockStatement));
  }

  @Test
  void testGetStatementTextFromPreparedStatement() {
    when(mockStatement.toString())
        .thenReturn("ClientPreparedStatement{sql:'SET ROLE tenant_b', parameters:[]}")
        .thenReturn("ServerPreparedStatement{sql:'USE tenant_b', parameters:[]}")
        .thenReturn("not a proper response")
        .thenReturn(null);
    assertEquals("SET ROLE tenant_b", dialect.getSQLStatementText(mockStatement));
    assertEquals("USE tenant_b", dialect.getSQLStatementText(mockStatement));
    assertNull(dialect.getSQLStatementText(mockStatement));
    assertNull(dialect.getSQLStatementText(mockStatement));
  }

  @Test
  void tracksAuthorizationStateChangesFromPreparedStatements() {
    when(mockStatement.toString())
        .thenReturn("ClientPreparedStatement{sql:'SET ROLE tenant_b', parameters:[]}");
    assertEquals(
        AuthorizationStateImpact.TRACKED,
        dialect.getAuthorizationStateImpact(dialect.getSQLStatementText(mockStatement)));
  }

  @Test
  void tracksSessionAuthorizationChanges() {
    assertEquals(
        AuthorizationStateImpact.TRACKED,
        dialect.getAuthorizationStateImpact("SET SESSION AUTHORIZATION 'tenant_b'@'%'"));
  }

  @Test
  void readsAuthorizationSessionState() throws SQLException {
    when(mockConnection.createStatement()).thenReturn(mockJdbcStatement);
    when(mockJdbcStatement.executeQuery(anyString())).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getString(1)).thenReturn("application_user@client.example");
    when(mockResultSet.getString(2)).thenReturn("application_user@%");
    when(mockResultSet.getString(3)).thenReturn("tenant_a");
    when(mockResultSet.getString(4)).thenReturn("orders");

    assertEquals(Optional.of(new AuthorizationSessionState(
        "application_user@client.example",
        "application_user@%",
        "",
        "",
        "tenant_a",
        "orders")), dialect.readAuthorizationSessionState(mockConnection));
  }

  @Test
  void prepareTargetDataSource_addsPermitMysqlSchemeForMysqlUrl() throws SQLException {
    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mysql://host:3306/db", new Properties());

    assertEquals("jdbc:mysql://host:3306/db?permitMysqlScheme", url);
  }

  @Test
  void prepareTargetDataSource_keepsExistingQueryStringAndSkipsDuplicates() throws SQLException {
    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mysql://host:3306/db?permitMysqlScheme&sslMode=trust", new Properties());

    assertEquals("jdbc:mysql://host:3306/db?permitMysqlScheme&sslMode=trust", url);
  }

  @Test
  void prepareTargetDataSource_leavesMariadbUrlUnchanged() throws SQLException {
    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mariadb://host:3306/db", new Properties());

    assertEquals("jdbc:mariadb://host:3306/db", url);
  }

  @Test
  void prepareTargetDataSource_addsTimeoutsInMilliseconds() throws SQLException {
    final Properties props = new Properties();
    props.setProperty("connectTimeout", "10000");
    props.setProperty("socketTimeout", "2000");

    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mariadb://host:3306/db", props);

    assertTrue(url.contains("connectTimeout=10000"), url);
    assertTrue(url.contains("socketTimeout=2000"), url);
  }

  @Test
  void prepareTargetDataSource_forwardsTargetDriverPropertiesButNotCredentials() throws SQLException {
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.USER.name, "alice");
    props.setProperty(PropertyDefinition.PASSWORD.name, "secret");
    props.setProperty(PropertyDefinition.PLUGINS.name, "failover2,efm2");
    props.setProperty(PropertyDefinition.DATABASE.name, "db");
    // Unknown to the wrapper, therefore a target driver option. MariaDB data sources have no bean
    // setter for it, so it has to travel in the URL.
    props.setProperty("allowPublicKeyRetrieval", "true");

    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mysql://host:3306/db", props);

    assertEquals("jdbc:mysql://host:3306/db?permitMysqlScheme&allowPublicKeyRetrieval=true", url);
  }

  @Test
  void prepareTargetDataSource_urlWithForwardedPropertiesIsAcceptedByTheDriver() throws SQLException {
    final Properties props = new Properties();
    props.setProperty("allowPublicKeyRetrieval", "true");
    props.setProperty(PropertyDefinition.SOCKET_TIMEOUT.name, "2000");

    final MariaDbDataSource dataSource = new MariaDbDataSource();
    final String url = dialect.prepareTargetDataSource(dataSource, "jdbc:mysql://host:3306/db", props);
    dataSource.setUrl(url);

    assertTrue(dataSource.getUrl().contains("allowPublicKeyRetrieval=true"), dataSource.getUrl());
    assertTrue(dataSource.getUrl().contains("socketTimeout=2000"), dataSource.getUrl());
  }

  @Test
  void prepareTargetDataSource_doesNotForwardLoginTimeout() throws SQLException {
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.LOGIN_TIMEOUT.name, "5000");

    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mariadb://host:3306/db", props);

    assertEquals("jdbc:mariadb://host:3306/db", url);
  }

  @Test
  void prepareTargetDataSource_doesNotOverrideTimeoutsAlreadyInUrl() throws SQLException {
    final Properties props = new Properties();
    props.setProperty("socketTimeout", "2000");

    final String url = dialect.prepareTargetDataSource(
        new MariaDbDataSource(), "jdbc:mariadb://host:3306/db?socketTimeout=500", props);

    assertEquals("jdbc:mariadb://host:3306/db?socketTimeout=500", url);
  }
}
