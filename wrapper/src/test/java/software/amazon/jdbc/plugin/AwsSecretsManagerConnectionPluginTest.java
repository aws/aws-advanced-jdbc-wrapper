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

package software.amazon.jdbc.plugin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin.REGION_PROPERTY;
import static software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin.SECRETS_MANAGER_CONNECT_RETRY_INTERVAL_MS_PROPERTY;
import static software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin.SECRETS_MANAGER_CONNECT_RETRY_TIMEOUT_MS_PROPERTY;
import static software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin.SECRET_ID_PROPERTY;

import com.mysql.cj.exceptions.CJException;
import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.secretsmanager.model.SecretsManagerException;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.PluginServiceImpl;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.authentication.AwsCredentialsManager;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.DialectManager;
import software.amazon.jdbc.exceptions.ExceptionHandler;
import software.amazon.jdbc.exceptions.ExceptionManager;
import software.amazon.jdbc.exceptions.MySQLExceptionHandler;
import software.amazon.jdbc.exceptions.PgExceptionHandler;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin.Secret;
import software.amazon.jdbc.profile.ConfigurationProfile;
import software.amazon.jdbc.profile.ConfigurationProfileBuilder;
import software.amazon.jdbc.states.SessionStateService;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.CoreServicesContainer;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.IamAuthUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.storage.StorageService;
import software.amazon.jdbc.util.telemetry.GaugeCallable;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryGauge;

@SuppressWarnings({"resource", "unchecked"})
public class AwsSecretsManagerConnectionPluginTest {

  private static final String TEST_PG_PROTOCOL = "jdbc:aws-wrapper:postgresql:";
  private static final String TEST_MYSQL_PROTOCOL = "jdbc:aws-wrapper:mysql:";
  private static final String TEST_REGION = "us-east-2";
  private static final String TEST_SECRET_ID = "secretId";
  private static final String TEST_USERNAME = "testUser";
  private static final String TEST_PASSWORD = "testPassword";
  private static final String TEST_EXPIRED_USERNAME = "expiredUser";
  private static final String TEST_EXPIRED_PASSWORD = "expiredPass";
  private static final String VALID_SECRET_STRING =
      "{\"username\": \"" + TEST_USERNAME + "\", \"password\": \"" + TEST_PASSWORD + "\"}";
  private static final String INVALID_SECRET_STRING = "{username: invalid, password: invalid}";
  private static final String TEST_HOST = "test-domain";
  private static final String TEST_SQL_ERROR = "SQL exception error message";
  private static final String UNHANDLED_ERROR_CODE = "HY000";
  private static final String PG_ACCESS_ERROR = "28P01";
  private static final int TEST_PORT = 5432;
  private static final long EXPIRATION_TIME = 900;
  // The cached secret is keyed on the AWS identity that read it, so tests sign with fixed credentials.
  private static final AwsCredentialsProvider TEST_CREDENTIALS_PROVIDER =
      StaticCredentialsProvider.create(AwsBasicCredentials.create("AKIDTESTKEY", "test-secret-key"));
  private static final String SECRET_CACHE_KEY = AwsSecretsManagerConnectionPlugin.buildSecretCacheKey(
      TEST_SECRET_ID, TEST_REGION, null,
      IamAuthUtils.getCredentialsIdentity(TEST_CREDENTIALS_PROVIDER.resolveCredentials()),
      "username", "password");
  private static final AwsSecretsManagerConnectionPlugin.Secret TEST_SECRET =
      new AwsSecretsManagerConnectionPlugin.Secret(
          TEST_USERNAME,
          TEST_PASSWORD,
          Instant.now().plusSeconds(EXPIRATION_TIME));
  private static final HostSpec TEST_HOSTSPEC = new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
      .host(TEST_HOST).port(TEST_PORT).build();
  private static final GetSecretValueResponse VALID_GET_SECRET_VALUE_RESPONSE =
      GetSecretValueResponse.builder().secretString(VALID_SECRET_STRING).build();
  private static final GetSecretValueResponse INVALID_GET_SECRET_VALUE_RESPONSE =
      GetSecretValueResponse.builder().secretString(INVALID_SECRET_STRING).build();
  private static final Properties TEST_PROPS = new Properties();
  private AwsSecretsManagerConnectionPlugin plugin;

  private AutoCloseable closeable;
  private final Properties savedSystemProperties = new Properties();

  @Mock FullServicesContainer mockServicesContainer;
  @Mock SecretsManagerClient mockSecretsManagerClient;
  @Mock GetSecretValueRequest mockGetValueRequest;
  @Mock JdbcCallable<Connection, SQLException> connectFunc;
  @Mock Connection mockConnection;
  @Mock PluginServiceImpl mockService;
  @Mock StorageService mockStorageService;
  @Mock ConnectionPluginManager mockConnectionPluginManager;
  @Mock Dialect mockTopologyAwareDialect;
  @Mock DialectManager mockDialectManager;
  @Mock private TelemetryFactory mockTelemetryFactory;
  @Mock TelemetryContext mockTelemetryContext;
  @Mock TelemetryCounter mockTelemetryCounter;
  @Mock TelemetryGauge mockTelemetryGauge;
  @Mock TargetDriverDialect mockTargetDriverDialect;
  ConfigurationProfile configurationProfile = ConfigurationProfileBuilder.get().withName("test").build();

  @Mock SessionStateService mockSessionStateService;

  @BeforeEach
  public void init() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
    AwsCredentialsManager.setCustomHandler((hostSpec, props) -> TEST_CREDENTIALS_PROVIDER);

    REGION_PROPERTY.set(TEST_PROPS, TEST_REGION);
    SECRET_ID_PROPERTY.set(TEST_PROPS, TEST_SECRET_ID);

    when(mockDialectManager.getDialect(anyString(), anyString(), any(Properties.class)))
        .thenReturn(mockTopologyAwareDialect);

    when(mockServicesContainer.getConnectionPluginManager()).thenReturn(mockConnectionPluginManager);
    when(mockServicesContainer.getPluginService()).thenReturn(mockService);
    when(mockServicesContainer.getStorageService()).thenReturn(mockStorageService);
    when(mockService.getTelemetryFactory()).thenReturn(mockTelemetryFactory);
    when(mockConnectionPluginManager.getTelemetryFactory()).thenReturn(mockTelemetryFactory);
    when(mockTelemetryFactory.openTelemetryContext(anyString(), any())).thenReturn(mockTelemetryContext);
    when(mockTelemetryFactory.openTelemetryContext(eq(null), any())).thenReturn(mockTelemetryContext);
    when(mockTelemetryFactory.createCounter(anyString())).thenReturn(mockTelemetryCounter);
    // noinspection unchecked
    when(mockTelemetryFactory.createGauge(anyString(), any(GaugeCallable.class))).thenReturn(mockTelemetryGauge);

    this.plugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    when(mockDialectManager.getDialect(anyString(), anyString(), any(Properties.class)))
        .thenReturn(mockTopologyAwareDialect);

    when(mockService.getHostSpecBuilder()).thenReturn(new HostSpecBuilder(new SimpleHostAvailabilityStrategy()));
  }

  @AfterEach
  void cleanUp() throws Exception {
    AwsCredentialsManager.resetCustomHandler();
    AwsCredentialsManager.clearReusableProviders();
    restoreSystemProperties();
    closeable.close();
    CoreServicesContainer.getInstance().getStorageService().clear(Secret.class);
    TEST_PROPS.clear();
  }

  /**
   * A cached Secret holds the user name and password already picked with one configuration's JSON key
   * names. A plugin that reads other keys of the same secret must not be served that entry, so it goes
   * to Secrets Manager and stores its own Secret under its own key.
   */
  @Test
  public void testDifferentSecretKeyNamesDoNotShareACacheEntry() throws SQLException {
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    final Properties props = new Properties();
    REGION_PROPERTY.set(props, TEST_REGION);
    SECRET_ID_PROPERTY.set(props, TEST_SECRET_ID);
    AwsSecretsManagerConnectionPlugin.SECRETS_MANAGER_SECRET_USERNAME_PROPERTY.set(props, "app_user");
    AwsSecretsManagerConnectionPlugin.SECRETS_MANAGER_SECRET_PASSWORD_PROPERTY.set(props, "app_password");
    when(mockSecretsManagerClient.getSecretValue(mockGetValueRequest)).thenReturn(
        GetSecretValueResponse.builder()
            .secretString("{\"app_user\": \"appUser\", \"app_password\": \"appPass\", \""
                + "username\": \"" + TEST_USERNAME + "\", \"password\": \"" + TEST_PASSWORD + "\"}")
            .build());
    final AwsSecretsManagerConnectionPlugin appPlugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer, props, (host, r) -> mockSecretsManagerClient, (id) -> mockGetValueRequest);
    final String appCacheKey = AwsSecretsManagerConnectionPlugin.buildSecretCacheKey(
        TEST_SECRET_ID, TEST_REGION, null,
        IamAuthUtils.getCredentialsIdentity(TEST_CREDENTIALS_PROVIDER.resolveCredentials()),
        "app_user", "app_password");
    assertNotEquals(SECRET_CACHE_KEY, appCacheKey);
    assertEquals(appCacheKey, appPlugin.getSecretCacheKey(appPlugin.resolveCredentials(TEST_HOSTSPEC)));

    appPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, props, true, this.connectFunc);

    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(mockStorageService).set(eq(appCacheKey), any(Secret.class));
    assertEquals("appUser", props.get(PropertyDefinition.USER.name));
    assertEquals("appPass", props.get(PropertyDefinition.PASSWORD.name));
  }

  /**
   * The plugin will successfully open a connection with a cached secret.
   */
  @Test
  public void testConnectWithCachedSecrets() throws SQLException {
    // Add initial cached secret to be used for a connection.
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);

    this.plugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    verify(this.mockSecretsManagerClient, never()).getSecretValue(this.mockGetValueRequest);
    verify(this.connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  /**
   * The plugin will attempt to open a connection with an empty secret cache. The plugin will fetch the secret from the
   * AWS Secrets Manager.
   */
  @Test
  public void testConnectWithNewSecrets() throws SQLException {
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    this.plugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    verify(mockStorageService, times(1)).set(any(), any());
    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @ParameterizedTest
  @MethodSource("missingArguments")
  public void testMissingRequiredParameters(final Properties properties) {
    assertThrows(RuntimeException.class, () -> new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        properties,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest));
  }

  /**
   * The plugin will attempt to open a connection with a cached secret, but it will fail with a generic SQL exception.
   * In this case, the plugin will rethrow the error back to the user.
   */
  @Test
  public void testFailedInitialConnectionWithUnhandledError() throws SQLException {
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    final SQLException failedFirstConnectionGenericException = new SQLException(TEST_SQL_ERROR, UNHANDLED_ERROR_CODE);
    doThrow(failedFirstConnectionGenericException).when(connectFunc).call();

    final SQLException connectionFailedException = assertThrows(
        SQLException.class,
        () -> this.plugin.connect(
            TEST_PG_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    assertEquals(TEST_SQL_ERROR, connectionFailedException.getMessage());
    verify(this.mockSecretsManagerClient, never()).getSecretValue(this.mockGetValueRequest);
    verify(connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  /**
   * The plugin will attempt to open a connection with a cached secret, but it will fail with an access error. In this
   * case, the plugin will fetch the secret and will retry the connection.
   */
  @ParameterizedTest
  @MethodSource("provideExceptionCodeForDifferentDrivers")
  public void testConnectWithNewSecretsAfterTryingWithCachedSecrets(
      String accessError,
      String protocol,
      ExceptionHandler exceptionHandler) throws SQLException {
    PluginServiceImpl pluginServiceImpl = getPluginService(protocol);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    this.plugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    // Fail the initial connection attempt with cached secret.
    // Second attempt should be successful.
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    final SQLException failedFirstConnectionAccessException = new SQLException(TEST_SQL_ERROR,
        accessError);
    doThrow(failedFirstConnectionAccessException).when(connectFunc).call();
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(exceptionHandler);

    assertThrows(
        SQLException.class,
        () -> this.plugin.connect(
            TEST_PG_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(connectFunc, times(2)).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  private @NotNull PluginServiceImpl getPluginService(String protocol) throws SQLException {
    return new PluginServiceImpl(
        mockServicesContainer,
        new ExceptionManager(),
        TEST_PROPS,
        "url",
        protocol,
        mockDialectManager,
        mockTargetDriverDialect,
        configurationProfile,
        mockSessionStateService);
  }

  /**
   * The plugin will attempt to open a connection after fetching a secret, but it will fail because the returned secret
   * could not be parsed.
   */
  @Test
  public void testFailedToReadSecrets() throws SQLException {
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(INVALID_GET_SECRET_VALUE_RESPONSE);

    final SQLException readSecretsFailedException =
        assertThrows(
            SQLException.class,
            () -> this.plugin.connect(
                TEST_PG_PROTOCOL,
                TEST_HOSTSPEC,
                TEST_PROPS,
                true,
                this.connectFunc));

    assertEquals(
        readSecretsFailedException.getMessage(),
        Messages.get(
            "AwsSecretsManagerConnectionPlugin.failedToFetchDbCredentials"));
    verify(mockStorageService, never()).set(any(), any());
    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(this.connectFunc, never()).call();
  }

  /**
   * The plugin will attempt to open a connection after fetching a secret, but it will fail because an exception was
   * thrown by the AWS Secrets Manager.
   */
  @Test
  public void testFailedToGetSecrets() throws SQLException {
    doThrow(SecretsManagerException.class).when(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);

    final SQLException getSecretsFailedException =
        assertThrows(
            SQLException.class,
            () -> this.plugin.connect(
                TEST_PG_PROTOCOL,
                TEST_HOSTSPEC,
                TEST_PROPS,
                true,
                this.connectFunc));

    assertEquals(
        getSecretsFailedException.getMessage(),
        Messages.get(
            "AwsSecretsManagerConnectionPlugin.failedToFetchDbCredentials"));
    verify(mockStorageService, never()).set(any(), any());
    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(this.connectFunc, never()).call();
  }

  @Test
  public void testEndpointConnectionFailureUsesGeneralErrorSqlState() throws SQLException {
    final SdkClientException endpointException = SdkClientException.create("endpoint unavailable");
    final AwsSecretsManagerConnectionPlugin endpointFailurePlugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, region) -> {
          throw endpointException;
        },
        (id) -> mockGetValueRequest);

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> endpointFailurePlugin.connect(
            TEST_PG_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    assertEquals("HY000", exception.getSQLState());
    assertEquals(
        Messages.get(
            "AwsSecretsManagerConnectionPlugin.endpointOverrideInvalidConnection",
            new Object[] {endpointException.getMessage()}),
        exception.getMessage());
    assertSame(endpointException, exception.getCause());
    verify(this.connectFunc, never()).call();
  }

  @ParameterizedTest
  @ValueSource(strings = {"28000", "28P01"})
  public void testFailedInitialConnectionWithWrappedGenericError(final String accessError) throws SQLException {
    PluginServiceImpl pluginServiceImpl = getPluginService(TEST_PG_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    this.plugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    // Fail the initial connection attempt with a wrapped exception.
    // Second attempt should be successful.
    final SQLException targetException = new SQLException(TEST_SQL_ERROR, accessError);
    final SQLException wrappedException = new SQLException(targetException);
    doThrow(wrappedException).when(connectFunc).call();
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());

    assertThrows(
        SQLException.class,
        () -> this.plugin.connect(
            TEST_PG_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    verify(mockStorageService, times(1)).set(any(), any());
    verify(connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @Test
  public void testConnectWithWrappedMySQLException() throws SQLException {
    PluginServiceImpl pluginServiceImpl = getPluginService(TEST_MYSQL_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    this.plugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    final CJException targetException = new CJException("28000");
    final SQLException wrappedException = new SQLException(targetException);

    doThrow(wrappedException).when(connectFunc).call();
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());

    assertThrows(
        SQLException.class,
        () -> this.plugin.connect(
            TEST_MYSQL_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    verify(mockStorageService, times(1)).set(any(), any());
    verify(connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @Test
  public void testConnectWithWrappedPostgreSQLException() throws SQLException {
    PluginServiceImpl pluginServiceImpl = getPluginService(TEST_PG_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    this.plugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    final PSQLException targetException = new PSQLException("login error", PSQLState.INVALID_PASSWORD, null);
    final SQLException wrappedException = new SQLException(targetException);

    doThrow(wrappedException).when(connectFunc).call();
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());

    assertThrows(
        SQLException.class,
        () -> this.plugin.connect(
            TEST_PG_PROTOCOL,
            TEST_HOSTSPEC,
            TEST_PROPS,
            true,
            this.connectFunc));

    verify(mockStorageService, times(1)).set(any(), any());
    verify(connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @Test
  public void testConnectWithExpiredSecret() throws SQLException {
    final AwsSecretsManagerConnectionPlugin.Secret expiredSecret =
        new AwsSecretsManagerConnectionPlugin.Secret(
            TEST_EXPIRED_USERNAME,
            TEST_EXPIRED_PASSWORD,
            Instant.now().minusSeconds(1));
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(expiredSecret);

    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    this.plugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    verify(mockStorageService, times(1)).set(any(), any());
    verify(this.mockSecretsManagerClient).getSecretValue(this.mockGetValueRequest);
    verify(this.connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @Test
  public void testConnectWithNonExpiredSecret() throws SQLException {
    final AwsSecretsManagerConnectionPlugin.Secret nonExpiredSecret =
        new AwsSecretsManagerConnectionPlugin.Secret(
            TEST_USERNAME,
            TEST_PASSWORD,
            Instant.now().plusSeconds(300));
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(nonExpiredSecret);

    this.plugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    verify(mockStorageService, never()).set(any(), any());
    verify(this.mockSecretsManagerClient, never()).getSecretValue(this.mockGetValueRequest);
    verify(this.connectFunc).call();
    assertEquals(TEST_USERNAME, TEST_PROPS.get(PropertyDefinition.USER.name));
    assertEquals(TEST_PASSWORD, TEST_PROPS.get(PropertyDefinition.PASSWORD.name));
  }

  @ParameterizedTest
  @MethodSource("arnArguments")
  public void testConnectViaARN(final String arn, final Region expectedRegionParsedFromARN)
      throws SQLException {
    final Properties props = new Properties();

    SECRET_ID_PROPERTY.set(props, arn);

    PluginServiceImpl pluginServiceImpl = new PluginServiceImpl(
        mockServicesContainer, props, "url", TEST_PG_PROTOCOL, mockTargetDriverDialect);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    this.plugin = spy(new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        props,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest));

    final Pair<String, String> secret = this.plugin.secretKey;
    assertEquals(expectedRegionParsedFromARN, Region.of(secret.getValue2()));
  }

  @ParameterizedTest
  @MethodSource("arnArguments")
  public void testConnectionWithRegionParameterAndARN(final String arn, final Region regionParsedFromARN)
      throws SQLException {
    final Region expectedRegion = Region.US_ISO_EAST_1;

    final Properties props = new Properties();
    SECRET_ID_PROPERTY.set(props, arn);
    REGION_PROPERTY.set(props, expectedRegion.toString());

    PluginServiceImpl pluginServiceImpl = new PluginServiceImpl(
        mockServicesContainer, props, "url", TEST_PG_PROTOCOL, mockTargetDriverDialect);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);

    this.plugin = spy(new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        props,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest));

    final Pair<String, String> secret = this.plugin.secretKey;
    // The region specified in `secretsManagerRegion` should override the region parsed from ARN.
    assertNotEquals(regionParsedFromARN, Region.of(secret.getValue2()));
    assertEquals(expectedRegion, Region.of(secret.getValue2()));
  }

  /**
   * With a connect retry budget configured, the plugin keeps re-fetching the credentials and
   * retrying while the login keeps failing, and returns the connection as soon as one attempt
   * succeeds.
   */
  @Test
  public void testConnectRetryBudgetRetriesUntilLoginSucceeds() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(5000, 1);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);
    when(this.connectFunc.call())
        .thenThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR))
        .thenThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR))
        .thenReturn(mockConnection);

    assertEquals(
        mockConnection,
        retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    verify(this.connectFunc, times(3)).call();
    // Every attempt after the first forces a re-fetch so a newly promoted secret is picked up.
    verify(this.mockSecretsManagerClient, times(2)).getSecretValue(this.mockGetValueRequest);
  }

  /**
   * Across all the retries of a single connect(), the SecretsManagerClient is built once and closed
   * once, rather than being created and torn down for each credential fetch.
   */
  @Test
  public void testConnectRetryBudgetReusesSecretsManagerClient() throws SQLException {
    SECRETS_MANAGER_CONNECT_RETRY_TIMEOUT_MS_PROPERTY.set(TEST_PROPS, "5000");
    SECRETS_MANAGER_CONNECT_RETRY_INTERVAL_MS_PROPERTY.set(TEST_PROPS, "1");
    final PluginServiceImpl pluginServiceImpl = getPluginService(TEST_PG_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);

    final AtomicInteger clientsBuilt = new AtomicInteger(0);
    final AwsSecretsManagerConnectionPlugin retryingPlugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> {
          clientsBuilt.incrementAndGet();
          return mockSecretsManagerClient;
        },
        (id) -> mockGetValueRequest);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);
    when(this.connectFunc.call())
        .thenThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR))
        .thenThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR))
        .thenReturn(mockConnection);

    assertEquals(
        mockConnection,
        retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    // Two forced re-fetches happen (attempts 2 and 3), but a single client serves both and is
    // closed exactly once when the connect attempt finishes.
    verify(this.mockSecretsManagerClient, times(2)).getSecretValue(this.mockGetValueRequest);
    assertEquals(1, clientsBuilt.get());
    verify(this.mockSecretsManagerClient, times(1)).close();
  }

  /**
   * The retry budget also applies when the very first attempt already fetched the credentials from
   * the service, which is the case for the first connection opened with an empty cache. The
   * non-retrying path skips its single retry in that situation.
   */
  @Test
  public void testConnectRetryBudgetRetriesWithEmptyCache() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(5000, 1);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(null);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);
    when(this.connectFunc.call())
        .thenThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR))
        .thenReturn(mockConnection);

    assertEquals(
        mockConnection,
        retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    verify(this.connectFunc, times(2)).call();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "secretsManagerSecretUsernameProperty",
      "secretsManagerSecretPasswordProperty"
  })
  public void testEmptySecretPropertyNameUsesInvalidAttributeSqlState(
      final String propertyName) throws SQLException {
    final Properties props = new Properties();
    REGION_PROPERTY.set(props, TEST_REGION);
    SECRET_ID_PROPERTY.set(props, TEST_SECRET_ID);
    props.setProperty(propertyName, "");
    final AwsSecretsManagerConnectionPlugin invalidPlugin =
        new AwsSecretsManagerConnectionPlugin(
            mockServicesContainer,
            props,
            (host, region) -> mockSecretsManagerClient,
            id -> mockGetValueRequest);

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> invalidPlugin.connect(
            TEST_PG_PROTOCOL, TEST_HOSTSPEC, props, true, this.connectFunc));

    assertEquals("HY024", exception.getSQLState());
    verify(this.connectFunc, never()).call();
  }

  @Test
  public void testInterruptedRetryUsesQueryInterruptedSqlState() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(5000, 1000);
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    doThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR)).when(this.connectFunc).call();
    Thread.currentThread().interrupt();
    try {
      final SQLException exception = assertThrows(
          SQLException.class,
          () -> retryingPlugin.connect(
              TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

      assertEquals("70100", exception.getSQLState());
      assertEquals(InterruptedException.class, exception.getCause().getClass());
    } finally {
      Thread.interrupted();
    }
  }

  /**
   * When the login keeps failing for the whole time budget the last login exception is rethrown.
   */
  @Test
  public void testConnectRetryBudgetExhausted() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(150, 20);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);
    doThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR)).when(this.connectFunc).call();

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    assertEquals(TEST_SQL_ERROR, exception.getMessage());
    assertEquals(PG_ACCESS_ERROR, exception.getSQLState());
    verify(this.connectFunc, atLeast(2)).call();
  }

  /**
   * A failure to re-fetch the credentials mid-retry must not end the retry budget, and the login
   * failure stays the reported cause.
   */
  @Test
  public void testConnectRetryBudgetSurvivesFetchFailure() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(150, 20);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    doThrow(SecretsManagerException.class).when(this.mockSecretsManagerClient)
        .getSecretValue(this.mockGetValueRequest);
    doThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR)).when(this.connectFunc).call();

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    // The login failure is reported, not the Secrets Manager fetch failure.
    assertEquals(TEST_SQL_ERROR, exception.getMessage());
    verify(this.mockSecretsManagerClient, atLeast(1)).getSecretValue(this.mockGetValueRequest);
  }

  /**
   * A failure that is not a login failure is not caused by stale credentials, so it is rethrown
   * immediately even when a retry budget is configured.
   */
  @Test
  public void testConnectRetryBudgetIgnoresNonLoginError() throws SQLException {
    final AwsSecretsManagerConnectionPlugin retryingPlugin = createRetryingPlugin(5000, 1);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(TEST_SECRET);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    doThrow(new SQLException(TEST_SQL_ERROR, UNHANDLED_ERROR_CODE)).when(this.connectFunc).call();

    final SQLException exception = assertThrows(
        SQLException.class,
        () -> retryingPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    assertEquals(TEST_SQL_ERROR, exception.getMessage());
    verify(this.connectFunc, times(1)).call();
    verify(this.mockSecretsManagerClient, never()).getSecretValue(this.mockGetValueRequest);
  }

  /**
   * Retrying is opt-in: the default configuration keeps the single-retry behavior, so a login
   * failure on an attempt that already fetched fresh credentials is not retried at all.
   */
  @Test
  public void testConnectRetryDisabledByDefault() throws SQLException {
    final PluginServiceImpl pluginServiceImpl = getPluginService(TEST_PG_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);
    final AwsSecretsManagerConnectionPlugin defaultPlugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);

    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(null);
    when(mockTopologyAwareDialect.getExceptionHandler()).thenReturn(new PgExceptionHandler());
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);
    doThrow(new SQLException(TEST_SQL_ERROR, PG_ACCESS_ERROR)).when(this.connectFunc).call();

    assertThrows(
        SQLException.class,
        () -> defaultPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc));

    verify(this.connectFunc, times(1)).call();
  }

  private AwsSecretsManagerConnectionPlugin createRetryingPlugin(
      final long retryTimeoutMs, final long retryIntervalMs) throws SQLException {
    SECRETS_MANAGER_CONNECT_RETRY_TIMEOUT_MS_PROPERTY.set(TEST_PROPS, String.valueOf(retryTimeoutMs));
    SECRETS_MANAGER_CONNECT_RETRY_INTERVAL_MS_PROPERTY.set(TEST_PROPS, String.valueOf(retryIntervalMs));

    final PluginServiceImpl pluginServiceImpl = getPluginService(TEST_PG_PROTOCOL);
    when(mockServicesContainer.getPluginService()).thenReturn(pluginServiceImpl);

    return new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (host, r) -> mockSecretsManagerClient,
        (id) -> mockGetValueRequest);
  }

  private static Stream<Arguments> provideExceptionCodeForDifferentDrivers() {
    return Stream.of(
        Arguments.of("28000", TEST_MYSQL_PROTOCOL, new MySQLExceptionHandler()),
        Arguments.of("28P01", TEST_PG_PROTOCOL, new PgExceptionHandler())
    );
  }

  private static Stream<Arguments> arnArguments() {
    return Stream.of(
        Arguments.of("arn:aws:secretsmanager:us-east-2:123456789012:secret:foo", Region.US_EAST_2),
        Arguments.of("arn:aws:secretsmanager:us-west-1:123456789012:secret:boo", Region.US_WEST_1),
        Arguments.of(
            "arn:aws:secretsmanager:us-east-2:123456789012:secret:rds!cluster-bar-foo",
            Region.US_EAST_2)
    );
  }

  private static Stream<Arguments> missingArguments() {
    final Properties missingId = new Properties();
    REGION_PROPERTY.set(missingId, TEST_REGION);

    final Properties missingRegion = new Properties();
    SECRET_ID_PROPERTY.set(missingRegion, TEST_SECRET_ID);

    return Stream.of(
        Arguments.of(missingId),
        Arguments.of(missingRegion)
    );
  }

  @Test
  public void testSecretCacheKeySeparatesAwsIdentityAndEndpoint() {
    final String key = this.plugin.getSecretCacheKey(this.plugin.resolveCredentials(TEST_HOSTSPEC));
    assertEquals(SECRET_CACHE_KEY, key);

    // A principal that may not read the secret must not get the copy that another principal cached.
    AwsCredentialsManager.setCustomHandler((hostSpec, props) ->
        StaticCredentialsProvider.create(AwsBasicCredentials.create("AKIDOTHERKEY", "other-secret-key")));
    assertNotEquals(key, this.plugin.getSecretCacheKey(this.plugin.resolveCredentials(TEST_HOSTSPEC)));

    AwsCredentialsManager.setCustomHandler((hostSpec, props) -> TEST_CREDENTIALS_PROVIDER);
    assertNotEquals(key, AwsSecretsManagerConnectionPlugin.buildSecretCacheKey(
        TEST_SECRET_ID, TEST_REGION, "https://vpce.example.com",
        IamAuthUtils.getCredentialsIdentity(TEST_CREDENTIALS_PROVIDER.resolveCredentials()),
        "username", "password"));
  }

  @Test
  public void testNoCredentialsBypassesSecretCache() throws SQLException {
    AwsCredentialsManager.setCustomHandler((hostSpec, props) -> () -> {
      throw SdkClientException.create("no credentials");
    });
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    this.plugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    // Without credentials there is no identity to key the secret on, so the shared cache is not used.
    verify(this.mockStorageService, never()).get(eq(Secret.class), any());
    verify(this.mockStorageService, never()).set(any(), any());
    verify(this.mockSecretsManagerClient, times(1)).getSecretValue(this.mockGetValueRequest);
  }

  @Test
  public void testRepeatedResolveCredentialsReuseDefaultProvider() {
    useDefaultChainSystemProperties("AKIDFIRSTKEY", "first-secret");
    assertEquals(0, reusableProviderCount());

    final AwsCredentials first = this.plugin.resolveCredentials(TEST_HOSTSPEC);
    final AwsCredentials second = this.plugin.resolveCredentials(TEST_HOSTSPEC);

    assertNotNull(first);
    assertNotNull(second);
    assertEquals("AKIDFIRSTKEY", first.accessKeyId());
    assertEquals("AKIDFIRSTKEY", second.accessKeyId());
    // The default provider is kept in AwsCredentialsManager's reusable cache.
    assertEquals(1, reusableProviderCount());
  }

  @Test
  public void testCustomHandlerIsConsultedOnEveryResolve() {
    final AtomicInteger handlerCalls = new AtomicInteger();
    AwsCredentialsManager.setCustomHandler((hostSpec, props) -> {
      final int call = handlerCalls.incrementAndGet();
      return StaticCredentialsProvider.create(
          AwsBasicCredentials.create("AKIDHANDLER" + call, "handler-secret"));
    });
    AwsCredentialsManager.clearReusableProviders();

    final AwsCredentials first = this.plugin.resolveCredentials(TEST_HOSTSPEC);
    final AwsCredentials second = this.plugin.resolveCredentials(TEST_HOSTSPEC);

    assertEquals(2, handlerCalls.get());
    assertNotNull(first);
    assertNotNull(second);
    assertEquals("AKIDHANDLER1", first.accessKeyId());
    assertEquals("AKIDHANDLER2", second.accessKeyId());
    assertEquals(0, reusableProviderCount());
  }

  @Test
  public void testFetchSignsWithTheSnapshotTheKeyWasBuiltFrom() throws SQLException {
    final List<AwsCredentialsProvider> usedProviders = new ArrayList<>();
    final AwsSecretsManagerConnectionPlugin snapshotPlugin = new AwsSecretsManagerConnectionPlugin(
        mockServicesContainer,
        TEST_PROPS,
        (AwsSecretsManagerConnectionPlugin.SecretsManagerClientFactory) (host, region, credentialsProvider) -> {
          usedProviders.add(credentialsProvider);
          return mockSecretsManagerClient;
        },
        (id) -> mockGetValueRequest);
    when(mockStorageService.get(eq(Secret.class), eq(SECRET_CACHE_KEY))).thenReturn(null);
    when(this.mockSecretsManagerClient.getSecretValue(this.mockGetValueRequest))
        .thenReturn(VALID_GET_SECRET_VALUE_RESPONSE);

    snapshotPlugin.connect(TEST_PG_PROTOCOL, TEST_HOSTSPEC, TEST_PROPS, true, this.connectFunc);

    // The secret is stored under the identity of the credentials that read it.
    assertEquals(1, usedProviders.size());
    assertNotNull(usedProviders.get(0));
    assertEquals("AKIDTESTKEY", usedProviders.get(0).resolveCredentials().accessKeyId());
    verify(this.mockStorageService, times(1)).set(eq(SECRET_CACHE_KEY), any(Secret.class));
  }

  /**
   * Points the default credentials chain at system properties so the test does not depend on a
   * credentials file, instance profile, or web-identity token.
   */
  private void useDefaultChainSystemProperties(final String accessKeyId, final String secretAccessKey) {
    assumeTrue(System.getenv("AWS_ACCESS_KEY_ID") == null);
    assumeTrue(System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE") == null);
    saveAndSetSystemProperty("aws.accessKeyId", accessKeyId);
    saveAndSetSystemProperty("aws.secretAccessKey", secretAccessKey);
    saveAndSetSystemProperty("aws.sessionToken", null);
    AwsCredentialsManager.resetCustomHandler();
    AwsCredentialsManager.clearReusableProviders();
  }

  private void saveAndSetSystemProperty(final String name, final String value) {
    if (!this.savedSystemProperties.containsKey(name)) {
      final String current = System.getProperty(name);
      this.savedSystemProperties.setProperty(name, current == null ? "" : current);
    }
    if (value == null) {
      System.clearProperty(name);
    } else {
      System.setProperty(name, value);
    }
  }

  private void restoreSystemProperties() {
    for (final String name : this.savedSystemProperties.stringPropertyNames()) {
      final String saved = this.savedSystemProperties.getProperty(name);
      if (saved.isEmpty()) {
        System.clearProperty(name);
      } else {
        System.setProperty(name, saved);
      }
    }
    this.savedSystemProperties.clear();
  }

  @SuppressWarnings("unchecked")
  private static int reusableProviderCount() {
    try {
      final Field field = AwsCredentialsManager.class.getDeclaredField("reusableProviders");
      field.setAccessible(true);
      return ((Map<List<?>, AwsCredentialsProvider>) field.get(null)).size();
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }
}
