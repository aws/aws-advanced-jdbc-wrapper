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

package software.amazon.jdbc.plugin.iam;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.authentication.AwsCredentialsManager;
import software.amazon.jdbc.plugin.AbstractConnectionPlugin;
import software.amazon.jdbc.plugin.TokenInfo;
import software.amazon.jdbc.util.CoreServicesContainer;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.GDBRegionUtils;
import software.amazon.jdbc.util.IamAuthUtils;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;
import software.amazon.jdbc.util.RdsUrlType;
import software.amazon.jdbc.util.RdsUtils;
import software.amazon.jdbc.util.RegionUtils;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.StateSnapshotProvider;
import software.amazon.jdbc.util.StringUtils;
import software.amazon.jdbc.util.telemetry.TelemetryCounter;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryGauge;

public class IamAuthConnectionPlugin extends AbstractConnectionPlugin implements StateSnapshotProvider {

  private static final Logger LOGGER = Logger.getLogger(IamAuthConnectionPlugin.class.getName());
  private static final Set<String> subscribedMethods =
      Collections.unmodifiableSet(new HashSet<String>() {
        {
          add(JdbcMethod.CONNECT.methodName);
          add(JdbcMethod.FORCECONNECT.methodName);
        }
      });
  private static final int DEFAULT_TOKEN_EXPIRATION_SEC = 15 * 60 - 30;
  private static final long DISPOSAL_TIME_NANO = TimeUnit.MINUTES.toNanos(15);
  private static final String CACHE_KEY_SCOPE = "iam";

  public static final AwsWrapperProperty IAM_HOST = new AwsWrapperProperty(
      "iamHost", null,
      "Overrides the host that is used to generate the IAM token");

  public static final AwsWrapperProperty IAM_DEFAULT_PORT = new AwsWrapperProperty(
      "iamDefaultPort", "-1",
      "Overrides default port that is used to generate the IAM token");

  public static final AwsWrapperProperty IAM_REGION = new AwsWrapperProperty(
      "iamRegion", null,
      "Overrides AWS region that is used to generate the IAM token");

  public static final AwsWrapperProperty IAM_EXPIRATION = new AwsWrapperProperty(
      "iamExpiration", String.valueOf(DEFAULT_TOKEN_EXPIRATION_SEC),
      "IAM token cache expiration in seconds").nonNegative();

  public static final AwsWrapperProperty IAM_TOKEN_PROPERTY_NAME = new AwsWrapperProperty(
      "iamAccessTokenPropertyName", PropertyDefinition.PASSWORD.name,
      "Overrides default IAM access token property name");

  protected final FullServicesContainer servicesContainer;
  protected final PluginService pluginService;
  protected final RdsUtils rdsUtils = new RdsUtils();
  protected RegionUtils regionUtils;

  static {
    PropertyDefinition.registerPluginProperties(IamAuthConnectionPlugin.class);
  }

  private final TelemetryFactory telemetryFactory;
  private final @Nullable TelemetryGauge cacheSizeGauge;
  private final @Nullable TelemetryCounter fetchTokenCounter;

  private final IamTokenUtility iamTokenUtility;

  public IamAuthConnectionPlugin(final @NonNull FullServicesContainer servicesContainer) {
    this(servicesContainer, IamAuthUtils.getTokenUtility());
  }

  IamAuthConnectionPlugin(final @NonNull FullServicesContainer servicesContainer, IamTokenUtility utility) {
    this.iamTokenUtility = utility;
    this.servicesContainer = servicesContainer;
    this.pluginService = servicesContainer.getPluginService();
    this.telemetryFactory = servicesContainer.getTelemetryFactory();

    this.servicesContainer.getStorageService().registerItemClassIfAbsent(
        TokenInfo.class,
        false,
        DISPOSAL_TIME_NANO,
        null,
        null
    );

    this.cacheSizeGauge = this.telemetryFactory.createGauge("iam.tokenCache.size",
        () -> (long) this.servicesContainer.getStorageService().size(TokenInfo.class));
    this.fetchTokenCounter = this.telemetryFactory.createCounter("iam.fetchToken.count");
  }

  @Override
  public Set<String> getSubscribedMethods() {
    return subscribedMethods;
  }

  @Override
  public Connection connect(
      final String driverProtocol,
      final HostSpec hostSpec,
      final Properties props,
      final boolean isInitialConnection,
      final JdbcCallable<Connection, SQLException> connectFunc)
      throws SQLException {
    return connectInternal(driverProtocol, hostSpec, props, connectFunc);
  }

  private Connection connectInternal(String driverProtocol, HostSpec hostSpec, Properties props,
      JdbcCallable<Connection, SQLException> connectFunc) throws SQLException {
    final String user = PropertyDefinition.USER.getString(props);
    if (StringUtils.isNullOrEmpty(user)) {
      throw SqlExceptionFactory.create(
          SqlState.INVALID_AUTHORIZATION_SPECIFICATION,
          PropertyDefinition.USER.name + " is null or empty.");
    }

    final String iamTokenPropertyName = IAM_TOKEN_PROPERTY_NAME.getString(props);
    if (StringUtils.isNullOrEmpty(iamTokenPropertyName)) {
      throw SqlExceptionFactory.create(
          SqlState.INVALID_ATTRIBUTE_VALUE,
          IAM_TOKEN_PROPERTY_NAME.name + " is null or empty.");
    }

    HostSpec host = IamAuthUtils.getIamHost(IAM_HOST.getString(props), hostSpec);

    int port = IamAuthUtils.getIamPort(
        IAM_DEFAULT_PORT.getInteger(props),
        hostSpec,
        this.pluginService.getDialect().getDefaultPort());

    final RdsUrlType type = rdsUtils.identifyRdsType(host.getHost());
    this.regionUtils = type == RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER ? new GDBRegionUtils() : new RegionUtils();
    final Region region = this.regionUtils.getRegion(host, props, IAM_REGION.name);
    if (region == null) {
      throw SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE,
          Messages.get("IamAuthConnectionPlugin.unableToDetermineRegion", new Object[]{ IAM_REGION.name }));
    }

    final int tokenExpirationSec = IAM_EXPIRATION.getInteger(props);

    // A token is only valid for the credentials that signed it, so the resolved credentials are part of
    // the key: connections that sign with different credentials must not share a token.
    // The credentials are resolved once and used for both the key and the signature, so a token is never
    // cached under a key for credentials other than the ones that signed it.
    final AwsCredentials credentials =
        AwsCredentialsManager.getReusableProvider(hostSpec, props, region, false).resolveCredentials();
    final String cacheKey = this.getCacheKey(credentials, user, host.getHost(), port, region);
    final TokenInfo tokenInfo = this.servicesContainer.getStorageService().get(TokenInfo.class, cacheKey);
    final boolean isCachedToken = tokenInfo != null && !tokenInfo.isExpired();

    // The extra tokenInfo != null check is always true when isCachedToken is true; it lets the
    // checker narrow tokenInfo to non-null for the capture below.
    if (isCachedToken && tokenExpirationSec > 0 && tokenInfo != null) {
      final TokenInfo cachedTokenInfo = tokenInfo;
      LOGGER.finest(
          () -> Messages.get(
              "AuthenticationToken.useCachedToken",
              new Object[] {TokenInfo.maskToken(cachedTokenInfo.getToken())}));
      props.setProperty(iamTokenPropertyName, cachedTokenInfo.getToken());
    } else {
      final Instant tokenExpiry = Instant.now().plus(tokenExpirationSec, ChronoUnit.SECONDS);
      if (this.fetchTokenCounter != null) {
        this.fetchTokenCounter.inc();
      }
      final String token = IamAuthUtils.generateAuthenticationToken(
          iamTokenUtility,
          pluginService,
          user,
          host.getHost(),
          port,
          region,
          StaticCredentialsProvider.create(credentials));
      LOGGER.finest(
          () -> Messages.get(
              "AuthenticationToken.generatedNewToken",
              new Object[] {TokenInfo.maskToken(token)}));

      props.setProperty(iamTokenPropertyName, token);
      this.servicesContainer.getStorageService().set(
          cacheKey,
          new TokenInfo(token, tokenExpiry));
    }

    try {
      return connectFunc.call();
    } catch (final SQLException exception) {

      LOGGER.finest(
          () -> Messages.get(
              "IamAuthConnectionPlugin.connectException",
              new Object[] {exception}));

      if (!this.pluginService.isLoginException(exception, this.pluginService.getTargetDriverDialect())
          || !isCachedToken) {
        throw exception;
      }

      // Login unsuccessful with cached token
      // Try to generate a new token and try to connect again

      final Instant tokenExpiry = Instant.now().plus(tokenExpirationSec, ChronoUnit.SECONDS);
      if (this.fetchTokenCounter != null) {
        this.fetchTokenCounter.inc();
      }
      // Build a new provider so rotated credentials are picked up, and key the new token by them.
      final AwsCredentials retryCredentials =
          AwsCredentialsManager.getReusableProvider(hostSpec, props, region, true).resolveCredentials();
      final String retryCacheKey = this.getCacheKey(retryCredentials, user, host.getHost(), port, region);
      final String token = IamAuthUtils.generateAuthenticationToken(
          iamTokenUtility,
          pluginService,
          user,
          host.getHost(),
          port,
          region,
          StaticCredentialsProvider.create(retryCredentials));
      LOGGER.finest(
          () -> Messages.get(
              "AuthenticationToken.generatedNewToken",
              new Object[] {TokenInfo.maskToken(token)}));
      props.setProperty(iamTokenPropertyName, token);
      this.servicesContainer.getStorageService().set(
          retryCacheKey,
          new TokenInfo(token, tokenExpiry));

      return connectFunc.call();

    } catch (final Exception exception) {
      LOGGER.warning(
          () -> Messages.get(
              "IamAuthConnectionPlugin.unhandledException",
              new Object[] {exception}));
      throw SqlExceptionFactory.create(SqlState.INVALID_AUTHORIZATION_SPECIFICATION, exception);
    }
  }

  private String getCacheKey(
      final AwsCredentials credentials,
      final String user,
      final String host,
      final int port,
      final Region region) {
    return IamAuthUtils.getCacheKey(
        CACHE_KEY_SCOPE,
        new @Nullable String[] {IamAuthUtils.getCredentialsIdentity(credentials)},
        user,
        host,
        port,
        region);
  }

  @Override
  public Connection forceConnect(
      final @NonNull String driverProtocol,
      final @NonNull HostSpec hostSpec,
      final @NonNull Properties props,
      final boolean isInitialConnection,
      final @NonNull JdbcCallable<Connection, SQLException> forceConnectFunc)
      throws SQLException {
    return connectInternal(driverProtocol, hostSpec, props, forceConnectFunc);
  }

  /**
   * Purges every cached IAM authentication token. The token cache is registered and keyed under
   * {@link TokenInfo} (see the constructor and {@link #connectInternal}), so that is the item class
   * that has to be cleared here.
   */
  public static void clearCache() {
    CoreServicesContainer.getInstance().getStorageService().clear(TokenInfo.class);
  }

  @Override
  public @Nullable List<Pair<String, Object>> getSnapshotState() {
    return null;
  }
}
