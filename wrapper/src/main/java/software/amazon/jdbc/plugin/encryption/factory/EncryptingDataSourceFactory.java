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

package software.amazon.jdbc.plugin.encryption.factory;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.Properties;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.ds.AwsWrapperDataSource;
import software.amazon.jdbc.plugin.encryption.logging.Sanitizer;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.wrapper.EncryptingDataSource;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

/**
 * Factory for creating EncryptingDataSource instances that integrate with the AWS Advanced JDBC
 * Wrapper. This factory provides convenient methods to wrap existing DataSources with encryption
 * capabilities.
 */
public class EncryptingDataSourceFactory {

  private static final Logger logger = Logger.getLogger(EncryptingDataSourceFactory.class.getName());

  /**
   * The wrapper plugins used when the caller sets none. The encryption runs in the kmsEncryption
   * plugin, which needs sqlParser; without them the returned DataSource does not encrypt.
   */
  static final String DEFAULT_WRAPPER_PLUGINS = "sqlParser,kmsEncryption";

  /**
   * Creates an EncryptingDataSource that wraps the provided DataSource with encryption
   * capabilities.
   *
   * @param dataSource The underlying DataSource to wrap
   * @param encryptionProperties Properties for configuring encryption
   * @return An EncryptingDataSource instance
   * @throws SQLException if encryption initialization fails
   */
  public static EncryptingDataSource create(DataSource dataSource, Properties encryptionProperties)
      throws SQLException {
    logger.info(Messages.get("EncryptingDataSourceFactory.creating"));

    // Validate required properties
    validateEncryptionProperties(encryptionProperties);

    return new EncryptingDataSource(dataSource, encryptionProperties);
  }

  /**
   * Creates an EncryptingDataSource using AWS JDBC Wrapper with encryption. This method creates an
   * AWS Wrapper DataSource and then wraps it with encryption.
   *
   * <p>The encryption runs in the wrapper's kmsEncryption plugin. If {@code encryptionProperties}
   * has no {@code wrapperPlugins}, {@code sqlParser,kmsEncryption} is used. If it sets
   * {@code wrapperPlugins} without both {@code sqlParser} and {@code kmsEncryption}, the returned
   * DataSource does not encrypt and a warning is logged.
   *
   * @param jdbcUrl The JDBC URL for the database
   * @param username Database username
   * @param password Database password
   * @param encryptionProperties Properties for configuring encryption
   * @return An EncryptingDataSource instance
   * @throws SQLException if DataSource creation or encryption initialization fails
   */
  public static EncryptingDataSource createWithAwsWrapper(
      String jdbcUrl, String username, String password, Properties encryptionProperties)
      throws SQLException {
    logger.info(Messages.get(
        "EncryptingDataSourceFactory.creatingWithWrapper", new Object[]{Sanitizer.connectionUrl(jdbcUrl)}));

    try {
      // Create properties for AWS JDBC Wrapper. The encryption properties go to the wrapper too:
      // the kmsEncryption plugin on the wrapper connection reads its configuration from them.
      Properties awsWrapperProperties = new Properties();
      if (encryptionProperties != null) {
        awsWrapperProperties.putAll(encryptionProperties);
      }
      awsWrapperProperties.setProperty("user", username);
      awsWrapperProperties.setProperty("password", password);

      final String plugins = PropertyDefinition.PLUGINS.getString(awsWrapperProperties);
      if (plugins == null || plugins.trim().isEmpty()) {
        PropertyDefinition.PLUGINS.set(awsWrapperProperties, DEFAULT_WRAPPER_PLUGINS);
      } else if (!Arrays.asList(plugins.trim().split("\\s*,\\s*")).containsAll(
          Arrays.asList("sqlParser", "kmsEncryption"))) {
        logger.warning(
            Messages.get("EncryptingDataSourceFactory.kmsEncryptionPluginMissing", new Object[]{plugins}));
      }

      // Create AWS Wrapper DataSource
      AwsWrapperDataSource awsDataSource = new AwsWrapperDataSource();
      awsDataSource.setJdbcUrl(jdbcUrl);
      awsDataSource.setTargetDataSourceProperties(awsWrapperProperties);

      // Wrap with encryption
      return create(awsDataSource, encryptionProperties);

    } catch (Exception e) {
      logger.severe(Messages.get("EncryptingDataSourceFactory.createFailed", new Object[]{e.getMessage()}));
      throw SqlExceptionFactory.create(
          SqlState.INVALID_ATTRIBUTE_VALUE,
          Messages.get("EncryptingDataSourceFactory.createFailed", new Object[]{e.getMessage(), e}),
          e);
    }
  }

  /**
   * Creates an EncryptingDataSource with default encryption properties.
   *
   * @param dataSource The underlying DataSource to wrap
   * @param allowedMasterKeyArns Comma-separated list of the master keys the encryption may use
   *     (see {@link EncryptionConfig#ALLOWED_MASTER_KEY_ARNS}), in the form stored in
   *     key_storage.master_key_arn. Each column's master key is read from key_storage; this list
   *     does not choose it. While a column is rotated onto a new master key, list both, for example
   *     {@code "arn:aws:kms:us-east-1:123456789012:key/old,arn:aws:kms:us-east-1:123456789012:key/new"}.
   * @param region The KMS region, or null to take it from the key ARNs in
   *     {@code allowedMasterKeyArns}
   * @return An EncryptingDataSource instance
   * @throws SQLException if encryption initialization fails, including when the region is null and
   *     none can be taken from the key ARNs
   */
  public static EncryptingDataSource createWithDefaults(
      DataSource dataSource, String allowedMasterKeyArns, final @Nullable String region) throws SQLException {
    Properties encryptionProperties = createDefaultEncryptionProperties(allowedMasterKeyArns, region);
    return create(dataSource, encryptionProperties);
  }

  /**
   * Validates that required encryption properties are present.
   *
   * @param properties The properties to validate
   * @throws SQLException if required properties are missing
   */
  private static void validateEncryptionProperties(Properties properties) throws SQLException {
    if (properties == null) {
      throw SqlExceptionFactory.create(
          SqlState.INVALID_ATTRIBUTE_VALUE,
          Messages.get("EncryptingDataSourceFactory.propertiesNull"));
    }

    // Check for required properties (these will be validated by EncryptionConfig)
    logger.fine(Messages.get("EncryptingDataSourceFactory.validating"));

    // The actual validation is done by EncryptionConfig.validate() in the plugin
    // We just do basic null checks here
  }

  /**
   * Creates default encryption properties.
   *
   * @param allowedMasterKeyArns Comma-separated master keys the encryption may use
   * @param region The KMS region, or null to take it from the key ARNs
   * @return Properties with default encryption settings
   */
  private static Properties createDefaultEncryptionProperties(
      String allowedMasterKeyArns, final @Nullable String region) {
    Properties properties = new Properties();

    // KMS configuration
    if (region != null) {
      properties.setProperty(EncryptionConfig.KMS_REGION.name, region);
    }
    if (allowedMasterKeyArns != null) {
      properties.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, allowedMasterKeyArns);
    }

    // Cache configuration
    properties.setProperty(EncryptionConfig.METADATA_CACHE_ENABLED.name, "true");
    properties.setProperty(EncryptionConfig.METADATA_CACHE_EXPIRATION_MINUTES.name, "30");
    properties.setProperty(EncryptionConfig.DATA_KEY_CACHE_MAX_SIZE.name, "1000");

    // Retry configuration
    properties.setProperty(EncryptionConfig.KEY_MANAGEMENT_MAX_RETRIES.name, "3");
    properties.setProperty(EncryptionConfig.KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS.name, "100");

    // Metadata configuration
    properties.setProperty(EncryptionConfig.METADATA_CACHE_REFRESH_INTERVAL_MS.name, "300000");

    logger.fine(Messages.get(
        "EncryptingDataSourceFactory.createdDefaults", new Object[]{Sanitizer.arnList(allowedMasterKeyArns), region}));

    return properties;
  }

  /** Builder class for creating EncryptingDataSource with fluent API. */
  public static class Builder {
    private DataSource dataSource;
    private String jdbcUrl;
    private String username;
    private String password;
    private final Properties encryptionProperties = new Properties();

    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder jdbcUrl(String jdbcUrl) {
      this.jdbcUrl = jdbcUrl;
      return this;
    }

    public Builder username(String username) {
      this.username = username;
      return this;
    }

    public Builder password(String password) {
      this.password = password;
      return this;
    }

    /**
     * Sets the only master key the encryption may use. Same as {@link #allowedMasterKeyArns(String)}
     * with a single key; whichever of the two is called last wins.
     *
     * @param kmsKeyArn the master key ARN, alias, or key id
     * @return this builder
     * @deprecated The master key of each column is read from key_storage, so this value never chose
     *     the key used for encryption. Use {@link #allowedMasterKeyArns(String)} instead.
     */
    @Deprecated
    public Builder kmsKeyArn(String kmsKeyArn) {
      return allowedMasterKeyArns(kmsKeyArn);
    }

    /**
     * Sets the master keys the encryption may use (see {@link EncryptionConfig#ALLOWED_MASTER_KEY_ARNS}).
     *
     * @param allowedMasterKeyArns comma-separated master key ARNs, aliases or key ids, or null to
     *     clear them
     * @return this builder
     */
    public Builder allowedMasterKeyArns(final @Nullable String allowedMasterKeyArns) {
      if (allowedMasterKeyArns == null) {
        encryptionProperties.remove(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name);
      } else {
        encryptionProperties.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, allowedMasterKeyArns);
      }
      return this;
    }

    public Builder region(String region) {
      encryptionProperties.setProperty(EncryptionConfig.KMS_REGION.name, region);
      return this;
    }

    public Builder cacheEnabled(boolean enabled) {
      encryptionProperties.setProperty(EncryptionConfig.METADATA_CACHE_ENABLED.name, String.valueOf(enabled));
      return this;
    }

    public Builder cacheExpirationMinutes(int minutes) {
      encryptionProperties.setProperty(
          EncryptionConfig.METADATA_CACHE_EXPIRATION_MINUTES.name, String.valueOf(minutes));
      return this;
    }

    public Builder cacheMaxSize(int maxSize) {
      encryptionProperties.setProperty(EncryptionConfig.DATA_KEY_CACHE_MAX_SIZE.name, String.valueOf(maxSize));
      return this;
    }

    public Builder property(String key, String value) {
      encryptionProperties.setProperty(key, value);
      return this;
    }

    public EncryptingDataSource build() throws SQLException {
      if (dataSource != null) {
        return create(dataSource, encryptionProperties);
      } else if (jdbcUrl != null && username != null && password != null) {
        return createWithAwsWrapper(jdbcUrl, username, password, encryptionProperties);
      } else {
        throw SqlExceptionFactory.create(
            SqlState.INVALID_ATTRIBUTE_VALUE,
            Messages.get("EncryptingDataSourceFactory.missingConfig"));
      }
    }
  }
}
