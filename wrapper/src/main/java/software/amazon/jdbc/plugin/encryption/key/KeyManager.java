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

package software.amazon.jdbc.plugin.encryption.key;

import java.nio.charset.StandardCharsets;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.model.CreateKeyRequest;
import software.amazon.awssdk.services.kms.model.CreateKeyResponse;
import software.amazon.awssdk.services.kms.model.CreateKeyResponse;
import software.amazon.awssdk.services.kms.model.DataKeySpec;
import software.amazon.awssdk.services.kms.model.DecryptRequest;
import software.amazon.awssdk.services.kms.model.DecryptRequest;
import software.amazon.awssdk.services.kms.model.DecryptResponse;
import software.amazon.awssdk.services.kms.model.GenerateDataKeyRequest;
import software.amazon.awssdk.services.kms.model.GenerateDataKeyRequest;
import software.amazon.awssdk.services.kms.model.GenerateDataKeyResponse;
import software.amazon.awssdk.services.kms.model.KeySpec;
import software.amazon.awssdk.services.kms.model.KeySpec;
import software.amazon.awssdk.services.kms.model.KeyUsageType;
import software.amazon.awssdk.services.kms.model.KmsException;
import software.amazon.awssdk.services.kms.model.KmsException;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.plugin.encryption.EncryptionSql;
import software.amazon.jdbc.plugin.encryption.cache.DataKeyCache;
import software.amazon.jdbc.plugin.encryption.cache.DataKeyCache;
import software.amazon.jdbc.plugin.encryption.logging.Sanitizer;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.KeyMetadata;
import software.amazon.jdbc.plugin.encryption.model.KeyMetadata;
import software.amazon.jdbc.plugin.encryption.model.SchemaName;
import software.amazon.jdbc.targetdriverdialect.PgTargetDriverDialect;
import software.amazon.jdbc.targetdriverdialect.PgTargetDriverDialect;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

/**
 * Manages KMS operations and data key lifecycle for the encryption plugin. Handles key creation,
 * data key generation/decryption, and database storage of key metadata.
 */
public class KeyManager {

  private static final Logger LOGGER = Logger.getLogger(KeyManager.class.getName());

  private final KmsClient kmsClient;
  private final @Nullable PluginService pluginService;
  private final @Nullable Connection connection;
  private final boolean isPostgreSQL;
  private final EncryptionConfig config;
  private final DataKeyCache dataKeyCache;

  public KeyManager(KmsClient kmsClient, PluginService pluginService, EncryptionConfig config) {
    this.kmsClient = Objects.requireNonNull(kmsClient, "KmsClient cannot be null");
    this.pluginService = Objects.requireNonNull(pluginService, "PluginService cannot be null");
    this.connection = null;
    this.isPostgreSQL = pluginService.getTargetDriverDialect() instanceof PgTargetDriverDialect;
    this.config = Objects.requireNonNull(config, "EncryptionConfig cannot be null");
    this.dataKeyCache = new DataKeyCache(config);
  }

  public KeyManager(
      KmsClient kmsClient, Connection connection, boolean isPostgreSQL, EncryptionConfig config) {
    this.kmsClient = Objects.requireNonNull(kmsClient, "KmsClient cannot be null");
    this.pluginService = null;
    this.connection = Objects.requireNonNull(connection, "Connection cannot be null");
    this.isPostgreSQL = isPostgreSQL;
    this.config = Objects.requireNonNull(config, "EncryptionConfig cannot be null");
    this.dataKeyCache = new DataKeyCache(config);
  }

  private Connection getConnection() throws SQLException {
    if (connection != null) {
      return connection;
    }
    if (pluginService != null) {
      final Connection conn = pluginService.forceConnect(
          pluginService.getCurrentHostSpec(), pluginService.getProperties());
      // The connection is the plugin's own and is closed after use, so its search_path can be pinned.
      if (isPostgreSQL) {
        EncryptionSql.pinPgSearchPathOrClose(conn);
      }
      return conn;
    }
    throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, Messages.get("KeyManager.noConnectionAvailable"));
  }

  private void closeConnection(final @Nullable Connection conn) throws SQLException {
    if (pluginService != null && conn != null) {
      conn.close();
    }
    // Don't close if using provided connection
  }

  public boolean isPostgreSQL() {
    return isPostgreSQL;
  }

  private String getInsertKeyMetadataSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    String sql = "INSERT INTO "
        + schema + ".key_storage"
        + " (name, master_key_arn, encrypted_data_key, hmac_key, key_spec, created_at, last_used_at,"
        + " key_id) "
        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    return isPostgreSQL() ? sql + " RETURNING id" : sql;
  }

  String getSelectKeyMetadataSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT id, name, master_key_arn, encrypted_data_key, hmac_key, key_spec, created_at, last_used_at "
        + "FROM " + schema + ".key_storage WHERE id " + eq() + " ?";
  }

  String getUpdateLastUsedSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "UPDATE " + schema + ".key_storage SET last_used_at = ? WHERE id " + eq() + " ?";
  }

  private String eq() {
    return EncryptionSql.equalsOperator(isPostgreSQL);
  }

  /**
   * Creates a new KMS master key with the specified description.
   *
   * @param description Description for the master key
   * @return The ARN of the created master key
   * @throws KeyManagementException if key creation fails
   */
  public String createMasterKey(String description) throws KeyManagementException {
    Objects.requireNonNull(description, "Description cannot be null");

    LOGGER.info(() -> Messages.get("KeyManager.creatingMasterKey", new Object[]{description}));

    try {
      CreateKeyRequest request =
          CreateKeyRequest.builder()
              .description(description)
              .keyUsage(KeyUsageType.ENCRYPT_DECRYPT)
              .keySpec(KeySpec.SYMMETRIC_DEFAULT)
              .build();

      CreateKeyResponse response = executeWithRetry(() -> kmsClient.createKey(request));
      String keyArn = response.keyMetadata().arn();

      LOGGER.info(() -> Messages.get("KeyManager.masterKeyCreated", new Object[]{Sanitizer.arn(keyArn)}));
      return keyArn;

    } catch (Exception e) {
      LOGGER.severe(() -> Messages.get("KeyManager.masterKeyFailed", new Object[]{Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get("KeyManager.createMasterKeyFailed", new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /**
   * Generates a new data key using the specified master key.
   *
   * @param masterKeyArn ARN of the master key to use for data key generation
   * @return DataKeyResult containing both plaintext and encrypted data keys
   * @throws KeyManagementException if the master key is not allowed, or data key generation fails
   */
  public DataKeyResult generateDataKey(String masterKeyArn) throws KeyManagementException {
    authorizeMasterKey(masterKeyArn);
    Objects.requireNonNull(masterKeyArn, "Master key ARN cannot be null");

    LOGGER.finest(() -> Messages.get("KeyManager.generatingDataKey", new Object[]{Sanitizer.arn(masterKeyArn)}));

    try {
      GenerateDataKeyRequest request =
          GenerateDataKeyRequest.builder().keyId(masterKeyArn).keySpec(DataKeySpec.AES_256).build();

      GenerateDataKeyResponse response = executeWithRetry(() -> kmsClient.generateDataKey(request));

      String encryptedKey =
          Base64.getEncoder().encodeToString(response.ciphertextBlob().asByteArray());

      LOGGER.finest(() -> Messages.get("KeyManager.dataKeyGenerated", new Object[]{Sanitizer.arn(masterKeyArn)}));
      return new DataKeyResult(encryptedKey);

    } catch (Exception e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManager.dataKeyGenerationFailed", new Object[]{Sanitizer.arn(masterKeyArn), Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get("KeyManager.generateDataKeyFailed", new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /**
   * Decrypts an encrypted data key using KMS with caching support.
   *
   * <p>The master key ARN comes from key_storage, so it is checked against the configured
   * allow-list before anything else, including the cache lookup: a row repointed at another master
   * key is refused rather than decrypted. KMS is then told which key to use, so a data key wrapped
   * under a different key fails there too.
   *
   * @param encryptedDataKey Base64-encoded encrypted data key
   * @param masterKeyArn ARN of the master key the data key was wrapped with
   * @return Decrypted data key as byte array
   * @throws KeyManagementException if the master key is not allowed, or decryption fails
   */
  public byte[] decryptDataKey(String encryptedDataKey, String masterKeyArn)
      throws KeyManagementException {
    authorizeMasterKey(masterKeyArn);
    Objects.requireNonNull(encryptedDataKey, "Encrypted data key cannot be null");
    Objects.requireNonNull(masterKeyArn, "Master key ARN cannot be null");

    // Create cache key from encrypted data key hash
    String cacheKey = createCacheKey(encryptedDataKey);

    // Try cache first if enabled
    if (config.isDataKeyCacheEnabled()) {
      byte[] cachedKey = dataKeyCache.get(cacheKey);
      if (cachedKey != null) {
        LOGGER.finest(() -> Messages.get("KeyManager.cacheHit"));
        return cachedKey;
      }
    }

    LOGGER.finest(() -> Messages.get("KeyManager.decryptingDataKey", new Object[]{Sanitizer.arn(masterKeyArn)}));

    byte @Nullable [] plaintextKey = null;
    try {
      byte[] encryptedKeyBytes = Base64.getDecoder().decode(encryptedDataKey);

      DecryptRequest request =
          DecryptRequest.builder()
              .ciphertextBlob(SdkBytes.fromByteArray(encryptedKeyBytes))
              .keyId(masterKeyArn)
              .build();

      DecryptResponse response = executeWithRetry(() -> kmsClient.decrypt(request));
      plaintextKey = response.plaintext().asByteArray();

      // Cache the decrypted key if caching is enabled
      if (config.isDataKeyCacheEnabled()) {
        dataKeyCache.put(cacheKey, plaintextKey);
      }

      LOGGER.finest(() -> Messages.get("KeyManager.dataKeyDecrypted", new Object[]{Sanitizer.arn(masterKeyArn)}));
      return plaintextKey;

    } catch (Exception e) {
      // The key is not handed to the caller, so nothing else will zeroize it.
      if (plaintextKey != null) {
        Arrays.fill(plaintextKey, (byte) 0);
      }
      LOGGER.severe(() -> Messages.get(
          "KeyManager.dataKeyDecryptionFailed", new Object[]{Sanitizer.arn(masterKeyArn), Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get("KeyManager.decryptDataKeyFailed", new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /**
   * Stores key metadata in the database for the specified table and column.
   *
   * @param tableName Name of the table
   * @param columnName Name of the column
   * @param keyMetadata Key metadata to store
   * @return the generated integer ID
   * @throws KeyManagementException if storage fails
   */
  public int storeKeyMetadata(String tableName, String columnName, KeyMetadata keyMetadata)
      throws KeyManagementException {
    Objects.requireNonNull(tableName, "Table name cannot be null");
    Objects.requireNonNull(columnName, "Column name cannot be null");
    Objects.requireNonNull(keyMetadata, "Key metadata cannot be null");

    if (!keyMetadata.isValid()) {
      throw new KeyManagementException(Messages.get("KeyManager.invalidKeyMetadata"));
    }

    LOGGER.finest(() -> Messages.get("KeyManager.storingKeyMetadata", new Object[]{tableName, columnName}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getInsertKeyMetadataSql(),
          isPostgreSQL() ? Statement.NO_GENERATED_KEYS : Statement.RETURN_GENERATED_KEYS)) {

        stmt.setString(1, keyMetadata.getKeyName());
        stmt.setString(2, keyMetadata.getMasterKeyArn());
        stmt.setString(3, keyMetadata.getEncryptedDataKey());
        stmt.setBytes(4, keyMetadata.getHmacKey());
        stmt.setString(5, keyMetadata.getKeySpec());
        stmt.setTimestamp(6, Timestamp.from(keyMetadata.getCreatedAt()));
        stmt.setTimestamp(7, Timestamp.from(keyMetadata.getLastUsedAt()));
        // key_storage.key_id is NOT NULL in the shared schema.
        stmt.setString(8, UUID.randomUUID().toString());

        int generatedId;
        if (isPostgreSQL()) {
          ResultSet rs = stmt.executeQuery();
          if (!rs.next()) {
            throw new KeyManagementException(Messages.get("KeyManager.noGeneratedKeyId"));
          }
          generatedId = rs.getInt(1);
        } else {
          stmt.executeUpdate();
          ResultSet rs = stmt.getGeneratedKeys();
          if (!rs.next()) {
            throw new KeyManagementException(Messages.get("KeyManager.noGeneratedKeyId2"));
          }
          generatedId = rs.getInt(1);
        }

        LOGGER.finest(() -> Messages.get(
            "KeyManager.keyMetadataStored", new Object[]{tableName, columnName, generatedId}));
        return generatedId;
      }

    } catch (SQLException e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManager.storeKeyMetadataDbError", new Object[]{tableName, columnName, e.getMessage()}));
      throw new KeyManagementException(
          Messages.get("KeyManager.storeKeyMetadataFailed", new Object[]{e.getMessage(), e}),
          e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManager.closeConnectionFailed", new Object[]{e.getMessage()}));
      }
    }
  }

  /**
   * Retrieves key metadata from the database for the specified key ID.
   *
   * @param keyId Key ID to retrieve metadata for: the {@code key_storage.id} value, in decimal
   * @return Optional containing key metadata if found
   * @throws KeyManagementException if retrieval fails
   * @throws IllegalArgumentException if the key ID is not an integer
   * @deprecated Use {@link #getKeyMetadata(int)}.
   */
  @Deprecated
  public Optional<KeyMetadata> getKeyMetadata(String keyId) throws KeyManagementException {
    Objects.requireNonNull(keyId, "Key ID cannot be null");
    return getKeyMetadata(parseKeyId(keyId));
  }

  /**
   * Retrieves key metadata from the database for the specified key ID.
   *
   * @param keyId Key ID to retrieve metadata for: the {@code key_storage.id} value
   * @return Optional containing key metadata if found
   * @throws KeyManagementException if retrieval fails
   */
  public Optional<KeyMetadata> getKeyMetadata(int keyId) throws KeyManagementException {
    LOGGER.finest(() -> Messages.get("KeyManager.retrievingKeyMetadata", new Object[]{String.valueOf(keyId)}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getSelectKeyMetadataSql())) {

        stmt.setInt(1, keyId);

        try (ResultSet rs = stmt.executeQuery()) {
          if (rs.next()) {
            // ResultSet.getTimestamp() is nullable; a null timestamp is passed through to the
            // builder, which substitutes the current instant (same as MetadataManager does).
            final @Nullable Timestamp createdAt = rs.getTimestamp("created_at");
            final @Nullable Timestamp lastUsedAt = rs.getTimestamp("last_used_at");
            KeyMetadata metadata =
                KeyMetadata.builder()
                    .keyId(rs.getInt("id"))
                    .keyName(rs.getString("name"))
                    .masterKeyArn(rs.getString("master_key_arn"))
                    .encryptedDataKey(rs.getString("encrypted_data_key"))
                    .hmacKey(rs.getBytes("hmac_key"))
                    .keySpec(rs.getString("key_spec"))
                    .createdAt(createdAt != null ? createdAt.toInstant() : null)
                    .lastUsedAt(lastUsedAt != null ? lastUsedAt.toInstant() : null)
                    .build();

            LOGGER.finest(() -> Messages.get("KeyManager.keyMetadataRetrieved", new Object[]{String.valueOf(keyId)}));
            return Optional.of(metadata);
          } else {
            LOGGER.finest(() -> Messages.get("KeyManager.noKeyMetadata", new Object[]{String.valueOf(keyId)}));
            return Optional.empty();
          }
        }
      }

    } catch (SQLException e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManager.retrieveKeyMetadataDbError", new Object[]{String.valueOf(keyId), e}));
      throw new KeyManagementException(
          Messages.get("KeyManager.retrieveKeyMetadataFailed", new Object[]{e.getMessage(), e}),
          e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManager.closeConnectionFailed2", new Object[]{e.getMessage()}));
      }
    }
  }

  /**
   * Parses a {@code key_storage.id} value given as a string.
   *
   * @param keyId the key ID, in decimal
   * @return the key ID
   * @throws IllegalArgumentException if the key ID is not an integer
   */
  public static int parseKeyId(String keyId) {
    try {
      return Integer.parseInt(keyId.trim());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(Messages.get("KeyManager.invalidKeyId", new Object[]{keyId}), e);
    }
  }

  /**
   * Updates the last used timestamp for the specified key.
   *
   * @param keyId Key ID to update: the {@code key_storage.id} value, in decimal
   * @throws KeyManagementException if update fails
   * @throws IllegalArgumentException if the key ID is not an integer
   * @deprecated Use {@link #updateLastUsed(int)}.
   */
  @Deprecated
  public void updateLastUsed(String keyId) throws KeyManagementException {
    Objects.requireNonNull(keyId, "Key ID cannot be null");
    updateLastUsed(parseKeyId(keyId));
  }

  /**
   * Updates the last used timestamp for the specified key.
   *
   * @param keyId Key ID to update: the {@code key_storage.id} value
   * @throws KeyManagementException if update fails
   */
  public void updateLastUsed(int keyId) throws KeyManagementException {
    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getUpdateLastUsedSql())) {

        stmt.setTimestamp(1, Timestamp.from(Instant.now()));
        stmt.setInt(2, keyId);

        stmt.executeUpdate();
      }

    } catch (SQLException e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManager.updateLastUsedDbError", new Object[]{String.valueOf(keyId), e.getMessage()}));
      throw new KeyManagementException(
          Messages.get("KeyManager.updateLastUsedFailed",
              new Object[]{e.getMessage()}), e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManager.closeConnectionFailed3", new Object[]{e.getMessage()}));
      }
    }
  }

  /**
   * Generates a unique key ID for new keys to store in the database.
   *
   * @return Unique key ID
   */
  public String generateKeyId() {
    return UUID.randomUUID().toString();
  }

  /**
   * Returns the data key cache for metrics and management.
   *
   * @return Data key cache instance
   */
  public DataKeyCache getDataKeyCache() {
    return dataKeyCache;
  }

  /** The configuration whose master key allow-list this key manager enforces. */
  EncryptionConfig getConfig() {
    return config;
  }

  /**
   * Refuses a master key that is not on the configured allow-list. Called before every KMS data
   * key call, and by {@link KeyManagementUtility} before it changes anything.
   *
   * @param masterKeyArn the master key, as recorded in key_storage
   * @throws KeyManagementException with {@link KeyManagementException#UNAUTHORIZED_MASTER_KEY_STATE}
   *     if the key is not allowed
   */
  void authorizeMasterKey(final @Nullable String masterKeyArn) throws KeyManagementException {
    if (config.isMasterKeyAllowed(masterKeyArn)) {
      return;
    }
    // The ARN comes from key_storage and may have been written by someone else, so it is masked.
    final String message = Messages.get("KeyManager.masterKeyNotAllowed",
        new Object[]{Sanitizer.arn(masterKeyArn),
            EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name});
    LOGGER.warning(message);
    throw KeyManagementException.unauthorizedMasterKey(message, masterKeyArn);
  }

  /** Clears the data key cache. */
  public void clearCache() {
    dataKeyCache.clear();
    LOGGER.info(() -> Messages.get("KeyManager.cacheCleared"));
  }

  /** Shuts down the key manager and cleans up resources. */
  public void shutdown() {
    LOGGER.info(() -> Messages.get("KeyManager.shuttingDown"));
    dataKeyCache.shutdown();
  }

  /** Executes a KMS operation with retry logic and exponential backoff. */
  private <T> T executeWithRetry(KmsOperation<T> operation) throws Exception {
    @Nullable Exception lastException = null;
    int maxRetries = config.getMaxRetries();

    for (int attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        return operation.execute();
      } catch (Exception e) {
        lastException = e;

        if (attempt == maxRetries) {
          break;
        }

        if (isRetryableException(e)) {
          long backoffMs = calculateBackoff(attempt);
          int finalAttempt = attempt;
          LOGGER.warning(() -> Messages.get(
              "KeyManager.retrying",
              new Object[]{finalAttempt + 1, maxRetries + 1, backoffMs, Sanitizer.errorSummary(e)}));

          try {
            Thread.sleep(backoffMs);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new KeyManagementException(Messages.get("KeyManager.operationInterrupted"), ie);
          }
        } else {
          // Non-retryable exception, fail immediately
          break;
        }
      }
    }

    final @Nullable Exception failure = lastException;
    if (failure == null) {
      // Only reachable with a negative maxRetries, where the retry loop never runs.
      throw new KeyManagementException(Messages.get("KeyManager.retryNoException"));
    }
    throw failure;
  }

  /** Determines if an exception is retryable. */
  private boolean isRetryableException(Exception e) {
    if (e instanceof KmsException) {
      KmsException kmsException = (KmsException) e;
      // Retry on throttling, service unavailable, and internal errors
      boolean isServerError = kmsException.statusCode() >= 500;
      boolean isThrottling = kmsException.statusCode() == 429;

      // Check error code if available
      boolean isThrottlingError = false;
      if (kmsException.awsErrorDetails() != null
          && kmsException.awsErrorDetails().errorCode() != null) {
        isThrottlingError =
            "ThrottlingException".equals(kmsException.awsErrorDetails().errorCode());
      }

      return isServerError || isThrottling || isThrottlingError;
    }

    // Retry on general network/connection issues
    return e instanceof java.net.ConnectException
        || e instanceof java.net.SocketTimeoutException
        || e instanceof java.io.IOException;
  }

  /** Calculates exponential backoff with jitter. */
  private long calculateBackoff(int attempt) {
    long baseMs = config.getRetryBackoffBase().toMillis();
    long exponentialBackoff = baseMs * (1L << attempt);

    // Add jitter (±25% of the calculated backoff)
    long jitter =
        (long) (exponentialBackoff * 0.25 * (ThreadLocalRandom.current().nextDouble() - 0.5) * 2);

    return Math.max(baseMs, exponentialBackoff + jitter);
  }

  /** Creates a cache key from an encrypted data key using SHA-256. */
  private String createCacheKey(String encryptedDataKey) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] hash = digest.digest(encryptedDataKey.getBytes(StandardCharsets.UTF_8));
      return "datakey_" + Base64.getEncoder().encodeToString(hash);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(Messages.get("KeyManager.sha256NotAvailable"), e);
    }
  }

  /** Functional interface for KMS operations that can be retried. */
  @FunctionalInterface
  private interface KmsOperation<T> {
    T execute() throws Exception;
  }

  /** Result class for data key generation operations. */
  public static class DataKeyResult {
    private final String encryptedKey;

    public DataKeyResult(String encryptedKey) {
      this.encryptedKey = Objects.requireNonNull(encryptedKey, "Encrypted key cannot be null");
    }

    public String getEncryptedKey() {
      return encryptedKey;
    }

  }
}
