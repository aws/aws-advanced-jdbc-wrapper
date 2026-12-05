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

import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.model.CreateAliasRequest;
import software.amazon.awssdk.services.kms.model.CreateKeyRequest;
import software.amazon.awssdk.services.kms.model.CreateKeyResponse;
import software.amazon.awssdk.services.kms.model.DescribeKeyRequest;
import software.amazon.awssdk.services.kms.model.DescribeKeyResponse;
import software.amazon.awssdk.services.kms.model.KeySpec;
import software.amazon.awssdk.services.kms.model.KeyState;
import software.amazon.awssdk.services.kms.model.KeyUsageType;
import software.amazon.jdbc.plugin.encryption.EncryptionSql;
import software.amazon.jdbc.plugin.encryption.KmsEncryptionConnectionPlugin;
import software.amazon.jdbc.plugin.encryption.logging.Sanitizer;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataException;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataManager;
import software.amazon.jdbc.plugin.encryption.model.ColumnEncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.KeyMetadata;
import software.amazon.jdbc.plugin.encryption.model.SchemaName;
import software.amazon.jdbc.plugin.encryption.service.EncryptionAlgorithm;
import software.amazon.jdbc.plugin.encryption.service.EncryptionService;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;

/**
 * Utility class providing administrative functions for key management operations. This class offers
 * high-level methods for creating master keys, setting up encryption for tables/columns, rotating
 * keys, and managing the encryption lifecycle.
 *
 * <p>Unlike the plugin, this utility does not require {@code encryptionAllowedMasterKeyArns}, so a
 * new master key can be created and put to use in the same program. When the allow-list is
 * configured on the {@link KeyManager}'s {@link EncryptionConfig}, it is enforced here too, so data
 * keys can only be generated or decrypted under listed master keys. Without it, the rotate methods
 * must be told which master key to rotate onto, since keeping the current one would mean trusting
 * the ARN recorded in {@code key_storage}, and {@link #reencryptRemainingRows} refuses to run,
 * since it re-encrypts into the column's current key as recorded there. Either way, add every
 * master key a column uses to the application's allow-list, or the plugin will refuse to read or
 * write that column.
 */
public class KeyManagementUtility {

  private static final Logger LOGGER = Logger.getLogger(KeyManagementUtility.class.getName());

  /** Default number of rows per transaction for data key re-encryption. */
  public static final int DEFAULT_REENCRYPTION_BATCH_SIZE = 1000;

  /** Maximum number of rows per transaction for data key re-encryption. */
  public static final int MAX_REENCRYPTION_BATCH_SIZE = 100_000;

  /** Longest identifier accepted for re-encryption, and the MySQL limit for user variable names. */
  private static final int MAX_IDENTIFIER_LENGTH = 64;

  /**
   * PostgreSQL only. Reads the primary key column's type, as a domain's base type when it is a
   * domain, and whether that type is built in.
   */
  private static final String SELECT_PG_PRIMARY_KEY_TYPE_SQL =
      "SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_name, "
          + "(CASE WHEN t.typtype OPERATOR(pg_catalog.=) 'd' THEN bt.typnamespace ELSE t.typnamespace END) "
          + "OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace::pg_catalog.oid AS built_in "
          + "FROM pg_catalog.pg_attribute a "
          + "JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) a.atttypid "
          + "LEFT JOIN pg_catalog.pg_type bt ON bt.oid OPERATOR(pg_catalog.=) t.typbasetype "
          + "WHERE a.attrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass(?::pg_catalog.text)::pg_catalog.oid "
          + "AND a.attname OPERATOR(pg_catalog.=) ?::pg_catalog.name AND NOT a.attisdropped";

  private final EncryptionService encryptionService = new EncryptionService();
  private final KeyManager keyManager;
  private final MetadataManager metadataManager;
  private final @Nullable DataSource dataSource;
  private final @Nullable Connection connection;
  private final KmsClient kmsClient;
  private final EncryptionConfig config;

  public KeyManagementUtility(
      KeyManager keyManager,
      MetadataManager metadataManager,
      DataSource dataSource,
      KmsClient kmsClient,
      EncryptionConfig config) {
    this.keyManager = Objects.requireNonNull(keyManager, "KeyManager cannot be null");
    this.metadataManager =
        Objects.requireNonNull(metadataManager, "MetadataManager cannot be null");
    this.dataSource = Objects.requireNonNull(dataSource, "DataSource cannot be null");
    this.connection = null;
    this.kmsClient = Objects.requireNonNull(kmsClient, "KmsClient cannot be null");
    this.config = Objects.requireNonNull(config, "EncryptionConfig cannot be null");
  }

  public KeyManagementUtility(
      KeyManager keyManager,
      MetadataManager metadataManager,
      Connection connection,
      KmsClient kmsClient,
      EncryptionConfig config) {
    this.keyManager = Objects.requireNonNull(keyManager, "KeyManager cannot be null");
    this.metadataManager =
        Objects.requireNonNull(metadataManager, "MetadataManager cannot be null");
    this.dataSource = null;
    this.connection = Objects.requireNonNull(connection, "Connection cannot be null");
    this.kmsClient = Objects.requireNonNull(kmsClient, "KmsClient cannot be null");
    this.config = Objects.requireNonNull(config, "EncryptionConfig cannot be null");
  }

  // Keeping the current master key means reusing the ARN recorded in key_storage, which is only
  // safe when there is an allow-list to check it against. The allow-list is read from the
  // KeyManager's config because that is the one enforced on every KMS call.
  private void requireTargetMasterKey(final @Nullable String newMasterKeyArn) {
    if (newMasterKeyArn == null && !keyManager.getConfig().restrictsMasterKeys()) {
      throw new IllegalArgumentException(Messages.get("KeyManagementUtility.targetMasterKeyRequired",
          new Object[]{EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name}));
    }
  }

  // A refused master key or algorithm is reported as is, so callers can tell it apart from a KMS or
  // database failure by its SQL state: KEY07 for a master key, KEY06 for an algorithm.
  private static void rethrowIfRefused(Exception e) throws KeyManagementException {
    if (!(e instanceof KeyManagementException)) {
      return;
    }
    final KeyManagementException kme = (KeyManagementException) e;
    if (kme instanceof UnsupportedAlgorithmException
        || KeyManagementException.UNAUTHORIZED_MASTER_KEY_STATE.equals(kme.getSQLState())) {
      throw kme;
    }
  }

  // KeyManager.generateDataKey always asks KMS for a 256-bit key, so any other algorithm would be
  // stored with a key of the wrong length and every read and write of the column would fail.
  private static String requireCreatableAlgorithm(final @Nullable String algorithm) {
    if (algorithm == null || algorithm.trim().isEmpty()) {
      return EncryptionAlgorithm.AES_256_GCM;
    }
    if (!EncryptionAlgorithm.AES_256_GCM.equals(algorithm)) {
      throw new IllegalArgumentException(Messages.get("KeyManagementUtility.unsupportedAlgorithm",
          new Object[]{Sanitizer.replaceControlCharacters(algorithm)}));
    }
    return algorithm;
  }

  // Rotation generates the new data key the same way, so it refuses a column whose algorithm needs
  // a key of another length, such as an existing AES-128-GCM column with a 128-bit key.
  private static void requireRotatableAlgorithm(String tableName, String columnName, String algorithm)
      throws UnsupportedAlgorithmException {
    if (!EncryptionAlgorithm.AES_256_GCM.equals(algorithm)) {
      throw new UnsupportedAlgorithmException(Messages.get("KeyManagementUtility.rotateUnsupportedAlgorithm",
          new Object[]{tableName, columnName, Sanitizer.replaceControlCharacters(algorithm)}));
    }
  }

  /** Thrown before any change when a column's algorithm needs a data key this utility cannot create. */
  private static final class UnsupportedAlgorithmException extends KeyManagementException {
    private static final long serialVersionUID = 1L;

    private UnsupportedAlgorithmException(String message) {
      super(message, INVALID_KEY_METADATA_STATE, null);
    }
  }

  private Connection getConnection() throws SQLException {
    if (connection != null) {
      return connection;
    }
    if (dataSource != null) {
      return dataSource.getConnection();
    }
    throw SqlExceptionFactory.create(
        SqlState.GENERAL_ERROR, Messages.get("KeyManagementUtility.noConnectionAvailable"));
  }

  private void closeConnection(final @Nullable Connection conn) throws SQLException {
    if (dataSource != null && conn != null) {
      conn.close();
    }
    // Don't close if using provided connection
  }

  private String getInsertEncryptionMetadataSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    String baseSql = "INSERT INTO "
        + schema + ".encryption_metadata"
        + " (table_name, column_name, encryption_algorithm, key_id, created_at, updated_at) "
        + "VALUES (?, ?, ?, ?, ?, ?)";

    if (keyManager.isPostgreSQL()) {
      return baseSql + " ON CONFLICT (table_name, column_name) DO UPDATE SET "
          + "encryption_algorithm = EXCLUDED.encryption_algorithm, "
          + "key_id = EXCLUDED.key_id, "
          + "updated_at = EXCLUDED.updated_at";
    } else {
      return baseSql + " ON DUPLICATE KEY UPDATE "
          + "encryption_algorithm = VALUES(encryption_algorithm), "
          + "key_id = VALUES(key_id), "
          + "updated_at = VALUES(updated_at)";
    }
  }

  private String getUpdateEncryptionMetadataKeySql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "UPDATE " + schema + ".encryption_metadata SET key_id = ?, updated_at = ? "
        + "WHERE table_name " + eq() + " ? AND column_name " + eq() + " ?";
  }

  private String getSelectColumnsWithKeySql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT table_name, column_name FROM " + schema + ".encryption_metadata WHERE key_id " + eq() + " ?";
  }

  private String getDeleteEncryptionMetadataSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "DELETE FROM " + schema + ".encryption_metadata WHERE table_name " + eq() + " ? AND column_name "
        + eq() + " ?";
  }

  private String getSelectCurrentKeySql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT em.key_id, em.encryption_algorithm, em.table_name, em.column_name, "
        + "ks.master_key_arn, ks.encrypted_data_key, ks.hmac_key "
        + "FROM " + schema + ".encryption_metadata em "
        + "JOIN " + schema + ".key_storage ks ON em.key_id " + eq() + " ks.id "
        + "WHERE em.table_name " + eq() + " ? AND em.column_name " + eq() + " ?";
  }

  private String getSelectKeyByIdSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT id, master_key_arn, encrypted_data_key, hmac_key FROM " + schema + ".key_storage WHERE id "
        + eq() + " ?";
  }

  private String getSwitchEncryptionMetadataKeySql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "UPDATE " + schema + ".encryption_metadata SET key_id = ?, updated_at = ? "
        + "WHERE table_name " + eq() + " ? AND column_name " + eq() + " ? AND key_id " + eq() + " ?";
  }

  private String getSelectColumnKeyIdSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT key_id FROM " + schema + ".encryption_metadata WHERE table_name " + eq()
        + " ? AND column_name " + eq() + " ?";
  }

  private String getDeleteKeyByIdSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "DELETE FROM " + schema + ".key_storage WHERE id " + eq() + " ?";
  }

  // The equality operator for the plugin's SQL. Every comparison it makes is on a column of a
  // built-in type: the metadata and key tables, the encrypted value column, and, on PostgreSQL,
  // the primary key, whose type checkPrimaryKeyType requires to be built in.
  private String eq() {
    return EncryptionSql.equalsOperator(keyManager.isPostgreSQL());
  }

  private String greaterThan() {
    return keyManager.isPostgreSQL() ? EncryptionSql.PG_GREATER_THAN : ">";
  }

  /** Keyset page of (pk, value) rows. The target's identifiers are validated. */
  private String getSelectPageSql(ColumnTarget target, boolean firstPage, boolean forUpdate) {
    final String pk = quoteIdentifier(target.primaryKeyColumn);
    final String column = quoteIdentifier(target.column);
    return "SELECT " + pk + ", " + column + " FROM " + quoteTableName(target)
        + " WHERE " + column + " IS NOT NULL AND " + pk + " IS NOT NULL"
        + (firstPage ? "" : " AND " + pk + " " + greaterThan() + " ?")
        + " ORDER BY " + pk + " LIMIT ?"
        + (forUpdate ? " FOR UPDATE" : "");
  }

  /** The target's identifiers are validated. */
  private String getUpdateEncryptedValueSql(ColumnTarget target) {
    final String column = quoteIdentifier(target.column);
    return "UPDATE " + quoteTableName(target) + " SET " + column + " = ?"
        + " WHERE " + quoteIdentifier(target.primaryKeyColumn) + " " + eq() + " ?"
        + " AND " + column + " " + eq() + " ?";
  }

  /** Finds out whether the column holds any value. The target's identifiers are validated. */
  private String getSelectAnyValueSql(ColumnTarget target) {
    return "SELECT 1 FROM " + quoteTableName(target)
        + " WHERE " + quoteIdentifier(target.column) + " IS NOT NULL LIMIT 1";
  }

  /** Reads no rows; fails if the table, the column or the primary key column does not exist. */
  private String getProbeSql(ColumnTarget target) {
    return "SELECT " + quoteIdentifier(target.primaryKeyColumn) + ", " + quoteIdentifier(target.column)
        + " FROM " + quoteTableName(target) + " WHERE FALSE";
  }

  /**
   * Creates a new KMS master key with proper permissions for encryption operations.
   *
   * @param description Description for the master key
   * @param keyPolicy Optional key policy JSON string. If null, uses default policy
   * @return The ARN of the created master key
   * @throws KeyManagementException if key creation fails
   */
  public String createMasterKeyWithPermissions(String description, final @Nullable String keyPolicy)
      throws KeyManagementException {
    Objects.requireNonNull(description, "Description cannot be null");

    LOGGER.info(() -> Messages.get("KeyManagementUtility.creatingMasterKey", new Object[]{description}));

    try {
      CreateKeyRequest.Builder requestBuilder =
          CreateKeyRequest.builder()
              .description(description)
              .keyUsage(KeyUsageType.ENCRYPT_DECRYPT)
              .keySpec(KeySpec.SYMMETRIC_DEFAULT);

      // Add key policy if provided
      if (keyPolicy != null && !keyPolicy.trim().isEmpty()) {
        requestBuilder.policy(keyPolicy);
        LOGGER.finest(() -> Messages.get("KeyManagementUtility.usingCustomPolicy"));
      }

      CreateKeyResponse response = kmsClient.createKey(requestBuilder.build());
      String keyArn = response.keyMetadata().arn();

      // Create an alias for easier management
      String aliasName = "alias/jdbc-encryption-" + System.currentTimeMillis();
      CreateAliasRequest aliasRequest =
          CreateAliasRequest.builder().aliasName(aliasName).targetKeyId(keyArn).build();

      kmsClient.createAlias(aliasRequest);

      LOGGER.info(() -> Messages.get(
          "KeyManagementUtility.masterKeyCreated", new Object[]{Sanitizer.arn(keyArn), aliasName}));
      return keyArn;

    } catch (Exception e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManagementUtility.masterKeyFailed", new Object[]{Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get(
              "KeyManagementUtility.createMasterKeyFailed",
              new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /**
   * Creates a master key with default permissions suitable for JDBC encryption.
   *
   * @param description Description for the master key
   * @return The ARN of the created master key
   * @throws KeyManagementException if key creation fails
   */
  public String createMasterKeyWithPermissions(String description) throws KeyManagementException {
    return createMasterKeyWithPermissions(description, null);
  }

  /**
   * Generates and stores a data key for the specified table and column. This method creates the
   * complete encryption setup for a column.
   *
   * @param tableName Name of the table
   * @param columnName Name of the column
   * @param masterKeyArn ARN of the master key to use
   * @param algorithm Encryption algorithm: AES-256-GCM, the default if null or blank, is the only
   *     one accepted, because the data key created is always 256 bits
   * @throws KeyManagementException if key generation or storage fails
   * @throws IllegalArgumentException if the algorithm is not AES-256-GCM
   */
  public void generateAndStoreDataKey(
      String tableName, String columnName, String masterKeyArn, final @Nullable String algorithm)
      throws KeyManagementException {
    Objects.requireNonNull(tableName, "Table name cannot be null");
    Objects.requireNonNull(columnName, "Column name cannot be null");
    Objects.requireNonNull(masterKeyArn, "Master key ARN cannot be null");

    final String columnAlgorithm = requireCreatableAlgorithm(algorithm);

    LOGGER.info(() -> Messages.get(
        "KeyManagementUtility.generatingDataKey", new Object[]{tableName, columnName, Sanitizer.arn(masterKeyArn)}));

    try {

      // Generate the data key using KMS
      KeyManager.DataKeyResult dataKeyResult = keyManager.generateDataKey(masterKeyArn);

      // Generate a unique key name
      String keyName = "key-" + tableName + "-" + columnName + "-" + System.currentTimeMillis();

      // Generate HMAC key for data integrity verification
      byte[] hmacKey = new byte[32];
      new SecureRandom().nextBytes(hmacKey);

      // Create key metadata
      KeyMetadata keyMetadata =
          KeyMetadata.builder()
              .keyName(keyName)
              .masterKeyArn(masterKeyArn)
              .encryptedDataKey(dataKeyResult.getEncryptedKey())
              .hmacKey(hmacKey)
              .keySpec("AES_256")
              .createdAt(Instant.now())
              .lastUsedAt(Instant.now())
              .build();

      // Store key metadata in database and get the generated integer ID
      int generatedKeyId = keyManager.storeKeyMetadata(tableName, columnName, keyMetadata);

      // Store encryption metadata using the generated integer key ID
      storeEncryptionMetadata(tableName, columnName, columnAlgorithm, generatedKeyId);

      // Refresh metadata cache
      metadataManager.refreshMetadata();

      LOGGER.info(() -> Messages.get(
          "KeyManagementUtility.dataKeyStored", new Object[]{tableName, columnName, generatedKeyId}));


    } catch (Exception e) {
      rethrowIfRefused(e);
      LOGGER.severe(() -> Messages.get(
          "KeyManagementUtility.dataKeyStoreFailed", new Object[]{tableName, columnName, e.getMessage()}));
      throw new KeyManagementException(
          Messages.get("KeyManagementUtility.generateDataKeyFailed",
              new Object[]{e.getMessage()}), e);
    }
  }

  /**
   * Creates a new data key for the column and makes it the column's active key, without
   * re-encrypting existing rows.
   *
   * <p><b>Warning:</b> this method only inserts a new {@code key_storage} row and repoints
   * {@code encryption_metadata.key_id}. It does not re-encrypt the values already stored in the
   * column:
   *
   * <ul>
   *   <li>Every value encrypted under the previous data key fails to decrypt through the plugin
   *       after this call ({@code HMAC verification failed}).
   *   <li>Running plugin instances keep encrypting new values with the previous key until their
   *       metadata cache refreshes ({@code metadataCacheRefreshIntervalMs}, 5 minutes by default).
   *   <li>The previous {@code key_storage} row is kept but no longer referenced. Do not delete it,
   *       and do not disable or delete the KMS key that wraps it, while any row or backup still
   *       holds data encrypted under it. Without them that data cannot be recovered.
   * </ul>
   *
   * <p>This method is safe only for a column that holds no data, so it refuses to run on any other
   * column: it throws before changing anything when the column has a non-null value. To rotate the
   * data key of a column that holds data, use {@link #rotateDataKeyAndReencrypt(String, String, String,
   * String, int)}. If a previous release's version of this method was already called on a column with
   * data, re-encrypt the remaining rows with
   * {@link #reencryptRemainingRows(String, String, String, List, int)}, passing the previous key id.
   * To rotate the KMS key instead, enable KMS automatic key rotation; it is transparent to the
   * plugin.
   *
   * @param tableName       Name of the table
   * @param columnName      Name of the column
   * @param newMasterKeyArn The master key to wrap the new data key with, or null to keep the
   *     current one (requires {@code encryptionAllowedMasterKeyArns})
   * @throws KeyManagementException if the column holds data, its encryption algorithm is not
   *     AES-256-GCM, the master key is not allowed, or key rotation fails
   * @throws IllegalArgumentException if no master key is given and no allow-list is configured, or
   *     a table or column name is not a valid identifier
   */
  public void rotateDataKey(String tableName, String columnName, @Nullable String newMasterKeyArn)
      throws KeyManagementException {
    Objects.requireNonNull(tableName, "Table name cannot be null");
    Objects.requireNonNull(columnName, "Column name cannot be null");
    validateTableAndColumn(tableName, columnName);
    requireTargetMasterKey(newMasterKeyArn);

    requireEmptyRotatableColumn(tableName, columnName);

    LOGGER.info(() -> Messages.get("KeyManagementUtility.rotatingKey", new Object[]{tableName, columnName}));

    try {
      // Get current encryption configuration
      ColumnEncryptionConfig currentConfig = metadataManager.getColumnConfig(tableName, columnName);
      if (currentConfig == null) {
        throw new KeyManagementException(
            Messages.get("KeyManagementUtility.noEncryptionConfigExc", new Object[]{tableName + "." + columnName}));
      }

      // Use existing master key if new one not provided
      String masterKeyArn =
          newMasterKeyArn != null
              ? newMasterKeyArn
              : currentConfig.getKeyMetadata().getMasterKeyArn();

      // Generate new data key
      KeyManager.DataKeyResult dataKeyResult = keyManager.generateDataKey(masterKeyArn);

      // Generate a unique key name
      String keyName = "key-" + tableName + "-" + columnName + "-" + System.currentTimeMillis();

      // Generate HMAC key for data integrity verification
      byte[] hmacKey = new byte[32];
      new SecureRandom().nextBytes(hmacKey);

      // Create new key metadata
      KeyMetadata newKeyMetadata =
          KeyMetadata.builder()
              .keyName(keyName)
              .masterKeyArn(masterKeyArn)
              .encryptedDataKey(dataKeyResult.getEncryptedKey())
              .hmacKey(hmacKey)
              .keySpec("AES_256")
              .createdAt(Instant.now())
              .lastUsedAt(Instant.now())
              .build();

      // Store new key metadata and get generated ID
      int newKeyId = keyManager.storeKeyMetadata(tableName, columnName, newKeyMetadata);

      // Update encryption metadata to use new key
      updateEncryptionMetadataKey(tableName, columnName, newKeyId);


      LOGGER.info(() -> Messages.get(
          "KeyManagementUtility.keyRotated", new Object[]{tableName, columnName, currentConfig.getKeyId(), newKeyId}));

    } catch (Exception e) {
      rethrowIfRefused(e);
      LOGGER.severe(() -> Messages.get(
          "KeyManagementUtility.keyRotationFailed",
          new Object[]{tableName, columnName, Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get(
              "KeyManagementUtility.rotateDataKeyFailed",
              new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /**
   * Rotates the column's data key and re-encrypts every stored value under the new key.
   *
   * <p>Steps, in this order:
   *
   * <ol>
   *   <li>Pre-check (read only): every non-null value must verify against the current HMAC key.
   *       Otherwise the method throws and nothing is changed.
   *   <li>Creates a new data key and HMAC key (under {@code newMasterKeyArn}, or under the current
   *       master key if it is null) and stores them in {@code key_storage}.
   *   <li>Switches {@code encryption_metadata.key_id} to the new key and commits.
   *   <li>Re-encrypts the rows in primary key order, {@code batchSize} rows per transaction.
   * </ol>
   *
   * <p>The previous {@code key_storage} row and its KMS key are never deleted or changed. Keep them
   * while any row or backup holds data encrypted under them.
   *
   * <p>Run this method on a plain JDBC connection without the KMS encryption plugin, during a
   * maintenance window. The connection's auto-commit mode is changed while the method runs and
   * restored afterwards; pass a dedicated connection with no open transaction. While the batches
   * run, reads through the plugin fail for rows that are not converted yet. If a batch fails, the
   * committed batches are kept and the thrown exception names the previous key id; finish with
   * {@link #reencryptRemainingRows(String, String, String, List, int)}. Running plugin instances
   * keep writing with the previous key until their metadata cache refreshes, so run
   * {@code reencryptRemainingRows} again after {@code metadataCacheRefreshIntervalMs}.
   *
   * <p>Before any change, the method checks that the table, the column and the primary key column
   * exist. If it fails before the switch to the new key is committed, it deletes the
   * {@code key_storage} row it created; if that is not possible, the exception names the new key
   * id. After the switch, every exception names the previous key id.
   *
   * <p>If the database has the HMAC trigger, nothing needs priming: the trigger looks the column's
   * HMAC key up from the metadata for every row, so it picks up the key this method stores on its
   * own.
   *
   * @param tableName Name of the table, optionally schema-qualified ({@code schema.table}). Letters,
   *     digits and underscores only. The schema prefix is used only in the SQL against the data
   *     table. {@code encryption_metadata} is looked up with the bare table name, as the plugin
   *     stores it, and the SQL uses the table and column spelling stored there.
   * @param columnName Name of the encrypted column
   * @param primaryKeyColumn Name of a single, unique, NOT NULL column used to page through the
   *     table. Rows with a NULL value in this column are not processed.
   * @param newMasterKeyArn The master key to wrap the new data key with, or null to keep the
   *     current one (requires {@code encryptionAllowedMasterKeyArns})
   * @param batchSize Rows per transaction, 1 to {@link #MAX_REENCRYPTION_BATCH_SIZE}
   * @return the counts of re-encrypted, already-current and unmatched rows
   * @throws KeyManagementException if the column's encryption algorithm is not AES-256-GCM, the
   *     master key is not allowed, or the pre-check, the key creation, the switch or a batch fails
   * @throws IllegalArgumentException if an identifier or the batch size is invalid, or no master
   *     key is given and no allow-list is configured
   */
  public DataKeyReencryptionResult rotateDataKeyAndReencrypt(
      String tableName, String columnName, String primaryKeyColumn,
      @Nullable String newMasterKeyArn, int batchSize) throws KeyManagementException {
    validateReencryptionArguments(tableName, columnName, primaryKeyColumn, batchSize);
    requireTargetMasterKey(newMasterKeyArn);

    Connection conn = null;
    boolean originalAutoCommit = true;
    boolean autoCommitChanged = false;
    @Nullable ColumnTarget target = null;
    int oldKeyId = 0;
    @Nullable Integer newKeyId = null;
    boolean switchCommitted = false;
    final List<StoredKey> keysToClear = new ArrayList<>();
    try {
      conn = getConnection();
      ensurePlainConnection(conn);
      originalAutoCommit = conn.getAutoCommit();

      final CurrentColumnKey current = loadCurrentKey(conn, tableName, columnName);
      final StoredKey oldKey = current.key;
      keysToClear.add(oldKey);
      oldKeyId = oldKey.id;
      requireRotatableAlgorithm(tableName, columnName, current.algorithm);
      // The batches decrypt the old data key, so refuse an unlisted master key before the switch.
      keyManager.authorizeMasterKey(oldKey.masterKeyArn);
      final ColumnTarget column = new ColumnTarget(
          schemaPrefix(tableName), current.storedTable, current.storedColumn, primaryKeyColumn);
      target = column;
      checkColumnsExist(conn, column);
      checkPrimaryKeyType(conn, column);
      LOGGER.info(() -> Messages.get("KeyManagementUtility.rotationStarting",
          new Object[]{tableName, columnName, String.valueOf(oldKey.id), String.valueOf(batchSize)}));

      precheckRowsUnderKey(conn, column, tableName, columnName, oldKey, batchSize);

      final String masterKeyArn = newMasterKeyArn != null ? newMasterKeyArn : oldKey.masterKeyArn;
      final KeyManager.DataKeyResult dataKeyResult = keyManager.generateDataKey(masterKeyArn);
      final byte[] hmacKey = new byte[32];
      new SecureRandom().nextBytes(hmacKey);
      final String keyName = "key-" + column.table + "-" + column.column + "-" + System.currentTimeMillis();
      final KeyMetadata newKeyMetadata =
          KeyMetadata.builder()
              .keyName(keyName)
              .masterKeyArn(masterKeyArn)
              .encryptedDataKey(dataKeyResult.getEncryptedKey())
              .hmacKey(hmacKey)
              .keySpec("AES_256")
              .createdAt(Instant.now())
              .lastUsedAt(Instant.now())
              .build();
      final int storedKeyId = keyManager.storeKeyMetadata(column.table, column.column, newKeyMetadata);
      newKeyId = storedKeyId;
      final StoredKey newKey = new StoredKey(storedKeyId, masterKeyArn, dataKeyResult.getEncryptedKey(), hmacKey);
      keysToClear.add(newKey);

      conn.setAutoCommit(false);
      autoCommitChanged = true;
      final int switched;
      try (PreparedStatement stmt = conn.prepareStatement(getSwitchEncryptionMetadataKeySql())) {
        stmt.setInt(1, storedKeyId);
        stmt.setTimestamp(2, Timestamp.from(Instant.now()));
        stmt.setString(3, column.table);
        stmt.setString(4, column.column);
        stmt.setInt(5, oldKey.id);
        switched = stmt.executeUpdate();
      }
      if (switched == 0) {
        throw new KeyManagementException(Messages.get("KeyManagementUtility.rotationSwitchConflict",
            new Object[]{tableName, columnName, String.valueOf(oldKey.id), String.valueOf(storedKeyId)}));
      }
      conn.commit();
      switchCommitted = true;
      LOGGER.info(() -> Messages.get("KeyManagementUtility.rotationKeySwitched",
          new Object[]{tableName, columnName, String.valueOf(storedKeyId), String.valueOf(oldKey.id)}));

      try {
        metadataManager.refreshMetadata();
      } catch (MetadataException e) {
        LOGGER.warning(() -> Messages.get("KeyManagementUtility.refreshAfterRotationFailed",
            new Object[]{tableName, columnName, e.getMessage()}));
      }

      return reencryptRows(conn, column, tableName, columnName, newKey, current.algorithm,
          Collections.singletonList(oldKey), batchSize);

    } catch (KeyManagementException e) {
      if (newKeyId != null && !switchCommitted && conn != null && target != null) {
        throw cleanUpUnusedKey(conn, target, tableName, columnName, oldKeyId, newKeyId, autoCommitChanged, e);
      }
      throw e;
    } catch (SQLException | RuntimeException e) {
      if (newKeyId != null && !switchCommitted && conn != null && target != null) {
        throw cleanUpUnusedKey(conn, target, tableName, columnName, oldKeyId, newKeyId, autoCommitChanged, e);
      }
      if (autoCommitChanged) {
        rollbackQuietly(conn);
      }
      if (switchCommitted) {
        throw new KeyManagementException(Messages.get("KeyManagementUtility.rotateAndReencryptFailedAfterSwitch",
            new Object[]{tableName, columnName, String.valueOf(newKeyId), e.getMessage(),
                String.valueOf(oldKeyId)}), e);
      }
      throw new KeyManagementException(Messages.get("KeyManagementUtility.rotateAndReencryptFailed",
          new Object[]{tableName, columnName, e.getMessage()}), e);
    } finally {
      restoreAutoCommit(conn, originalAutoCommit, autoCommitChanged);
      closeConnectionQuietly(conn);
      for (StoredKey key : keysToClear) {
        key.clear();
      }
    }
  }

  /**
   * Handles a rotation failure after the new key row was stored and before the switch was known to
   * be committed. Rolls back, then deletes the new {@code key_storage} row unless the column already
   * uses it. Returns the exception to throw; the original failure is its cause.
   */
  private KeyManagementException cleanUpUnusedKey(
      Connection conn, ColumnTarget target, String tableName, String columnName,
      int oldKeyId, int newKeyId, boolean autoCommitChanged, Exception cause) {
    if (autoCommitChanged) {
      rollbackQuietly(conn);
    }
    try {
      final @Nullable Integer currentKeyId = loadColumnKeyId(conn, target);
      if (currentKeyId != null && currentKeyId == newKeyId) {
        return new KeyManagementException(Messages.get("KeyManagementUtility.rotateAndReencryptFailedAfterSwitch",
            new Object[]{tableName, columnName, String.valueOf(newKeyId), cause.getMessage(),
                String.valueOf(oldKeyId)}), cause);
      }
      try (PreparedStatement stmt = conn.prepareStatement(getDeleteKeyByIdSql())) {
        stmt.setInt(1, newKeyId);
        stmt.executeUpdate();
      }
      if (!conn.getAutoCommit()) {
        conn.commit();
      }
      return new KeyManagementException(Messages.get("KeyManagementUtility.rotateAndReencryptFailedKeyRemoved",
          new Object[]{tableName, columnName, cause.getMessage(), String.valueOf(newKeyId),
              String.valueOf(oldKeyId)}), cause);
    } catch (SQLException | RuntimeException cleanupError) {
      if (autoCommitChanged) {
        rollbackQuietly(conn);
      }
      LOGGER.warning(() -> Messages.get("KeyManagementUtility.newKeyCleanupFailed",
          new Object[]{String.valueOf(newKeyId), tableName, columnName, cleanupError.getMessage()}));
      return new KeyManagementException(Messages.get("KeyManagementUtility.rotateAndReencryptFailedKeyOrphaned",
          new Object[]{tableName, columnName, cause.getMessage(), String.valueOf(newKeyId),
              cleanupError.getMessage(), String.valueOf(oldKeyId)}), cause);
    }
  }

  /**
   * Re-encrypts the values that are still encrypted under one of {@code oldKeyIds} into the
   * column's current key. The current key is read from the database, not from the metadata cache.
   * Uses the same batching, ordering and HMAC matching as {@link #rotateDataKeyAndReencrypt}. The
   * method is idempotent and safe to rerun: values already under the current key are skipped, and
   * values that match neither the current key nor any old key are counted, reported (first
   * {@link DataKeyReencryptionResult#MAX_REPORTED_UNMATCHED_KEYS} primary keys) and left unchanged.
   *
   * <p>Use it to resume a failed {@code rotateDataKeyAndReencrypt}, to convert rows written by
   * stale plugin instances after a rotation, and to recover a column after
   * {@link #rotateDataKey(String, String, String)} was called on it. Run it on a plain JDBC
   * connection without the KMS encryption plugin. Old key rows and KMS keys are never deleted.
   * Before any write, the method checks that the table, the column and the primary key column
   * exist. Nothing primes the HMAC trigger: like {@link #rotateDataKeyAndReencrypt}, it relies on
   * the trigger looking the column's HMAC key up from the metadata for every row.
   *
   * @param tableName Name of the table, optionally schema-qualified ({@code schema.table}). The
   *     schema prefix is used only in the SQL against the data table. {@code encryption_metadata}
   *     is looked up with the bare table name, and the SQL uses the table and column spelling
   *     stored there.
   * @param columnName Name of the encrypted column
   * @param primaryKeyColumn Name of a single, unique, NOT NULL column used to page through the table
   * @param oldKeyIds Ids of the previous {@code key_storage} rows the remaining values are encrypted
   *     with. Must not contain the current key id.
   * @param batchSize Rows per transaction, 1 to {@link #MAX_REENCRYPTION_BATCH_SIZE}
   * @return the counts of re-encrypted, already-current and unmatched rows
   * @throws KeyManagementException if the master key of the current or an old key is not allowed,
   *     a key cannot be loaded or a batch fails
   * @throws IllegalArgumentException if an identifier, the key id list or the batch size is
   *     invalid, or no {@code encryptionAllowedMasterKeyArns} allow-list is configured
   */
  public DataKeyReencryptionResult reencryptRemainingRows(
      String tableName, String columnName, String primaryKeyColumn,
      List<Integer> oldKeyIds, int batchSize) throws KeyManagementException {
    validateReencryptionArguments(tableName, columnName, primaryKeyColumn, batchSize);
    // The values are re-encrypted into the column's current key, whose master key is read from
    // key_storage. Without an allow-list to check it against, a repointed row would decide it.
    if (!keyManager.getConfig().restrictsMasterKeys()) {
      throw new IllegalArgumentException(Messages.get("KeyManagementUtility.reencryptAllowListRequired",
          new Object[]{EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name}));
    }
    Objects.requireNonNull(oldKeyIds, Messages.get("KeyManagementUtility.oldKeyIdsNull"));
    final Set<Integer> uniqueOldKeyIds = new LinkedHashSet<>();
    for (Integer oldKeyId : oldKeyIds) {
      if (oldKeyId == null) {
        throw new IllegalArgumentException(Messages.get("KeyManagementUtility.oldKeyIdsEmpty"));
      }
      uniqueOldKeyIds.add(oldKeyId);
    }
    if (uniqueOldKeyIds.isEmpty()) {
      throw new IllegalArgumentException(Messages.get("KeyManagementUtility.oldKeyIdsEmpty"));
    }

    Connection conn = null;
    boolean originalAutoCommit = true;
    boolean autoCommitChanged = false;
    final List<StoredKey> keysToClear = new ArrayList<>();
    try {
      conn = getConnection();
      ensurePlainConnection(conn);
      originalAutoCommit = conn.getAutoCommit();

      final CurrentColumnKey current = loadCurrentKey(conn, tableName, columnName);
      keysToClear.add(current.key);
      final List<StoredKey> oldKeys = new ArrayList<>();
      for (Integer oldKeyId : uniqueOldKeyIds) {
        if (oldKeyId == current.key.id) {
          throw new KeyManagementException(Messages.get("KeyManagementUtility.oldKeyIsCurrent",
              new Object[]{String.valueOf(oldKeyId), tableName, columnName}));
        }
        final StoredKey oldKey = loadKeyById(conn, oldKeyId);
        if (oldKey == null) {
          throw new KeyManagementException(Messages.get("KeyManagementUtility.oldKeyNotFound",
              new Object[]{String.valueOf(oldKeyId)}));
        }
        oldKeys.add(oldKey);
        keysToClear.add(oldKey);
      }
      // Refuse an unlisted master key before any batch runs, rather than partway through.
      keyManager.authorizeMasterKey(current.key.masterKeyArn);
      for (StoredKey oldKey : oldKeys) {
        keyManager.authorizeMasterKey(oldKey.masterKeyArn);
      }
      final ColumnTarget target = new ColumnTarget(
          schemaPrefix(tableName), current.storedTable, current.storedColumn, primaryKeyColumn);
      checkColumnsExist(conn, target);
      checkPrimaryKeyType(conn, target);

      conn.setAutoCommit(false);
      autoCommitChanged = true;
      return reencryptRows(conn, target, tableName, columnName, current.key, current.algorithm,
          oldKeys, batchSize);

    } catch (KeyManagementException e) {
      throw e;
    } catch (SQLException | RuntimeException e) {
      if (autoCommitChanged) {
        rollbackQuietly(conn);
      }
      throw new KeyManagementException(Messages.get("KeyManagementUtility.reencryptRemainingRowsFailed",
          new Object[]{tableName, columnName, e.getMessage()}), e);
    } finally {
      restoreAutoCommit(conn, originalAutoCommit, autoCommitChanged);
      closeConnectionQuietly(conn);
      for (StoredKey key : keysToClear) {
        key.clear();
      }
    }
  }

  /**
   * Batch loop shared by {@link #rotateDataKeyAndReencrypt} and {@link #reencryptRemainingRows}.
   * The connection must be in manual-commit mode. Each batch is one transaction. The SELECT and
   * UPDATE statements are prepared once per run and reused by every batch.
   */
  private DataKeyReencryptionResult reencryptRows(
      Connection conn, ColumnTarget target, String tableName, String columnName,
      StoredKey targetKey, String algorithm, List<StoredKey> sourceKeys, int batchSize)
      throws KeyManagementException {
    final List<Integer> sourceKeyIds = new ArrayList<>();
    for (StoredKey sourceKey : sourceKeys) {
      sourceKeyIds.add(sourceKey.id);
    }
    LOGGER.info(() -> Messages.get("KeyManagementUtility.reencryptStarting",
        new Object[]{tableName, columnName, String.valueOf(targetKey.id), sourceKeyIds.toString(),
            String.valueOf(batchSize)}));

    long reencryptedCount = 0;
    long alreadyCurrentCount = 0;
    long unmatchedCount = 0;
    int batchCount = 0;
    int batchNumber = 0;
    final List<Object> unmatchedPrimaryKeys = new ArrayList<>();
    @Nullable Object lastPk = null;

    final PageQuery pages = new PageQuery(conn, target, true);
    @Nullable PreparedStatement update = null;
    try {
      while (true) {
        batchNumber++;
        long batchReencrypted = 0;
        long batchAlreadyCurrent = 0;
        final List<Object> batchUnmatched = new ArrayList<>();
        int rowsRead = 0;
        try {
          final byte[] targetDataKey = targetKey.getDataKey(keyManager);
          final List<Object> pendingPks = new ArrayList<>();
          try (ResultSet rs = pages.execute(lastPk, batchSize)) {
            while (rs.next()) {
              rowsRead++;
              final @Nullable Object pk = rs.getObject(1);
              final byte @Nullable [] value = rs.getBytes(2);
              if (pk == null) {
                continue;
              }
              lastPk = pk;
              if (value == null) {
                continue;
              }
              if (encryptionService.verifyEncryptedData(value, targetKey.hmacKey)) {
                batchAlreadyCurrent++;
                continue;
              }
              final @Nullable StoredKey sourceKey = findMatchingKey(value, sourceKeys);
              if (sourceKey == null) {
                batchUnmatched.add(pk);
                continue;
              }
              final byte[] newValue = encryptionService.reencrypt(value, sourceKey.getDataKey(keyManager),
                  sourceKey.hmacKey, targetDataKey, targetKey.hmacKey, algorithm);
              if (update == null) {
                update = conn.prepareStatement(getUpdateEncryptedValueSql(target));
              }
              update.setBytes(1, newValue);
              update.setObject(2, pk);
              update.setBytes(3, value);
              update.addBatch();
              pendingPks.add(pk);
            }
          }

          if (update != null && !pendingPks.isEmpty()) {
            final int[] updateCounts = update.executeBatch();
            for (int i = 0; i < pendingPks.size(); i++) {
              final int count = i < updateCounts.length ? updateCounts[i] : 0;
              if (count != Statement.SUCCESS_NO_INFO && count < 1) {
                throw SqlExceptionFactory.create(
                    SqlState.GENERAL_ERROR,
                    Messages.get(
                        "KeyManagementUtility.rowUpdateMissed",
                        new Object[] {String.valueOf(pendingPks.get(i))}));
              }
            }
            batchReencrypted = pendingPks.size();
          }
          conn.commit();
        } catch (SQLException | RuntimeException e) {
          rollbackQuietly(conn);
          throw new KeyManagementException(Messages.get("KeyManagementUtility.reencryptFailed",
              new Object[]{tableName, columnName, String.valueOf(batchNumber), String.valueOf(reencryptedCount),
                  e.getMessage(), String.valueOf(targetKey.id), sourceKeyIds.toString()}), e);
        }

        if (rowsRead > 0) {
          batchCount++;
        }
        reencryptedCount += batchReencrypted;
        alreadyCurrentCount += batchAlreadyCurrent;
        unmatchedCount += batchUnmatched.size();
        for (Object pk : batchUnmatched) {
          if (unmatchedPrimaryKeys.size() >= DataKeyReencryptionResult.MAX_REPORTED_UNMATCHED_KEYS) {
            break;
          }
          unmatchedPrimaryKeys.add(pk);
        }
        final int committedBatch = batchNumber;
        final long loggedReencrypted = batchReencrypted;
        final long loggedAlreadyCurrent = batchAlreadyCurrent;
        final int loggedUnmatched = batchUnmatched.size();
        LOGGER.fine(() -> Messages.get("KeyManagementUtility.batchCommitted",
            new Object[]{tableName, columnName, String.valueOf(committedBatch), String.valueOf(loggedReencrypted),
                String.valueOf(loggedAlreadyCurrent), String.valueOf(loggedUnmatched)}));

        if (rowsRead < batchSize) {
          break;
        }
      }
    } finally {
      pages.close();
      closeStatementQuietly(update);
    }

    if (unmatchedCount > 0) {
      final long loggedUnmatchedCount = unmatchedCount;
      LOGGER.warning(() -> Messages.get("KeyManagementUtility.unmatchedRows",
          new Object[]{tableName, columnName, String.valueOf(loggedUnmatchedCount), String.valueOf(targetKey.id),
              sourceKeyIds.toString(), unmatchedPrimaryKeys.toString()}));
    }
    final DataKeyReencryptionResult result = new DataKeyReencryptionResult(tableName, columnName, targetKey.id,
        sourceKeyIds, reencryptedCount, alreadyCurrentCount, unmatchedCount, batchCount, unmatchedPrimaryKeys);
    LOGGER.info(() -> Messages.get("KeyManagementUtility.reencryptCompleted",
        new Object[]{tableName, columnName, String.valueOf(result.getReencryptedCount()),
            String.valueOf(result.getAlreadyCurrentCount()), String.valueOf(result.getUnmatchedCount()),
            String.valueOf(result.getBatchCount())}));
    return result;
  }

  /**
   * Read-only pass of the rotation: every non-null value must verify against the current HMAC key.
   * Throws before any change otherwise.
   */
  private void precheckRowsUnderKey(
      Connection conn, ColumnTarget target, String tableName, String columnName,
      StoredKey currentKey, int batchSize) throws SQLException {
    long mismatchCount = 0;
    final List<Object> mismatchedPks = new ArrayList<>();
    @Nullable Object lastPk = null;
    try (PageQuery pages = new PageQuery(conn, target, false)) {
      while (true) {
        int rowsRead = 0;
        try (ResultSet rs = pages.execute(lastPk, batchSize)) {
          while (rs.next()) {
            rowsRead++;
            final @Nullable Object pk = rs.getObject(1);
            final byte @Nullable [] value = rs.getBytes(2);
            if (pk == null) {
              continue;
            }
            lastPk = pk;
            if (value != null && !encryptionService.verifyEncryptedData(value, currentKey.hmacKey)) {
              mismatchCount++;
              if (mismatchedPks.size() < DataKeyReencryptionResult.MAX_REPORTED_UNMATCHED_KEYS) {
                mismatchedPks.add(pk);
              }
            }
          }
        }
        if (rowsRead < batchSize) {
          break;
        }
      }
    }
    if (mismatchCount > 0) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.rotationPrecheckFailed",
          new Object[]{tableName, columnName, String.valueOf(mismatchCount), String.valueOf(currentKey.id),
              mismatchedPks.toString()}));
    }
  }

  private @Nullable StoredKey findMatchingKey(byte[] value, List<StoredKey> keys) {
    for (StoredKey key : keys) {
      if (encryptionService.verifyEncryptedData(value, key.hmacKey)) {
        return key;
      }
    }
    return null;
  }

  /**
   * Throws if the column holds a non-null value, before anything is changed. Switching the data
   * key does not re-encrypt rows, so it would make every existing value unreadable.
   */
  // The algorithm is checked first: a column that cannot be rotated at all is reported as such,
  // rather than pointing the caller at rotateDataKeyAndReencrypt, which refuses it too.
  private void requireEmptyRotatableColumn(String tableName, String columnName) throws KeyManagementException {
    Connection conn = null;
    try {
      conn = getConnection();
      final CurrentColumnKey current = loadCurrentKey(conn, tableName, columnName);
      requireRotatableAlgorithm(tableName, columnName, current.algorithm);
      final ColumnTarget target =
          new ColumnTarget(schemaPrefix(tableName), current.storedTable, current.storedColumn, "");
      try (PreparedStatement stmt = conn.prepareStatement(getSelectAnyValueSql(target));
           ResultSet rs = stmt.executeQuery()) {
        if (rs.next()) {
          throw new KeyManagementException(
              Messages.get("KeyManagementUtility.rotateColumnHasData", new Object[]{tableName, columnName}));
        }
      }
    } catch (KeyManagementException e) {
      throw e;
    } catch (SQLException e) {
      throw new KeyManagementException(
          Messages.get("KeyManagementUtility.rotateDataKeyFailed", new Object[]{e.getMessage(), e}),
          e);
    } finally {
      closeConnectionQuietly(conn);
    }
  }

  /**
   * Reads the column's current key, algorithm and stored names from the database, bypassing the
   * metadata cache. The metadata is looked up with the bare table name, as the plugin stores it.
   */
  private CurrentColumnKey loadCurrentKey(Connection conn, String tableName, String columnName)
      throws SQLException {
    try (PreparedStatement stmt = conn.prepareStatement(getSelectCurrentKeySql())) {
      stmt.setString(1, unqualifiedTableName(tableName));
      stmt.setString(2, columnName);
      try (ResultSet rs = stmt.executeQuery()) {
        if (!rs.next()) {
          throw new KeyManagementException(Messages.get(
              "KeyManagementUtility.noEncryptionConfigExc", new Object[]{tableName + "." + columnName}));
        }
        final StoredKey key = readStoredKey(rs, rs.getInt("key_id"));
        final @Nullable String algorithm = rs.getString("encryption_algorithm");
        final @Nullable String storedTable = rs.getString("table_name");
        final @Nullable String storedColumn = rs.getString("column_name");
        if (storedTable == null || !isValidIdentifier(storedTable)) {
          throw new KeyManagementException(Messages.get("KeyManagementUtility.invalidStoredName",
              new Object[]{tableName, columnName, String.valueOf(storedTable)}));
        }
        if (storedColumn == null || !isValidIdentifier(storedColumn)) {
          throw new KeyManagementException(Messages.get("KeyManagementUtility.invalidStoredName",
              new Object[]{tableName, columnName, String.valueOf(storedColumn)}));
        }
        return new CurrentColumnKey(key,
            algorithm == null || algorithm.trim().isEmpty() ? EncryptionAlgorithm.AES_256_GCM : algorithm,
            storedTable, storedColumn);
      }
    }
  }

  /** Reads the key id the column uses now, or null if the column has no metadata row. */
  private @Nullable Integer loadColumnKeyId(Connection conn, ColumnTarget target) throws SQLException {
    try (PreparedStatement stmt = conn.prepareStatement(getSelectColumnKeyIdSql())) {
      stmt.setString(1, target.table);
      stmt.setString(2, target.column);
      try (ResultSet rs = stmt.executeQuery()) {
        return rs.next() ? rs.getInt("key_id") : null;
      }
    }
  }

  /**
   * Checks that the table, the column and the primary key column exist, with a query that reads no
   * rows. Runs before any change, so a wrong name fails without side effects.
   */
  private void checkColumnsExist(Connection conn, ColumnTarget target) throws KeyManagementException {
    try (PreparedStatement stmt = conn.prepareStatement(getProbeSql(target));
         ResultSet ignored = stmt.executeQuery()) {
      // WHERE FALSE: no rows to read.
    } catch (SQLException e) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.relationCheckFailed",
          new Object[]{quoteTableName(target), quoteIdentifier(target.column),
              quoteIdentifier(target.primaryKeyColumn), e.getMessage()}), e);
    }
  }

  /**
   * On PostgreSQL, refuses a primary key whose type is not built in, before any change. Paging and
   * the update compare the primary key with the built-in operators, which for a type such as
   * citext would compare differently from the type's own ordering and could skip rows.
   */
  private void checkPrimaryKeyType(Connection conn, ColumnTarget target) throws KeyManagementException {
    if (!keyManager.isPostgreSQL()) {
      return;
    }
    @Nullable String typeName = null;
    boolean builtIn = false;
    try (PreparedStatement stmt = conn.prepareStatement(SELECT_PG_PRIMARY_KEY_TYPE_SQL)) {
      stmt.setString(1, quoteTableName(target));
      stmt.setString(2, target.primaryKeyColumn);
      try (ResultSet rs = stmt.executeQuery()) {
        if (rs.next()) {
          typeName = rs.getString("type_name");
          builtIn = rs.getBoolean("built_in");
        }
      }
    } catch (SQLException e) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.primaryKeyTypeCheckFailed",
          new Object[]{quoteTableName(target), quoteIdentifier(target.primaryKeyColumn), e.getMessage()}), e);
    }
    if (!builtIn) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.unsupportedPrimaryKeyType",
          new Object[]{quoteTableName(target), quoteIdentifier(target.primaryKeyColumn),
              typeName == null ? "unknown" : typeName}));
    }
  }

  private @Nullable StoredKey loadKeyById(Connection conn, int keyId) throws SQLException {
    try (PreparedStatement stmt = conn.prepareStatement(getSelectKeyByIdSql())) {
      stmt.setInt(1, keyId);
      try (ResultSet rs = stmt.executeQuery()) {
        if (!rs.next()) {
          return null;
        }
        return readStoredKey(rs, rs.getInt("id"));
      }
    }
  }

  private StoredKey readStoredKey(ResultSet rs, int keyId) throws SQLException {
    final @Nullable String masterKeyArn = rs.getString("master_key_arn");
    final @Nullable String encryptedDataKey = rs.getString("encrypted_data_key");
    final byte @Nullable [] hmacKey = rs.getBytes("hmac_key");
    if (masterKeyArn == null || encryptedDataKey == null || hmacKey == null) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.incompleteKeyRow",
          new Object[]{String.valueOf(keyId)}));
    }
    return new StoredKey(keyId, masterKeyArn, encryptedDataKey, hmacKey);
  }

  private void ensurePlainConnection(Connection conn) throws SQLException {
    if (conn.isWrapperFor(KmsEncryptionConnectionPlugin.class)) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.pluginConnectionNotAllowed"));
    }
  }

  private static void validateReencryptionArguments(
      String tableName, String columnName, String primaryKeyColumn, int batchSize) {
    Objects.requireNonNull(tableName, Messages.get("KeyManagementUtility.tableNameNull"));
    Objects.requireNonNull(columnName, Messages.get("KeyManagementUtility.columnNameNull"));
    Objects.requireNonNull(primaryKeyColumn, Messages.get("KeyManagementUtility.primaryKeyColumnNull"));

    validateTableAndColumn(tableName, columnName);
    if (!isValidIdentifier(primaryKeyColumn)) {
      throw new IllegalArgumentException(
          Messages.get("KeyManagementUtility.invalidPrimaryKeyColumn", new Object[]{primaryKeyColumn}));
    }
    if (primaryKeyColumn.equalsIgnoreCase(columnName)) {
      throw new IllegalArgumentException(
          Messages.get("KeyManagementUtility.primaryKeySameAsColumn", new Object[]{primaryKeyColumn}));
    }
    if (batchSize < 1 || batchSize > MAX_REENCRYPTION_BATCH_SIZE) {
      throw new IllegalArgumentException(Messages.get("KeyManagementUtility.invalidBatchSize",
          new Object[]{String.valueOf(MAX_REENCRYPTION_BATCH_SIZE), String.valueOf(batchSize)}));
    }
  }

  private static void validateTableAndColumn(String tableName, String columnName) {
    final String[] tableParts = tableName.split("\\.", -1);
    boolean validTable = tableParts.length <= 2;
    for (String part : tableParts) {
      validTable = validTable && isValidIdentifier(part);
    }
    if (!validTable) {
      throw new IllegalArgumentException(
          Messages.get("KeyManagementUtility.invalidTableName", new Object[]{tableName}));
    }
    if (!isValidIdentifier(columnName)) {
      throw new IllegalArgumentException(
          Messages.get("KeyManagementUtility.invalidColumnName", new Object[]{columnName}));
    }
  }

  /** The {@link SchemaName} identifier rule, plus a 64-character cap. */
  private static boolean isValidIdentifier(String identifier) {
    return identifier.length() <= MAX_IDENTIFIER_LENGTH && SchemaName.isValidIdentifier(identifier);
  }

  private String quoteIdentifier(String identifier) {
    return keyManager.isPostgreSQL() ? "\"" + identifier + "\"" : "`" + identifier + "`";
  }

  private String quoteTableName(ColumnTarget target) {
    final String table = quoteIdentifier(target.table);
    return target.schema == null ? table : quoteIdentifier(target.schema) + "." + table;
  }

  private static String unqualifiedTableName(String tableName) {
    return tableName.substring(tableName.lastIndexOf('.') + 1);
  }

  private static @Nullable String schemaPrefix(String tableName) {
    final int dot = tableName.lastIndexOf('.');
    return dot < 0 ? null : tableName.substring(0, dot);
  }

  private void closeStatementQuietly(@Nullable PreparedStatement stmt) {
    if (stmt == null) {
      return;
    }
    try {
      stmt.close();
    } catch (SQLException e) {
      LOGGER.fine(() -> Messages.get("KeyManagementUtility.closeStatementFailed", new Object[]{e.getMessage()}));
    }
  }

  private void rollbackQuietly(@Nullable Connection conn) {
    if (conn == null) {
      return;
    }
    try {
      conn.rollback();
    } catch (SQLException e) {
      LOGGER.warning(() -> Messages.get("KeyManagementUtility.rollbackFailed", new Object[]{e.getMessage()}));
    }
  }

  private void restoreAutoCommit(@Nullable Connection conn, boolean originalAutoCommit, boolean changed) {
    if (conn == null || !changed) {
      return;
    }
    try {
      conn.setAutoCommit(originalAutoCommit);
    } catch (SQLException e) {
      LOGGER.warning(() -> Messages.get("KeyManagementUtility.restoreAutoCommitFailed",
          new Object[]{e.getMessage()}));
    }
  }

  private void closeConnectionQuietly(@Nullable Connection conn) {
    try {
      closeConnection(conn);
    } catch (SQLException e) {
      LOGGER.warning(() -> Messages.get("KeyManagementUtility.closeConnectionFailed", new Object[]{e.getMessage()}));
    }
  }

  /** A key_storage row, with its plaintext data key decrypted on first use. */
  private static final class StoredKey {
    private final int id;
    private final String masterKeyArn;
    private final String encryptedDataKey;
    private final byte[] hmacKey;
    private byte @Nullable [] dataKey;

    private StoredKey(int id, String masterKeyArn, String encryptedDataKey, byte[] hmacKey) {
      this.id = id;
      this.masterKeyArn = masterKeyArn;
      this.encryptedDataKey = encryptedDataKey;
      this.hmacKey = hmacKey;
    }

    private byte[] getDataKey(KeyManager keyManager) throws KeyManagementException {
      byte @Nullable [] key = dataKey;
      if (key == null) {
        key = keyManager.decryptDataKey(encryptedDataKey, masterKeyArn);
        dataKey = key;
      }
      return key;
    }

    private void clear() {
      final byte @Nullable [] key = dataKey;
      if (key != null) {
        Arrays.fill(key, (byte) 0);
      }
      dataKey = null;
    }
  }

  /** The current key of a column, the column's algorithm and its names as stored in the metadata. */
  private static final class CurrentColumnKey {
    private final StoredKey key;
    private final String algorithm;
    private final String storedTable;
    private final String storedColumn;

    private CurrentColumnKey(StoredKey key, String algorithm, String storedTable, String storedColumn) {
      this.key = key;
      this.algorithm = algorithm;
      this.storedTable = storedTable;
      this.storedColumn = storedColumn;
    }
  }

  /**
   * The data table and columns used in SQL. The table and column names are the validated spelling
   * stored in {@code encryption_metadata}; the schema prefix and the primary key column are the
   * caller's validated spelling.
   */
  private static final class ColumnTarget {
    private final @Nullable String schema;
    private final String table;
    private final String column;
    private final String primaryKeyColumn;

    private ColumnTarget(@Nullable String schema, String table, String column, String primaryKeyColumn) {
      this.schema = schema;
      this.table = table;
      this.column = column;
      this.primaryKeyColumn = primaryKeyColumn;
    }
  }

  /**
   * The first-page and next-page keyset SELECT statements of one run, each prepared on first use
   * and reused for every later page.
   */
  private final class PageQuery implements AutoCloseable {
    private final Connection conn;
    private final ColumnTarget target;
    private final boolean forUpdate;
    private @Nullable PreparedStatement firstPage;
    private @Nullable PreparedStatement nextPage;

    private PageQuery(Connection conn, ColumnTarget target, boolean forUpdate) {
      this.conn = conn;
      this.target = target;
      this.forUpdate = forUpdate;
    }

    private ResultSet execute(@Nullable Object lastPk, int batchSize) throws SQLException {
      if (lastPk == null) {
        PreparedStatement stmt = firstPage;
        if (stmt == null) {
          stmt = conn.prepareStatement(getSelectPageSql(target, true, forUpdate));
          firstPage = stmt;
        }
        stmt.setInt(1, batchSize);
        return stmt.executeQuery();
      }
      PreparedStatement stmt = nextPage;
      if (stmt == null) {
        stmt = conn.prepareStatement(getSelectPageSql(target, false, forUpdate));
        nextPage = stmt;
      }
      stmt.setObject(1, lastPk);
      stmt.setInt(2, batchSize);
      return stmt.executeQuery();
    }

    @Override
    public void close() {
      closeStatementQuietly(firstPage);
      closeStatementQuietly(nextPage);
    }
  }

  /**
   * Initializes encryption for a new table and column combination. This is a convenience method
   * that creates everything needed for encryption.
   *
   * @param tableName Name of the table
   * @param columnName Name of the column
   * @param masterKeyArn ARN of the master key to use
   * @throws KeyManagementException if initialization fails
   */
  public void initializeEncryptionForColumn(
      String tableName, String columnName, String masterKeyArn) throws KeyManagementException {
    initializeEncryptionForColumn(tableName, columnName, masterKeyArn, EncryptionAlgorithm.AES_256_GCM);
  }

  /**
   * Initializes encryption for a new table and column combination with specified algorithm.
   *
   * @param tableName Name of the table
   * @param columnName Name of the column
   * @param masterKeyArn ARN of the master key to use
   * @param algorithm Encryption algorithm to use. Only AES-256-GCM (the default if null or blank) is
   *     accepted, because the data key created is always 256 bits.
   * @throws KeyManagementException if initialization fails
   * @throws IllegalArgumentException if the algorithm is not AES-256-GCM
   */
  public void initializeEncryptionForColumn(
      String tableName, String columnName, String masterKeyArn, final @Nullable String algorithm)
      throws KeyManagementException {
    requireCreatableAlgorithm(algorithm);
    LOGGER.info(() -> Messages.get("KeyManagementUtility.initColumnEncryption", new Object[]{tableName, columnName}));

    // Check if column is already encrypted
    try {
      if (metadataManager.isColumnEncrypted(tableName, columnName)) {
        throw new KeyManagementException(Messages.get(
            "KeyManagementUtility.columnAlreadyEncrypted",
            new Object[]{tableName + "." + columnName
                + " is already encrypted"}));
      }
    } catch (MetadataException e) {
      throw new KeyManagementException(Messages.get("KeyManagementUtility.checkEncryptionStatusFailed"), e);
    }

    // Generate and store the data key
    generateAndStoreDataKey(tableName, columnName, masterKeyArn, algorithm);
  }

  /**
   * Removes encryption configuration for a table and column. This does not delete the actual key
   * data for security reasons.
   *
   * @param tableName Name of the table
   * @param columnName Name of the column
   * @throws KeyManagementException if removal fails
   */
  public void removeEncryptionForColumn(String tableName, String columnName)
      throws KeyManagementException {
    Objects.requireNonNull(tableName, "Table name cannot be null");
    Objects.requireNonNull(columnName, "Column name cannot be null");

    LOGGER.info(() -> Messages.get("KeyManagementUtility.removingEncryption", new Object[]{tableName, columnName}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getDeleteEncryptionMetadataSql())) {

        stmt.setString(1, tableName);
        stmt.setString(2, columnName);

        int rowsAffected = stmt.executeUpdate();
        if (rowsAffected == 0) {
          LOGGER.warning(() -> Messages.get(
              "KeyManagementUtility.noEncryptionConfig", new Object[]{tableName, columnName}));
        } else {
          LOGGER.info(() -> Messages.get(
              "KeyManagementUtility.encryptionRemoved", new Object[]{tableName, columnName}));
        }

        // Refresh metadata cache
        metadataManager.refreshMetadata();
      }
    } catch (MetadataException e) {
      LOGGER.severe(() -> Messages.get("KeyManagementUtility.refreshAfterRemoveFailed", new Object[]{e}));
      throw new KeyManagementException(
          Messages.get("KeyManagementUtility.refreshMetadataFailed", new Object[]{e.getMessage(), e}),
          e);
    } catch (SQLException e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManagementUtility.removeEncryptionFailed", new Object[]{tableName, columnName, e}));
      throw new KeyManagementException(
          Messages.get("KeyManagementUtility.removeEncryptionConfigFailed",
              new Object[]{e.getMessage()}), e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManagementUtility.closeConnectionFailed", new Object[]{e.getMessage()}));
      }
    }
  }

  /**
   * Lists all columns that use a specific key ID. Useful for understanding the impact of key
   * operations.
   *
   * @param keyId The key ID to search for: the {@code key_storage.id} value, in decimal
   * @return List of table.column identifiers using the key
   * @throws KeyManagementException if query fails
   * @throws IllegalArgumentException if the key ID is not an integer
   * @deprecated Use {@link #getColumnsUsingKey(int)}.
   */
  @Deprecated
  public List<String> getColumnsUsingKey(String keyId) throws KeyManagementException {
    Objects.requireNonNull(keyId, "Key ID cannot be null");
    return getColumnsUsingKey(KeyManager.parseKeyId(keyId));
  }

  /**
   * Lists all columns that use a specific key ID. Useful for understanding the impact of key
   * operations.
   *
   * @param keyId The key ID to search for: the {@code key_storage.id} value
   * @return List of table.column identifiers using the key
   * @throws KeyManagementException if query fails
   */
  public List<String> getColumnsUsingKey(int keyId) throws KeyManagementException {
    LOGGER.finest(() -> Messages.get("KeyManagementUtility.findingColumns", new Object[]{String.valueOf(keyId)}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getSelectColumnsWithKeySql())) {

        stmt.setInt(1, keyId);

        try (ResultSet rs = stmt.executeQuery()) {
          List<String> columns = new ArrayList<>();
          while (rs.next()) {
            String tableName = rs.getString("table_name");
            String columnName = rs.getString("column_name");
            columns.add(tableName + "." + columnName);
          }
          return columns;
        }
      }

    } catch (SQLException e) {
      LOGGER.severe(() -> Messages.get("KeyManagementUtility.findColumnsFailed",
          new Object[]{String.valueOf(keyId), e.getMessage()}));
      throw new KeyManagementException(
          Messages.get("KeyManagementUtility.findColumnsForKeyFailed", new Object[]{e.getMessage(), e}),
          e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManagementUtility.closeConnectionFailed2", new Object[]{e.getMessage()}));
      }
    }
  }

  /**
   * Validates that a master key exists and is accessible.
   *
   * @param masterKeyArn ARN of the master key to validate
   * @return true if key is valid and accessible
   * @throws KeyManagementException if validation fails
   */
  public boolean validateMasterKey(String masterKeyArn) throws KeyManagementException {
    Objects.requireNonNull(masterKeyArn, "Master key ARN cannot be null");

    LOGGER.finest(() -> Messages.get(
        "KeyManagementUtility.validatingMasterKey", new Object[]{Sanitizer.arn(masterKeyArn)}));

    try {
      DescribeKeyRequest request = DescribeKeyRequest.builder().keyId(masterKeyArn).build();

      DescribeKeyResponse response = kmsClient.describeKey(request);
      software.amazon.awssdk.services.kms.model.KeyMetadata keyMetadata = response.keyMetadata();

      boolean isValid =
          keyMetadata.enabled()
              && keyMetadata.keyState() == KeyState.ENABLED
              && keyMetadata.keyUsage() == KeyUsageType.ENCRYPT_DECRYPT;

      LOGGER.finest(() -> Messages.get(
          "KeyManagementUtility.masterKeyValidated", new Object[]{Sanitizer.arn(masterKeyArn), isValid}));
      return isValid;

    } catch (Exception e) {
      LOGGER.severe(() -> Messages.get(
          "KeyManagementUtility.masterKeyValidationFailed",
          new Object[]{Sanitizer.arn(masterKeyArn), Sanitizer.errorSummary(e)}));
      throw new KeyManagementException(
          Messages.get(
              "KeyManagementUtility.validateMasterKeyFailed",
              new Object[]{Sanitizer.errorSummary(e)}),
          e);
    }
  }

  /** Stores encryption metadata in the database. */
  private void storeEncryptionMetadata(
      String tableName, String columnName, String algorithm, int keyId) throws SQLException {
    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getInsertEncryptionMetadataSql())) {

        Timestamp now = Timestamp.from(Instant.now());

        stmt.setString(1, tableName);
        stmt.setString(2, columnName);
        stmt.setString(3, algorithm);
        stmt.setInt(4, keyId);
        stmt.setTimestamp(5, now);
        stmt.setTimestamp(6, now);

        int rowsAffected = stmt.executeUpdate();
        if (rowsAffected == 0) {
          throw SqlExceptionFactory.create(
              SqlState.GENERAL_ERROR, Messages.get("KeyManagementUtility.storeMetadataNoRows"));
        }

        LOGGER.finest(() -> Messages.get("KeyManagementUtility.metadataStored", new Object[]{tableName, columnName}));
      }
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManagementUtility.closeConnectionFailed3", new Object[]{e.getMessage()}));
      }
    }
  }

  /** Updates the key ID for existing encryption metadata. */
  private void updateEncryptionMetadataKey(String tableName, String columnName, int newKeyId)
      throws SQLException {
    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getUpdateEncryptionMetadataKeySql())) {

        stmt.setInt(1, newKeyId);
        stmt.setTimestamp(2, Timestamp.from(Instant.now()));
        stmt.setString(3, tableName);
        stmt.setString(4, columnName);

        int rowsAffected = stmt.executeUpdate();
        if (rowsAffected == 0) {
          throw SqlExceptionFactory.create(
              SqlState.GENERAL_ERROR, Messages.get("KeyManagementUtility.updateMetadataKeyNoRows"));
        }

        LOGGER.finest(() -> Messages.get(
            "KeyManagementUtility.metadataKeyUpdated", new Object[]{tableName, columnName, newKeyId}));
      }
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("KeyManagementUtility.closeConnectionFailed4", new Object[]{e.getMessage()}));
      }
    }
  }
}
