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

package software.amazon;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.jdbc.plugin.encryption.factory.EncryptingDataSourceFactory;
import software.amazon.jdbc.plugin.encryption.key.DataKeyReencryptionResult;
import software.amazon.jdbc.plugin.encryption.key.KeyManagementException;
import software.amazon.jdbc.plugin.encryption.key.KeyManagementUtility;
import software.amazon.jdbc.plugin.encryption.key.KeyManager;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataManager;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.service.EncryptionAlgorithm;
import software.amazon.jdbc.plugin.encryption.wrapper.EncryptingDataSource;

/**
 * Example demonstrating how to use the KeyManagementUtility for administrative tasks. This class
 * shows typical workflows for setting up and managing encryption keys.
 *
 * <p>The main method runs the whole workflow once: it creates the tables, registers their
 * encrypted columns, writes sample rows, rotates keys, audits and removes a column. Run it against
 * a database where it has not run before, because it registers the columns and creates a KMS
 * master key each time.
 */
public class KeyManagementExample implements AutoCloseable {

  private static final Logger LOGGER = Logger.getLogger(KeyManagementExample.class.getName());

  // Replace these placeholders with your own values.
  private static final String JDBC_URL = "jdbc:postgresql://localhost:5432/mydb";
  private static final String JDBC_WRAPPER_URL =
      "jdbc:aws-wrapper:postgresql://localhost:5432/mydb";
  private static final String USERNAME = "myuser";
  private static final String PASSWORD = "mypassword";
  private static final String KMS_REGION = "us-east-1";
  private static final String MASTER_KEY_ARN =
      "arn:aws:kms:us-east-1:123456789012:key/existing-master-key";

  private final KeyManagementUtility keyManagementUtility;

  /** The connection the KeyManager works on; closed by {@link #close()}. */
  private final Connection connection;

  /**
   * Creates the example.
   *
   * @param dataSource the database the encrypted columns are in
   * @param kmsClient the KMS client the utility uses
   * @param allowedMasterKeyArns comma-separated master keys the utility may use: the keys of the
   *     columns it re-encrypts, and any new master key a column is rotated to
   * @throws Exception if the connection or the utility cannot be created
   */
  public KeyManagementExample(
      DataSource dataSource, KmsClient kmsClient, String allowedMasterKeyArns) throws Exception {
    // Create encryption configuration
    EncryptionConfig config =
        EncryptionConfig.builder()
            .kmsRegion(KMS_REGION)
            // The master keys the utility may use. Rotating a column to a new master key, and
            // reencryptRemainingRows(), refuse a key that is not listed.
            .allowedMasterKeyArns(allowedMasterKeyArns)
            .cacheEnabled(true)
            .cacheExpirationMinutes(30)
            .maxRetries(3)
            .retryBackoffBase(Duration.ofMillis(100))
            .build();

    // Create managers using a DataSource connection
    this.connection = dataSource.getConnection();
    boolean isPostgreSQL = connection.getMetaData().getDatabaseProductName()
        .toLowerCase().contains("postgresql");
    KeyManager keyManager = new KeyManager(kmsClient, connection, isPostgreSQL, config);
    MetadataManager metadataManager = new MetadataManager(dataSource, config);

    // Create utility
    this.keyManagementUtility =
        new KeyManagementUtility(keyManager, metadataManager, dataSource, kmsClient, config);
  }

  /**
   * Closes the connection the KeyManager works on.
   *
   * @throws SQLException if closing the connection fails
   */
  @Override
  public void close() throws SQLException {
    connection.close();
  }

  /**
   * Example: Setting up encryption for a new application.
   *
   * @throws KeyManagementException if key management operations fail
   */
  public void setupNewApplication() throws KeyManagementException {
    LOGGER.info("Setting up encryption for new application");

    // 1. The master key for the application. To create one instead, use
    // keyManagementUtility.createMasterKeyWithPermissions("JDBC Encryption Master Key for MyApp").
    String masterKeyArn = MASTER_KEY_ARN;

    // 2. Initialize encryption for sensitive columns
    keyManagementUtility.initializeEncryptionForColumn("users", "email", masterKeyArn);
    keyManagementUtility.initializeEncryptionForColumn("users", "ssn", masterKeyArn);
    keyManagementUtility.initializeEncryptionForColumn(
        "orders", "credit_card_number", masterKeyArn);
    // A column that is decommissioned later in this example (see removeEncryptionFromColumn)
    keyManagementUtility.initializeEncryptionForColumn(
        "old_table", "deprecated_column", masterKeyArn);

    LOGGER.info("Initialized encryption for users.email");
    LOGGER.info("Initialized encryption for users.ssn");
    LOGGER.info("Initialized encryption for orders.credit_card_number");
    LOGGER.info("Initialized encryption for old_table.deprecated_column");
  }

  /**
   * Example: Adding encryption to an existing column.
   *
   * @throws KeyManagementException if key management operations fail
   */
  public void addEncryptionToExistingColumn() throws KeyManagementException {
    LOGGER.info("Adding encryption to existing column");

    String masterKeyArn = MASTER_KEY_ARN;

    // Validate the master key first
    if (!keyManagementUtility.validateMasterKey(masterKeyArn)) {
      throw new KeyManagementException("Master key is not valid or accessible: " + masterKeyArn);
    }

    // Initialize encryption for the column
    keyManagementUtility.initializeEncryptionForColumn(
        "customers", "phone_number", masterKeyArn, EncryptionAlgorithm.AES_256_GCM);

    LOGGER.info("Added encryption to customers.phone_number");
  }

  /**
   * Example: Creating a new master key to rotate a column to.
   *
   * @return the ARN of the new master key; add it to the allowed master keys before rotating
   * @throws KeyManagementException if key management operations fail
   */
  public String createRotationMasterKey() throws KeyManagementException {
    return keyManagementUtility.createMasterKeyWithPermissions(
        "New Master Key for Enhanced Security");
  }

  /**
   * Example: Rotating a column data key with re-encryption.
   *
   * <p>For routine rotation, prefer enabling automatic rotation on the KMS key; it needs no data
   * changes. Rotate a column's data key only when required. Run this during a maintenance window
   * on a plain JDBC connection or DataSource (without the kmsEncryption plugin): reads through the
   * plugin fail for rows that are not converted yet while the batches run.
   *
   * <p>Application instances that still cache the old key keep writing rows under it until their
   * metadata cache refreshes. Convert those rows later with {@link #repairAfterCacheRefresh(int)},
   * passing the returned old key id.
   *
   * @param newMasterKeyArn the master key orders.credit_card_number moves to, from {@link
   *     #createRotationMasterKey()}; it must be in the allowed master keys of this instance
   * @return the previous key id of users.ssn, needed by the later repair pass
   * @throws KeyManagementException if key management operations fail
   */
  public int performKeyRotation(String newMasterKeyArn) throws KeyManagementException {
    LOGGER.info("Rotating column data keys with re-encryption");

    // Rotate the data key of users.ssn under the same master key. "id" is the primary key column.
    String ssnMasterKeyArn = MASTER_KEY_ARN;
    DataKeyReencryptionResult ssnResult = keyManagementUtility.rotateDataKeyAndReencrypt(
        "users", "ssn", "id", ssnMasterKeyArn,
        KeyManagementUtility.DEFAULT_REENCRYPTION_BATCH_SIZE);
    LOGGER.info(() -> String.format("Rotated key for users.ssn: %s", ssnResult));

    // Rotate with a new master key
    DataKeyReencryptionResult cardResult = keyManagementUtility.rotateDataKeyAndReencrypt(
        "orders", "credit_card_number", "id", newMasterKeyArn,
        KeyManagementUtility.DEFAULT_REENCRYPTION_BATCH_SIZE);
    LOGGER.info(() -> String.format("Rotated key for orders.credit_card_number: %s", cardResult));

    // Add newMasterKeyArn to the application's encryptionAllowedMasterKeyArns, or the plugin will
    // refuse orders.credit_card_number. Keep the old master key listed too until every application
    // instance has refreshed its metadata cache. Keep the old key_storage rows and KMS keys while
    // backups hold data under them.
    return ssnResult.getSourceKeyIds().get(0);
  }

  /**
   * Example: Converting rows that stale application instances wrote under the old key.
   *
   * <p>This belongs in a separate, later job: run it after {@code metadataCacheRefreshIntervalMs}
   * (5 minutes by default) has passed since {@link #performKeyRotation(String)}, or after
   * restarting the applications. Running it right after the rotation misses the rows written in
   * that interval.
   *
   * @param oldKeyId the previous key id of users.ssn, returned by {@link
   *     #performKeyRotation(String)}
   * @throws KeyManagementException if key management operations fail
   */
  public void repairAfterCacheRefresh(int oldKeyId) throws KeyManagementException {
    DataKeyReencryptionResult repairResult = keyManagementUtility.reencryptRemainingRows(
        "users", "ssn", "id", Collections.singletonList(oldKeyId),
        KeyManagementUtility.DEFAULT_REENCRYPTION_BATCH_SIZE);
    LOGGER.info(() -> String.format("Repair pass for users.ssn: %s", repairResult));
  }

  /**
   * Example: Auditing and managing existing keys.
   *
   * @param newMasterKeyArn the master key created for the rotation, validated along with the
   *     existing master key
   * @throws KeyManagementException if key management operations fail
   */
  public void auditExistingKeys(String newMasterKeyArn) throws KeyManagementException {
    LOGGER.info("Auditing existing encryption keys");

    // Find all columns using a specific key, by its key_storage.id
    int keyIdToAudit = 1;
    List<String> columnsUsingKey = keyManagementUtility.getColumnsUsingKey(keyIdToAudit);

    LOGGER.info(
        () ->
            String.format(
                "Key %s is used by %s columns: %s",
                keyIdToAudit, columnsUsingKey.size(), columnsUsingKey));

    // Validate all master keys are still accessible
    String[] masterKeysToValidate = {MASTER_KEY_ARN, newMasterKeyArn};

    for (String masterKeyArn : masterKeysToValidate) {
      boolean isValid = keyManagementUtility.validateMasterKey(masterKeyArn);
      LOGGER.info(
          () ->
              String.format(
                  "Master key %s validation: %s", masterKeyArn, isValid ? "VALID" : "INVALID"));
    }
  }

  /**
   * Example: Removing encryption from a column (for decommissioning).
   *
   * @throws KeyManagementException if key management operations fail
   */
  public void removeEncryptionFromColumn() throws KeyManagementException {
    LOGGER.info("Removing encryption from decommissioned column");

    // Remove encryption configuration (keys remain for data recovery)
    keyManagementUtility.removeEncryptionForColumn("old_table", "deprecated_column");

    LOGGER.info("Removed encryption configuration for old_table.deprecated_column");
  }

  /** Creates the tables the example encrypts columns of, with their HMAC validation triggers. */
  private static void createTables(DataSource dataSource) throws SQLException {
    String[][] tables = {
      {"users", "name VARCHAR(100), email encrypted_data, ssn encrypted_data", "email", "ssn"},
      {"orders", "credit_card_number encrypted_data", "credit_card_number"},
      {"customers", "phone_number encrypted_data", "phone_number"},
      {"old_table", "deprecated_column encrypted_data", "deprecated_column"}
    };
    try (Connection connection = dataSource.getConnection();
        Statement stmt = connection.createStatement()) {
      for (String[] table : tables) {
        stmt.execute(
            "CREATE TABLE IF NOT EXISTS " + table[0]
                + " (id SERIAL PRIMARY KEY, " + table[1] + ")");
        // table[2] onward are the encrypted columns
        for (int i = 2; i < table.length; i++) {
          stmt.execute(
              "CREATE OR REPLACE TRIGGER validate_" + table[i] + "_hmac BEFORE INSERT OR UPDATE ON " + table[0]
                  + " FOR EACH ROW EXECUTE FUNCTION validate_encrypted_data_hmac('" + table[i]
                  + "')");
        }
      }
    }
  }

  /**
   * Creates an EncryptingDataSource that writes and reads the encrypted columns. The plugin reads
   * the encryption metadata when it starts, so create it after the columns are registered.
   */
  private static EncryptingDataSource createEncryptingDataSource(String allowedMasterKeyArns)
      throws SQLException {
    return new EncryptingDataSourceFactory.Builder()
        .jdbcUrl(JDBC_WRAPPER_URL)
        .username(USERNAME)
        .password(PASSWORD)
        .allowedMasterKeyArns(allowedMasterKeyArns)
        .region(KMS_REGION)
        .build();
  }

  /** Writes a row to each registered table through the plugin, which encrypts the values. */
  private static void writeSampleRows(String allowedMasterKeyArns) throws SQLException {
    EncryptingDataSource dataSource = createEncryptingDataSource(allowedMasterKeyArns);
    try (Connection connection = dataSource.getConnection()) {
      insert(connection, "INSERT INTO users (name, email, ssn) VALUES (?, ?, ?)",
          "John Doe", "john.doe@example.com", "123-45-6789");
      insert(connection, "INSERT INTO users (name, email, ssn) VALUES (?, ?, ?)",
          "Jane Smith", "jane.smith@example.com", "987-65-4321");
      insert(connection, "INSERT INTO orders (credit_card_number) VALUES (?)", "4111111111111111");
      insert(connection, "INSERT INTO customers (phone_number) VALUES (?)", "555-0100");
      LOGGER.info("Wrote sample rows through the encrypting DataSource");
    } finally {
      dataSource.close();
    }
  }

  private static void insert(Connection connection, String sql, String... values)
      throws SQLException {
    try (PreparedStatement stmt = connection.prepareStatement(sql)) {
      for (int i = 0; i < values.length; i++) {
        stmt.setString(i + 1, values[i]);
      }
      stmt.executeUpdate();
    }
  }

  /** Reads the rows back through a new plugin instance, which loads the current metadata. */
  private static void readSampleRows(String allowedMasterKeyArns) throws SQLException {
    EncryptingDataSource dataSource = createEncryptingDataSource(allowedMasterKeyArns);
    try (Connection connection = dataSource.getConnection();
        Statement stmt = connection.createStatement()) {
      try (ResultSet rs = stmt.executeQuery("SELECT name, ssn FROM users ORDER BY id")) {
        while (rs.next()) {
          // Log only the end of the decrypted values, not the values themselves
          LOGGER.info(
              String.format(
                  "users: %s, ssn=%s",
                  rs.getString("name"),
                  AwsWrapperEncryptionExample.maskValue(rs.getString("ssn"))));
        }
      }
      try (ResultSet rs = stmt.executeQuery("SELECT credit_card_number FROM orders ORDER BY id")) {
        while (rs.next()) {
          LOGGER.info(
              String.format(
                  "orders: card=%s", AwsWrapperEncryptionExample.maskValue(rs.getString(1))));
        }
      }
    } finally {
      dataSource.close();
    }
  }

  /**
   * Main method demonstrating the complete workflow.
   *
   * @param args Command line arguments
   */
  public static void main(String[] args) {
    try {
      PGSimpleDataSource dataSource = new PGSimpleDataSource();
      dataSource.setUrl(JDBC_URL);
      dataSource.setUser(USERNAME);
      dataSource.setPassword(PASSWORD);
      try (KmsClient kmsClient = KmsClient.builder().region(Region.of(KMS_REGION)).build()) {

        createTables(dataSource);

        String newMasterKeyArn;
        try (KeyManagementExample example =
            new KeyManagementExample(dataSource, kmsClient, MASTER_KEY_ARN)) {
          example.setupNewApplication();
          example.addEncryptionToExistingColumn();
          writeSampleRows(MASTER_KEY_ARN);

          // A column can only be rotated to a master key that is in the allowed master keys, so
          // create the new key first and then use an instance that allows both keys.
          newMasterKeyArn = example.createRotationMasterKey();
        }
        // This created a KMS key, which is billed monthly until it is deleted. When you no longer
        // need the demo data, schedule its deletion (KmsClient.scheduleKeyDeletion, or
        // "aws kms schedule-key-deletion --key-id <arn> --pending-window-in-days 7").
        LOGGER.info("Created KMS master key " + newMasterKeyArn);

        String allowedMasterKeyArns = MASTER_KEY_ARN + "," + newMasterKeyArn;
        try (KeyManagementExample example =
            new KeyManagementExample(dataSource, kmsClient, allowedMasterKeyArns)) {
          int oldSsnKeyId = example.performKeyRotation(newMasterKeyArn);
          // The repair pass is a separate, later invocation: run it after
          // metadataCacheRefreshIntervalMs (or after restarting the applications), not right
          // after the rotation. Here no application instance is running, so nothing is left to
          // repair.
          example.repairAfterCacheRefresh(oldSsnKeyId);
          readSampleRows(allowedMasterKeyArns);
          example.auditExistingKeys(newMasterKeyArn);
          example.removeEncryptionFromColumn();
        }
      }

      LOGGER.info("Key management examples completed successfully");

    } catch (Exception e) {
      LOGGER.severe(() -> String.format("Error running key management examples: %s", e));
    }
  }
}
