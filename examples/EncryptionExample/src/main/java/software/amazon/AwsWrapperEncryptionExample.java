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
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.logging.Logger;
import javax.sql.DataSource;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.jdbc.plugin.encryption.factory.EncryptingDataSourceFactory;
import software.amazon.jdbc.plugin.encryption.key.KeyManagementException;
import software.amazon.jdbc.plugin.encryption.key.KeyManagementUtility;
import software.amazon.jdbc.plugin.encryption.key.KeyManager;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataManager;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.wrapper.EncryptingDataSource;

/**
 * Example demonstrating how to use the encryption functionality with AWS Advanced JDBC Wrapper.
 * This example shows different ways to configure and use encrypted database connections.
 */
public class AwsWrapperEncryptionExample {

  private static final Logger LOGGER =
      Logger.getLogger(AwsWrapperEncryptionExample.class.getName());

  // Replace these placeholders with your own values.
  private static final String JDBC_URL = "jdbc:aws-wrapper:postgresql://localhost:5432/mydb";
  private static final String USERNAME = "myuser";
  private static final String PASSWORD = "mypassword";
  private static final String KMS_REGION = "us-east-1";
  private static final String MASTER_KEY_ARN =
      "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012";

  public static void main(String[] args) {
    try {
      // Create the test table and register its encrypted columns. Without this the plugin has no
      // encrypted columns to work with and the values are stored as plain text.
      prepareEncryptedTable();

      // Example 1: Using builder pattern
      demonstrateBuilderPattern();

      // Example 2: Using factory with properties
      demonstrateFactoryWithProperties();

      // Example 3: Using existing DataSource
      demonstrateWrappingExistingDataSource();

    } catch (Exception e) {
      LOGGER.severe(() -> String.format("Example execution failed: %s", e));
    }
  }


  /**
   * Creates test_users with encrypted ssn and email columns, adds the HMAC validation triggers,
   * and registers the columns with a data key under the KMS master key. Safe to run again.
   */
  static void prepareEncryptedTable() throws SQLException {
    LOGGER.info("=== Preparing encrypted table ===");

    try (Connection connection =
            DriverManager.getConnection(
                JDBC_URL, USERNAME, PASSWORD);
        Statement stmt = connection.createStatement()) {

      stmt.execute(
          "CREATE TABLE IF NOT EXISTS test_users ("
              + "id SERIAL PRIMARY KEY, "
              + "name VARCHAR(100) NOT NULL, "
              + "email encrypted_data, "
              + "ssn encrypted_data, "
              + "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
              + ")");
      for (String column : new String[] {"email", "ssn"}) {
        // CREATE OR REPLACE TRIGGER (PostgreSQL 14+) swaps the trigger atomically, so the HMAC
        // check is never missing while the example runs on a database that is in use.
        stmt.execute(
            "CREATE OR REPLACE TRIGGER validate_" + column + "_hmac BEFORE INSERT OR UPDATE ON test_users "
                + "FOR EACH ROW EXECUTE FUNCTION validate_encrypted_data_hmac('" + column + "')");
      }

      EncryptionConfig config =
          EncryptionConfig.builder()
              .kmsRegion(KMS_REGION)
              .allowedMasterKeyArns(MASTER_KEY_ARN)
              .build();
      try (KmsClient kmsClient =
          KmsClient.builder().region(Region.of(KMS_REGION)).build()) {
        KeyManager keyManager = new KeyManager(kmsClient, connection, true, config);
        MetadataManager metadataManager = new MetadataManager(connection, config);
        KeyManagementUtility utility =
            new KeyManagementUtility(keyManager, metadataManager, connection, kmsClient, config);

        for (String column : new String[] {"email", "ssn"}) {
          if (!isColumnRegistered(connection, "test_users", column)) {
            utility.initializeEncryptionForColumn("test_users", column, MASTER_KEY_ARN);
            LOGGER.info(() -> String.format("Registered encryption for test_users.%s", column));
          }
        }
      }
    } catch (KeyManagementException e) {
      throw new SQLException("Could not register the encrypted columns", e);
    }
  }

  private static boolean isColumnRegistered(Connection connection, String table, String column)
      throws SQLException {
    try (PreparedStatement stmt =
        connection.prepareStatement(
            "SELECT 1 FROM encrypt.encryption_metadata WHERE table_name = ? AND column_name = ?")) {
      stmt.setString(1, table);
      stmt.setString(2, column);
      try (ResultSet rs = stmt.executeQuery()) {
        return rs.next();
      }
    }
  }

  /** Demonstrates using the builder pattern to create an encrypted DataSource. */
  private static void demonstrateBuilderPattern() throws SQLException {
    LOGGER.info("=== Builder Pattern Example ===");

    EncryptingDataSource dataSource =
        new EncryptingDataSourceFactory.Builder()
            .jdbcUrl(JDBC_URL)
            .username(USERNAME)
            .password(PASSWORD)
            .allowedMasterKeyArns(MASTER_KEY_ARN)
            .region(KMS_REGION)
            .cacheEnabled(true)
            .cacheExpirationMinutes(30)
            .cacheMaxSize(1000)
            .build();

    // Use the DataSource
    performDatabaseOperations(dataSource, "Builder Pattern");

    // Clean up
    dataSource.close();
  }

  /** Demonstrates using the factory with explicit properties. */
  private static void demonstrateFactoryWithProperties() throws SQLException {
    LOGGER.info("=== Factory with Properties Example ===");

    Properties encryptionProperties = new Properties();

    // KMS configuration
    encryptionProperties.setProperty(EncryptionConfig.KMS_REGION.name, KMS_REGION);
    // The KMS master keys the plugin may use, as stored in key_storage.master_key_arn
    encryptionProperties.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, MASTER_KEY_ARN);

    // Cache configuration
    encryptionProperties.setProperty(EncryptionConfig.METADATA_CACHE_ENABLED.name, "true");
    encryptionProperties.setProperty(EncryptionConfig.METADATA_CACHE_EXPIRATION_MINUTES.name, "30");
    encryptionProperties.setProperty(EncryptionConfig.DATA_KEY_CACHE_MAX_SIZE.name, "1000");

    // Retry configuration
    encryptionProperties.setProperty(EncryptionConfig.KEY_MANAGEMENT_MAX_RETRIES.name, "3");
    encryptionProperties.setProperty(EncryptionConfig.KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS.name, "100");

    // AWS Wrapper configuration (optional)
    // Note: wrapperPlugins defaults to sqlParser,kmsEncryption when it is not set here
    encryptionProperties.setProperty("wrapperLogUnclosedConnections", "true");
    encryptionProperties.setProperty("wrapperLoggerLevel", "INFO");

    EncryptingDataSource dataSource =
        EncryptingDataSourceFactory.createWithAwsWrapper(
            JDBC_URL, USERNAME, PASSWORD, encryptionProperties);

    // Use the DataSource
    performDatabaseOperations(dataSource, "Factory with Properties");

    // Clean up
    dataSource.close();
  }

  /** Demonstrates wrapping an existing DataSource with encryption. */
  private static void demonstrateWrappingExistingDataSource() throws SQLException {
    LOGGER.info("=== Wrapping Existing DataSource Example ===");

    // Create an existing DataSource (this could be from a connection pool, etc.)
    DataSource existingDataSource = createExistingDataSource();

    // Wrap it with encryption
    EncryptingDataSource encryptingDataSource =
        EncryptingDataSourceFactory.createWithDefaults(
            existingDataSource, MASTER_KEY_ARN, KMS_REGION);

    // Use the encrypted DataSource
    performDatabaseOperations(encryptingDataSource, "Wrapped Existing DataSource");

    // Clean up
    encryptingDataSource.close();
  }

  /** Performs sample database operations to demonstrate encryption/decryption. */
  private static void performDatabaseOperations(DataSource dataSource, String exampleName) {
    LOGGER.info(() -> String.format("Performing database operations for: %s", exampleName));

    try (Connection connection = dataSource.getConnection()) {

      // Insert encrypted data
      insertTestData(connection);

      // Query and decrypt data
      queryTestData(connection);

      LOGGER.info(
          () -> String.format("Database operations completed successfully for: %s", exampleName));

    } catch (SQLException e) {
      LOGGER.severe(
          () -> String.format("Database operations failed for %s: %s", exampleName, e));
    }
  }

  /** Inserts test data that will be automatically encrypted for configured columns. */
  private static void insertTestData(Connection connection) throws SQLException {
    String insertSql = "INSERT INTO test_users (name, email, ssn) VALUES (?, ?, ?)";

    try (PreparedStatement stmt = connection.prepareStatement(insertSql)) {
      // Insert first user
      stmt.setString(1, "John Doe");
      stmt.setString(2, "john.doe@example.com"); // Will be encrypted if configured
      stmt.setString(3, "123-45-6789"); // Will be encrypted if configured
      stmt.executeUpdate();

      // Insert second user
      stmt.setString(1, "Jane Smith");
      stmt.setString(2, "jane.smith@example.com"); // Will be encrypted if configured
      stmt.setString(3, "987-65-4321"); // Will be encrypted if configured
      stmt.executeUpdate();

      LOGGER.info("Inserted test data with automatic encryption");
    }
  }

  /** Queries test data that will be automatically decrypted for configured columns. */
  private static void queryTestData(Connection connection) throws SQLException {
    String selectSql = "SELECT id, name, email, ssn FROM test_users ORDER BY id";

    try (PreparedStatement stmt = connection.prepareStatement(selectSql);
        ResultSet rs = stmt.executeQuery()) {

      LOGGER.info("Querying test data with automatic decryption:");

      while (rs.next()) {
        int id = rs.getInt("id");
        String name = rs.getString("name");
        String email = rs.getString("email"); // Will be decrypted if configured
        String ssn = rs.getString("ssn"); // Will be decrypted if configured

        // Log only the end of the decrypted values, not the values themselves
        LOGGER.info(
            () ->
                String.format(
                    "User %s: Name=%s, Email=%s, SSN=%s",
                    id, name, maskValue(email), maskValue(ssn)));
      }
    }
  }

  /**
   * Masks a decrypted value for logging, keeping only its last four characters. Do not log
   * decrypted sensitive values in a real application.
   */
  static String maskValue(String value) {
    if (value == null || value.length() <= 4) {
      return "****";
    }
    return "****" + value.substring(value.length() - 4);
  }

  /**
   * Creates a sample existing DataSource for demonstration. In a real application, this might come
   * from a connection pool or dependency injection.
   */
  private static DataSource createExistingDataSource() {
    // This is a simplified example - in practice you might use HikariCP, etc.
    return new DataSource() {
      @Override
      public Connection getConnection() throws SQLException {
        return connect(USERNAME, PASSWORD);
      }

      @Override
      public Connection getConnection(String username, String password) throws SQLException {
        return connect(username, password);
      }

      // The encryption happens in the wrapper's kmsEncryption plugin, so the existing DataSource
      // must connect through the wrapper with the plugin and its configuration.
      private Connection connect(String username, String password) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", username);
        props.setProperty("password", password);
        props.setProperty("wrapperPlugins", "sqlParser,kmsEncryption");
        props.setProperty(EncryptionConfig.KMS_REGION.name, KMS_REGION);
        props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, MASTER_KEY_ARN);
        return DriverManager.getConnection(JDBC_URL, props);
      }

      // Other DataSource methods with default implementations
      @Override
      public java.io.PrintWriter getLogWriter() throws SQLException {
        return null;
      }

      @Override
      public void setLogWriter(java.io.PrintWriter out) throws SQLException {
        // No-op
      }

      @Override
      public void setLoginTimeout(int seconds) throws SQLException {
        // No-op
      }

      @Override
      public int getLoginTimeout() throws SQLException {
        return 0;
      }

      @Override
      public java.util.logging.Logger getParentLogger() {
        return java.util.logging.Logger.getLogger("javax.sql.DataSource");
      }

      @Override
      public <T> T unwrap(Class<T> iface) throws SQLException {
        throw new SQLException("Cannot unwrap to " + iface.getName());
      }

      @Override
      public boolean isWrapperFor(Class<?> iface) throws SQLException {
        return false;
      }
    };
  }
}
