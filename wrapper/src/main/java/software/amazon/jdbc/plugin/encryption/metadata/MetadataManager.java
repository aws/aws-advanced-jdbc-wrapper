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

package software.amazon.jdbc.plugin.encryption.metadata;

import java.sql.Connection;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Logger;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.plugin.encryption.EncryptionSql;
import software.amazon.jdbc.plugin.encryption.model.ColumnEncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.ColumnEncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.model.KeyMetadata;
import software.amazon.jdbc.plugin.encryption.model.SchemaName;
import software.amazon.jdbc.targetdriverdialect.PgTargetDriverDialect;
import software.amazon.jdbc.util.Messages;

/**
 * Manages encryption metadata by loading configuration from database tables, providing caching
 * mechanisms, and offering lookup methods for column encryption settings.
 */
public class MetadataManager {

  private static final Logger LOGGER = Logger.getLogger(MetadataManager.class.getName());

  private final @Nullable PluginService pluginService;
  private final @Nullable DataSource dataSource;
  private final @Nullable Connection connection;
  private volatile EncryptionConfig config;
  private final Map<String, ColumnEncryptionConfig> metadataCache;
  private final ReadWriteLock cacheLock;
  private volatile Instant lastRefreshTime;
  private volatile ScheduledExecutorService refreshExecutor;
  // Whether the database is PostgreSQL. Known up front with a PluginService, otherwise read from
  // the first connection used.
  private volatile @Nullable Boolean isPostgreSQL;

  public MetadataManager(PluginService pluginService, EncryptionConfig config) {
    this.pluginService = pluginService;
    this.dataSource = null;
    this.connection = null;
    this.isPostgreSQL = pluginService.getTargetDriverDialect() instanceof PgTargetDriverDialect;
    this.config = config;
    this.metadataCache = new ConcurrentHashMap<>();
    this.cacheLock = new ReentrantReadWriteLock();
    this.lastRefreshTime = Instant.EPOCH;
    this.refreshExecutor = createRefreshExecutor();
  }

  public MetadataManager(DataSource dataSource, EncryptionConfig config) {
    this.pluginService = null;
    this.dataSource = dataSource;
    this.connection = null;
    this.config = config;
    this.metadataCache = new ConcurrentHashMap<>();
    this.cacheLock = new ReentrantReadWriteLock();
    this.lastRefreshTime = Instant.EPOCH;
    this.refreshExecutor = createRefreshExecutor();
  }

  public MetadataManager(Connection connection, EncryptionConfig config) {
    this.pluginService = null;
    this.dataSource = null;
    this.connection = connection;
    this.config = config;
    this.metadataCache = new ConcurrentHashMap<>();
    this.cacheLock = new ReentrantReadWriteLock();
    this.lastRefreshTime = Instant.EPOCH;
    this.refreshExecutor = createRefreshExecutor();
  }

  private Connection getConnection() throws SQLException {
    if (connection != null) {
      return connection;
    }
    if (dataSource != null) {
      return dataSource.getConnection();
    }
    if (pluginService != null) {
      final Connection conn = pluginService.forceConnect(
          pluginService.getCurrentHostSpec(), pluginService.getProperties());
      // The connection is the plugin's own and is closed after use, so its search_path can be pinned.
      if (Boolean.TRUE.equals(isPostgreSQL)) {
        EncryptionSql.pinPgSearchPathOrClose(conn);
      }
      return conn;
    }
    throw new SQLException(Messages.get("MetadataManager.noConnectionAvailable"));
  }

  /** The equality operator for SQL run on the given connection. */
  private String eq(Connection conn) throws SQLException {
    @Nullable Boolean pg = isPostgreSQL;
    if (pg == null) {
      pg = EncryptionSql.isPostgreSQL(conn);
      isPostgreSQL = pg;
    }
    return EncryptionSql.equalsOperator(pg);
  }

  private void closeConnection(final @Nullable Connection conn) throws SQLException {
    if ((dataSource != null || pluginService != null) && conn != null) {
      conn.close();
    }
    // Don't close if using provided connection
  }

  /**
   * The columns {@link #buildColumnConfigFromResultSet} reads, joined from encryption_metadata and
   * key_storage. The cached load and the direct lookup both start from this, so they always return
   * the same column configuration.
   */
  private String getColumnConfigSelectSql(String eq) {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT em.table_name, em.column_name, em.encryption_algorithm, em.key_id, "
        + "       em.created_at, em.updated_at, "
        + "       ks.name, ks.master_key_arn, ks.encrypted_data_key, ks.hmac_key, ks.key_spec, "
        + "       ks.created_at as key_created_at, ks.last_used_at "
        + "FROM "
        + schema + ".encryption_metadata em "
        + "JOIN "
        + schema + ".key_storage ks ON em.key_id " + eq + " ks.id ";
  }

  private String getLoadEncryptionMetadataSql(String eq) {
    return getColumnConfigSelectSql(eq) + "ORDER BY em.table_name, em.column_name";
  }

  private String getCheckColumnEncryptedSql(String eq) {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT 1 FROM " + schema + ".encryption_metadata WHERE table_name " + eq + " ? AND column_name "
        + eq + " ?";
  }

  private String getCheckTableEncryptedSql(String eq) {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT 1 FROM " + schema + ".encryption_metadata WHERE table_name " + eq + " ?";
  }

  private String getEncryptedTableNamesSql() {
    SchemaName schema = config.getEncryptionMetadataSchema();
    return "SELECT DISTINCT table_name FROM " + schema + ".encryption_metadata";
  }

  private String getColumnConfigSql(String eq) {
    return getColumnConfigSelectSql(eq)
        + "WHERE em.table_name " + eq + " ? AND em.column_name " + eq + " ?";
  }

  /**
   * Loads encryption metadata from database tables and returns a map of column configurations.
   *
   * @return Map of column identifiers to ColumnEncryptionConfig objects
   * @throws MetadataException if database operations fail
   */
  public Map<String, ColumnEncryptionConfig> loadEncryptionMetadata() throws MetadataException {
    LOGGER.finest(() -> Messages.get("MetadataManager.loadingMetadata"));

    Map<String, ColumnEncryptionConfig> metadata = new ConcurrentHashMap<>();

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getLoadEncryptionMetadataSql(eq(conn)));
          ResultSet rs = stmt.executeQuery()) {

        while (rs.next()) {
          ColumnEncryptionConfig columnConfig = buildColumnConfigFromResultSet(rs);
          String columnIdentifier = columnConfig.getColumnIdentifier();
          metadata.put(columnIdentifier, columnConfig);

          LOGGER.finest(() -> Messages.get("MetadataManager.loadedColumnConfig", new Object[]{columnIdentifier}));
        }

        LOGGER.info(() -> Messages.get("MetadataManager.loadedConfigs", new Object[]{metadata.size()}));
      }

    } catch (SQLException e) {
      String errorMsg = "Failed to load encryption metadata from database";
      LOGGER.severe(() -> errorMsg + e.getMessage());
      throw new MetadataException(errorMsg, e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("MetadataManager.closeConnectionFailed", new Object[]{e.getMessage()}));
      }
    }

    return metadata;
  }

  /**
   * Queries key_storage for every distinct master key ARN recorded there. Used as a fallback
   * when {@code encryptionAllowedMasterKeyArns} is not configured: the existing keys become
   * the allow-list.
   *
   * @return the set of distinct non-null master key ARN strings, never null, possibly empty
   * @throws MetadataException if the query fails
   */
  public Set<String> fetchAllMasterKeyArns() throws MetadataException {
    SchemaName schema = config.getEncryptionMetadataSchema();
    Set<String> arns = new HashSet<>();
    Connection conn = null;
    try {
      conn = getConnection();
      final String sql = "SELECT DISTINCT master_key_arn FROM " + schema + ".key_storage"
          + " WHERE master_key_arn IS NOT NULL";
      try (PreparedStatement stmt = conn.prepareStatement(sql);
          ResultSet rs = stmt.executeQuery()) {
        while (rs.next()) {
          final String arn = rs.getString(1);
          if (arn != null && !arn.trim().isEmpty()) {
            arns.add(arn.trim());
          }
        }
      }
    } catch (SQLException e) {
      throw new MetadataException(Messages.get("MetadataManager.fetchMasterKeyArnsFailed"), e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("MetadataManager.closeConnectionFailed",
            new Object[]{e.getMessage()}));
      }
    }
    return arns;
  }

  /**
   * Refreshes the metadata cache by reloading from the database. This method is thread-safe and can
   * be called without application restart.
   *
   * @throws MetadataException if refresh operation fails
   */
  public void refreshMetadata() throws MetadataException {
    LOGGER.info(Messages.get("MetadataManager.refreshingCache"));

    cacheLock.writeLock().lock();
    try {
      Map<String, ColumnEncryptionConfig> newMetadata = loadEncryptionMetadata();

      // Clear existing cache and populate with new data
      metadataCache.clear();
      metadataCache.putAll(newMetadata);
      lastRefreshTime = Instant.now();

      LOGGER.info(() -> Messages.get("MetadataManager.cacheRefreshed", new Object[]{metadataCache.size()}));

    } finally {
      cacheLock.writeLock().unlock();
    }
  }

  /**
   * Checks if a specific column is configured for encryption. Uses cache if available and valid,
   * otherwise queries database directly.
   *
   * @param tableName the table name
   * @param columnName the column name
   * @return true if column is encrypted, false otherwise
   * @throws MetadataException if database operations fail
   */
  public boolean isColumnEncrypted(String tableName, String columnName) throws MetadataException {
    if (tableName == null || columnName == null) {
      return false;
    }

    String columnIdentifier = tableName + "." + columnName;

    // Try cache first if caching is enabled
    if (config.isCacheEnabled() && isCacheValid()) {
      cacheLock.readLock().lock();
      try {
        boolean result = metadataCache.containsKey(columnIdentifier);
        LOGGER.finest(() -> Messages.get("MetadataManager.cacheLookup", new Object[]{columnIdentifier, result}));
        return result;
      } finally {
        cacheLock.readLock().unlock();
      }
    }

    // Fallback to database query
    return isColumnEncryptedFromDatabase(tableName, columnName);
  }

  /**
   * Checks if a table has at least one column configured for encryption. Uses cache if available
   * and valid, otherwise queries database directly.
   *
   * @param tableName the table name
   * @return true if the table has encrypted columns, false otherwise
   * @throws MetadataException if database operations fail
   */
  public boolean hasEncryptedColumns(final @Nullable String tableName) throws MetadataException {
    if (tableName == null) {
      return false;
    }

    if (config.isCacheEnabled() && isCacheValid()) {
      final String prefix = tableName + ".";
      cacheLock.readLock().lock();
      try {
        for (String columnIdentifier : metadataCache.keySet()) {
          if (columnIdentifier.startsWith(prefix)) {
            return true;
          }
        }
        return false;
      } finally {
        cacheLock.readLock().unlock();
      }
    }

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getCheckTableEncryptedSql(eq(conn)))) {
        stmt.setString(1, tableName);
        try (ResultSet rs = stmt.executeQuery()) {
          return rs.next();
        }
      }
    } catch (SQLException e) {
      final String errorMsg =
          Messages.get("MetadataManager.checkTableEncryptedFailed", new Object[] {tableName});
      LOGGER.severe(() -> errorMsg);
      throw new MetadataException(errorMsg, e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get(
            "MetadataManager.closeConnectionFailed", new Object[] {e.getMessage()}));
      }
    }
  }

  /**
   * Returns the names of all tables that have at least one column configured for encryption. Uses
   * cache if available and valid, otherwise queries database directly.
   *
   * @return table names as stored in the encryption metadata
   * @throws MetadataException if database operations fail
   */
  public Set<String> getEncryptedTableNames() throws MetadataException {
    final Set<String> tableNames = new HashSet<>();

    if (config.isCacheEnabled() && isCacheValid()) {
      cacheLock.readLock().lock();
      try {
        for (ColumnEncryptionConfig columnConfig : metadataCache.values()) {
          tableNames.add(columnConfig.getTableName());
        }
        return tableNames;
      } finally {
        cacheLock.readLock().unlock();
      }
    }

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getEncryptedTableNamesSql());
          ResultSet rs = stmt.executeQuery()) {
        while (rs.next()) {
          final @Nullable String tableName = rs.getString("table_name");
          if (tableName != null) {
            tableNames.add(tableName);
          }
        }
        return tableNames;
      }
    } catch (SQLException e) {
      final String errorMsg = Messages.get("MetadataManager.loadEncryptedTableNamesFailed");
      LOGGER.severe(() -> errorMsg);
      throw new MetadataException(errorMsg, e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get(
            "MetadataManager.closeConnectionFailed", new Object[] {e.getMessage()}));
      }
    }
  }

  /**
   * Retrieves the encryption configuration for a specific column. Uses cache if available and
   * valid, otherwise queries database directly.
   *
   * @param tableName the table name
   * @param columnName the column name
   * @return ColumnEncryptionConfig if found, null otherwise
   * @throws MetadataException if database operations fail
   */
  public @Nullable ColumnEncryptionConfig getColumnConfig(String tableName, String columnName)
      throws MetadataException {
    if (tableName == null || columnName == null) {
      return null;
    }

    String columnIdentifier = tableName + "." + columnName;

    // Try cache first if caching is enabled
    if (config.isCacheEnabled() && isCacheValid()) {
      cacheLock.readLock().lock();
      try {
        ColumnEncryptionConfig result = metadataCache.get(columnIdentifier);
        LOGGER.finest(() -> Messages.get(
            "MetadataManager.cacheConfigLookup",
            new Object[]{columnIdentifier, result != null ? "found" : "not found"}));
        return result;
      } finally {
        cacheLock.readLock().unlock();
      }
    }

    // Fallback to database query
    return getColumnConfigFromDatabase(tableName, columnName);
  }

  /**
   * Initializes the metadata cache by loading all configurations from database. Should be called
   * during plugin initialization.
   *
   * @throws MetadataException if initialization fails
   */
  public void initialize() throws MetadataException {
    LOGGER.info(Messages.get("MetadataManager.initializing"));

    if (config.isCacheEnabled()) {
      refreshMetadata();
    }

    // Start automatic refresh if configured
    startAutomaticRefresh();

    LOGGER.info(Messages.get("MetadataManager.initialized"));
  }

  /**
   * Updates the configuration and adjusts refresh behavior accordingly.
   *
   * @param newConfig New encryption configuration
   */
  public void updateConfig(EncryptionConfig newConfig) {
    EncryptionConfig oldConfig = this.config;
    this.config = newConfig;

    // Restart automatic refresh if interval changed
    if (!oldConfig.getMetadataRefreshInterval().equals(newConfig.getMetadataRefreshInterval())) {
      stopAutomaticRefresh();
      startAutomaticRefresh();
    }

    LOGGER.info(Messages.get("MetadataManager.configUpdated"));
  }

  /** Shuts down the metadata manager and cleans up resources. */
  public void shutdown() {
    LOGGER.info(Messages.get("MetadataManager.shuttingDown"));

    stopAutomaticRefresh();

    // Clear cache
    cacheLock.writeLock().lock();
    try {
      metadataCache.clear();
    } finally {
      cacheLock.writeLock().unlock();
    }

    LOGGER.info(Messages.get("MetadataManager.shutdownCompleted"));
  }

  /**
   * Returns the timestamp of the last cache refresh.
   *
   * @return Instant of last refresh, or Instant.EPOCH if never refreshed
   */
  public Instant getLastRefreshTime() {
    return lastRefreshTime;
  }

  /**
   * Returns the current size of the metadata cache.
   *
   * @return number of cached configurations
   */
  public int getCacheSize() {
    cacheLock.readLock().lock();
    try {
      return metadataCache.size();
    } finally {
      cacheLock.readLock().unlock();
    }
  }

  /**
   * Checks if the cache is valid based on expiration time.
   *
   * @return true if cache is valid, false if expired or never initialized
   */
  private boolean isCacheValid() {
    if (lastRefreshTime.equals(Instant.EPOCH)) {
      return false;
    }

    Instant expirationTime = lastRefreshTime.plusSeconds(config.getCacheExpirationMinutes() * 60L);
    return Instant.now().isBefore(expirationTime);
  }

  /** Queries database directly to check if column is encrypted. */
  private boolean isColumnEncryptedFromDatabase(String tableName, String columnName)
      throws MetadataException {
    LOGGER.finest(() -> Messages.get("MetadataManager.checkingColumnFromDb", new Object[]{tableName, columnName}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getCheckColumnEncryptedSql(eq(conn)))) {

        stmt.setString(1, tableName);
        stmt.setString(2, columnName);

        try (ResultSet rs = stmt.executeQuery()) {
          boolean result = rs.next();
          LOGGER.finest(() -> Messages.get(
              "MetadataManager.dbLookupResult", new Object[]{tableName, columnName, result}));
          return result;
        }
      }

    } catch (SQLException e) {
      String errorMsg =
          String.format(
              "Failed to check encryption status for column %s.%s", tableName, columnName);
      LOGGER.severe(() -> errorMsg + e);
      throw new MetadataException(errorMsg, e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("MetadataManager.closeConnectionFailed2", new Object[]{e.getMessage()}));
      }
    }
  }

  /** Queries database directly to get column configuration. */
  private @Nullable ColumnEncryptionConfig getColumnConfigFromDatabase(
      String tableName, String columnName)
      throws MetadataException {
    LOGGER.finest(() -> Messages.get("MetadataManager.loadingColumnConfig", new Object[]{tableName, columnName}));

    Connection conn = null;
    try {
      conn = getConnection();
      try (PreparedStatement stmt = conn.prepareStatement(getColumnConfigSql(eq(conn)))) {

        stmt.setString(1, tableName);
        stmt.setString(2, columnName);

        try (ResultSet rs = stmt.executeQuery()) {
          if (rs.next()) {
            ColumnEncryptionConfig result = buildColumnConfigFromResultSet(rs);
            LOGGER.finest(() -> Messages.get("MetadataManager.dbConfigFound", new Object[]{tableName, columnName}));
            return result;
          } else {
            LOGGER.finest(() -> Messages.get("MetadataManager.dbConfigNotFound", new Object[]{tableName, columnName}));
            return null;
          }
        }
      }

    } catch (SQLException e) {
      String errorMsg =
          String.format("Failed to load encryption config for column %s.%s", tableName, columnName);
      LOGGER.severe(() -> errorMsg + " " + e.getMessage());
      throw new MetadataException(errorMsg, e);
    } finally {
      try {
        closeConnection(conn);
      } catch (SQLException e) {
        LOGGER.warning(() -> Messages.get("MetadataManager.closeConnectionFailed3", new Object[]{e.getMessage()}));
      }
    }
  }

  /** Builds a ColumnEncryptionConfig from a ResultSet row. */
  private ColumnEncryptionConfig buildColumnConfigFromResultSet(ResultSet rs) throws SQLException {
    // Build KeyMetadata
    KeyMetadata keyMetadata =
        KeyMetadata.builder()
            .keyId(rs.getInt("key_id"))
            .keyName(rs.getString("name"))
            .masterKeyArn(rs.getString("master_key_arn"))
            .encryptedDataKey(rs.getString("encrypted_data_key"))
            .hmacKey(rs.getBytes("hmac_key"))
            .keySpec(rs.getString("key_spec"))
            .createdAt(convertTimestampToInstant(rs.getTimestamp("key_created_at")))
            .lastUsedAt(convertTimestampToInstant(rs.getTimestamp("last_used_at")))
            .build();

    // Build ColumnEncryptionConfig
    return ColumnEncryptionConfig.builder()
        .tableName(rs.getString("table_name"))
        .columnName(rs.getString("column_name"))
        .algorithm(rs.getString("encryption_algorithm"))
        .keyId(rs.getInt("key_id"))
        .keyMetadata(keyMetadata)
        .createdAt(convertTimestampToInstant(rs.getTimestamp("created_at")))
        .updatedAt(convertTimestampToInstant(rs.getTimestamp("updated_at")))
        .build();
  }

  /** Converts SQL Timestamp to Instant, handling null values. */
  private Instant convertTimestampToInstant(final @Nullable Timestamp timestamp) {
    return timestamp != null ? timestamp.toInstant() : Instant.now();
  }

  /** Creates a new refresh executor. Static so it can safely be called from constructors. */
  private static ScheduledExecutorService createRefreshExecutor() {
    return Executors.newSingleThreadScheduledExecutor(
        r -> {
          Thread t = new Thread(r, "MetadataManager-Refresh");
          t.setDaemon(true);
          return t;
        });
  }

  /** Stops automatic metadata refresh. */
  private void stopAutomaticRefresh() {
    if (refreshExecutor != null && !refreshExecutor.isShutdown()) {
      LOGGER.finest(() -> Messages.get("MetadataManager.stoppingRefresh"));
      refreshExecutor.shutdown();
      try {
        if (!refreshExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
          refreshExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        refreshExecutor.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Starts automatic metadata refresh based on configuration. */
  private void startAutomaticRefresh() {
    Duration refreshInterval = config.getMetadataRefreshInterval();

    if (refreshInterval.isZero() || refreshInterval.isNegative()) {
      LOGGER.info(() -> Messages.get("MetadataManager.refreshDisabled", new Object[]{refreshInterval}));
      return;
    }

    // Create new executor if current one is shut down
    if (refreshExecutor == null || refreshExecutor.isShutdown()) {
      refreshExecutor = createRefreshExecutor();
    }

    long intervalMs = refreshInterval.toMillis();
    refreshExecutor.scheduleAtFixedRate(
        () -> {
          try {
            LOGGER.finest(() -> Messages.get("MetadataManager.performingRefresh"));
            refreshMetadata();
          } catch (Exception e) {
            LOGGER.warning(() -> Messages.get("MetadataManager.refreshFailed", new Object[]{e.getMessage()}));
          }
        },
        intervalMs,
        intervalMs,
        TimeUnit.MILLISECONDS);

    LOGGER.info(() -> Messages.get("MetadataManager.refreshStarted", new Object[]{intervalMs}));
  }
}
