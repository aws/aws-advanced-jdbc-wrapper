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

package software.amazon.jdbc.plugin.encryption;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.plugin.encryption.key.KeyManager;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataException;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataManager;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;

public class KmsEncryptionUtilityTest {

  private final KmsEncryptionUtility utility = new KmsEncryptionUtility(mock(PluginService.class));

  @AfterEach
  void tearDown() {
    utility.cleanup();
  }

  @Test
  void initialize_succeedsWithoutAnAllowList_andFirstConnectionAlsoSucceeds() throws Exception {
    // When ALLOWED_MASTER_KEY_ARNS is not set, the plugin accepts any key. initialize()
    // and the first connection both succeed.
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility noList = new KmsEncryptionUtility(pluginService);
    try (MockedConstruction<MetadataManager> ignored1 = mockConstruction(MetadataManager.class);
        MockedConstruction<KeyManager> ignored2 = mockConstruction(KeyManager.class)) {
      assertDoesNotThrow(() -> noList.initialize(props()));
      assertDoesNotThrow(() -> noList.ensureInitializedWithConnection(mock(Connection.class)));
    } finally {
      noList.cleanup();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", " , "})
  void initialize_succeedsWithABlankAllowList_andFirstConnectionAlsoSucceeds(String allowList) throws Exception {
    // A blank allow-list is treated as "not set": the plugin accepts any key.
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility noList = new KmsEncryptionUtility(pluginService);
    final Properties props = props();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, allowList);
    try (MockedConstruction<MetadataManager> ignored1 = mockConstruction(MetadataManager.class);
        MockedConstruction<KeyManager> ignored2 = mockConstruction(KeyManager.class)) {
      assertDoesNotThrow(() -> noList.initialize(props));
      assertDoesNotThrow(() -> noList.ensureInitializedWithConnection(mock(Connection.class)));
    } finally {
      noList.cleanup();
    }
  }

  @Test
  void initialize_starts_withAnAllowList() {
    final Properties props = props();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, "arn:aws:kms:us-east-1:111111111111:key/abc");

    assertDoesNotThrow(() -> utility.initialize(props));
  }

  @Test
  void initialize_takesTheRegionFromTheKeyArn_withoutModifyingTheProperties() throws Exception {
    final Properties props = new Properties();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, "arn:aws:kms:eu-west-1:111111111111:key/abc");
    final Properties before = new Properties();
    before.putAll(props);

    utility.initialize(props);

    assertEquals("eu-west-1", utility.getConfig().getKmsRegion());
    assertEquals(before, props);
  }

  @Test
  void initialize_doesNotModifyTheProperties_whenTheRegionIsSet() throws Exception {
    final Properties props = props();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, "alias/payments");
    final Properties before = new Properties();
    before.putAll(props);

    utility.initialize(props);

    assertEquals("us-east-1", utility.getConfig().getKmsRegion());
    assertEquals(before, props);
  }

  @Test
  void initialize_defaultsRegionToUsEast1_whenRegionCannotBeDerivedFromAliasArn() throws Exception {
    // When kms.region is unset and the allow-list contains only aliases (no region in the ARN),
    // the plugin defaults to us-east-1 and logs a warning.
    final Properties props = new Properties();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, "alias/payments");
    final Properties before = new Properties();
    before.putAll(props);

    assertDoesNotThrow(() -> utility.initialize(props));

    assertEquals("us-east-1", utility.getConfig().getKmsRegion());
    assertEquals(before, props);
  }

  @Test
  void ensureInitializedWithConnection_retriesAFailedMetadataLoad_afterTheBackoff() throws Exception {
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility retrying = new KmsEncryptionUtility(pluginService);
    try (MockedConstruction<MetadataManager> metadataManagers = failFirstMetadataLoad();
        MockedConstruction<KeyManager> keyManagers = mockConstruction(KeyManager.class)) {
      retrying.initialize(propsWithRefreshInterval("1"));
      final Connection connection = mock(Connection.class);

      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));
      assertEquals(1, metadataManagers.constructed().size());
      // The manager that failed to load is shut down, so its refresh executor does not leak.
      verify(metadataManagers.constructed().get(0)).shutdown();

      Thread.sleep(20);
      assertDoesNotThrow(() -> retrying.ensureInitializedWithConnection(connection));
      assertEquals(2, metadataManagers.constructed().size());
      assertEquals(metadataManagers.constructed().get(1), retrying.getMetadataManager());
    } finally {
      retrying.cleanup();
    }
  }

  @Test
  void ensureInitializedWithConnection_doesNotRetryAFailedMetadataLoad_withinTheBackoff() throws Exception {
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility retrying = new KmsEncryptionUtility(pluginService);
    try (MockedConstruction<MetadataManager> metadataManagers = failFirstMetadataLoad();
        MockedConstruction<KeyManager> keyManagers = mockConstruction(KeyManager.class)) {
      retrying.initialize(propsWithRefreshInterval("600000"));
      final Connection connection = mock(Connection.class);

      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));
      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));
      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));

      assertEquals(1, metadataManagers.constructed().size());
    } finally {
      retrying.cleanup();
    }
  }

  @Test
  void ensureInitializedWithConnection_usesTheShortBackoff_whenTheBackgroundRefreshIsOff() throws Exception {
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility retrying = new KmsEncryptionUtility(pluginService);
    try (MockedConstruction<MetadataManager> metadataManagers = failFirstMetadataLoad();
        MockedConstruction<KeyManager> keyManagers = mockConstruction(KeyManager.class)) {
      // A refresh interval of 0 turns the background refresh off; it must not turn the backoff off
      retrying.initialize(propsWithRefreshInterval("0"));
      final Connection connection = mock(Connection.class);

      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));
      assertThrows(SQLException.class, () -> retrying.ensureInitializedWithConnection(connection));

      assertEquals(1, metadataManagers.constructed().size());
    } finally {
      retrying.cleanup();
    }
  }

  @Test
  void ensureInitializedWithConnection_doesNotInitializeAgain_afterASuccessfulLoad() throws Exception {
    final PluginService pluginService = mock(PluginService.class);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility initialized = new KmsEncryptionUtility(pluginService);
    try (MockedConstruction<MetadataManager> metadataManagers = mockConstruction(MetadataManager.class);
        MockedConstruction<KeyManager> keyManagers = mockConstruction(KeyManager.class)) {
      initialized.initialize(propsWithRefreshInterval("1"));
      final Connection connection = mock(Connection.class);

      initialized.ensureInitializedWithConnection(connection);
      initialized.ensureInitializedWithConnection(connection);
      initialized.ensureInitializedWithConnection(connection);

      assertEquals(1, metadataManagers.constructed().size());
    } finally {
      initialized.cleanup();
    }
  }

  /** Makes the metadata load of the first MetadataManager that is created fail. */
  private static MockedConstruction<MetadataManager> failFirstMetadataLoad() {
    return mockConstruction(
        MetadataManager.class,
        (manager, context) -> {
          if (context.getCount() == 1) {
            doThrow(MetadataException.refreshFailed("metadata tables missing", null)).when(manager).initialize();
          }
        });
  }

  private static Properties propsWithRefreshInterval(final String refreshIntervalMs) {
    final Properties props = props();
    props.setProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name, "arn:aws:kms:us-east-1:111111111111:key/abc");
    props.setProperty(EncryptionConfig.METADATA_CACHE_REFRESH_INTERVAL_MS.name, refreshIntervalMs);
    return props;
  }

  @Test
  void cleanup_shutsDownMetadataManager() throws Exception {
    final PluginService ps = mock(PluginService.class);
    when(ps.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility util = new KmsEncryptionUtility(ps);
    try (MockedConstruction<MetadataManager> mmMock = mockConstruction(MetadataManager.class);
        MockedConstruction<KeyManager> ignored = mockConstruction(KeyManager.class)) {
      util.initialize(props());
      util.ensureInitializedWithConnection(mock(Connection.class));
      final MetadataManager captured = mmMock.constructed().get(0);

      util.cleanup();

      verify(captured).shutdown();
    }
  }

  @Test
  void onConnectionClosed_shutsDownMetadataManager() throws Exception {
    final PluginService ps = mock(PluginService.class);
    when(ps.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    final KmsEncryptionUtility util = new KmsEncryptionUtility(ps);
    final Connection conn = mock(Connection.class);
    try (MockedConstruction<MetadataManager> mmMock = mockConstruction(MetadataManager.class);
        MockedConstruction<KeyManager> ignored = mockConstruction(KeyManager.class)) {
      util.initialize(props());
      util.ensureInitializedWithConnection(conn);
      final MetadataManager captured = mmMock.constructed().get(0);

      util.onConnectionClosed(conn);

      verify(captured).shutdown();
    }
  }

  private static Properties props() {
    final Properties props = new Properties();
    props.setProperty(EncryptionConfig.KMS_REGION.name, "us-east-1");
    return props;
  }
}
