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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.ds.AwsWrapperDataSource;
import software.amazon.jdbc.plugin.encryption.model.EncryptionConfig;
import software.amazon.jdbc.plugin.encryption.wrapper.EncryptingDataSource;

public class EncryptingDataSourceFactoryTest {

  private static final String ARN = "arn:aws:kms:us-east-1:111111111111:key/abc";

  @Test
  void build_succeedsWithoutAnAllowList() throws Exception {
    // When no allow-list is set the plugin accepts any key; build() succeeds.
    final EncryptingDataSource dataSource = builder().build();
    dataSource.close();
  }

  @Test
  void build_starts_withAllowedMasterKeyArns() throws Exception {
    final EncryptingDataSource dataSource = builder().allowedMasterKeyArns(ARN).build();
    dataSource.close();
  }

  @Test
  @SuppressWarnings("deprecation")
  void build_starts_withTheDeprecatedKmsKeyArn() throws Exception {
    final EncryptingDataSource dataSource = builder().kmsKeyArn(ARN).build();
    dataSource.close();
  }

  @Test
  @SuppressWarnings("deprecation")
  void kmsKeyArn_andAllowedMasterKeyArns_nullClearsTheList() throws Exception {
    // allowedMasterKeyArns(null) clears any previously set ARNs; the plugin then accepts any key.
    final EncryptingDataSource dataSource = builder().kmsKeyArn(ARN).allowedMasterKeyArns(null).build();
    assertTrue(dataSource.getEncryptionPlugin().getConfig().getAllowedMasterKeyArns().isEmpty());
    dataSource.close();
  }

  @Test
  void createWithDefaults_usesTheKeyAsTheAllowList() throws Exception {
    final EncryptingDataSource dataSource =
        EncryptingDataSourceFactory.createWithDefaults(mock(DataSource.class), ARN, "us-east-1");
    dataSource.close();
  }

  @Test
  void createWithDefaults_acceptsACommaSeparatedList() throws Exception {
    final EncryptingDataSource dataSource = EncryptingDataSourceFactory.createWithDefaults(
        mock(DataSource.class), ARN + ",arn:aws:kms:us-east-1:111111111111:key/def", "us-east-1");
    assertEquals(2, dataSource.getEncryptionPlugin().getConfig().getAllowedMasterKeyArns().size());
    dataSource.close();
  }

  @Test
  void createWithDefaults_takesTheRegionFromTheKeyArn_whenItIsNull() throws Exception {
    final EncryptingDataSource dataSource = EncryptingDataSourceFactory.createWithDefaults(
        mock(DataSource.class), "arn:aws:kms:ap-southeast-2:111111111111:key/abc", null);
    assertEquals("ap-southeast-2", dataSource.getEncryptionPlugin().getConfig().getKmsRegion());
    dataSource.close();
  }

  @Test
  void createWithDefaults_defaultsRegionToUsEast1_whenRegionCannotBeDerived() throws Exception {
    // An alias carries no region; when kms.region is null the plugin defaults to us-east-1.
    final EncryptingDataSource dataSource =
        EncryptingDataSourceFactory.createWithDefaults(mock(DataSource.class), "alias/payments", null);
    assertEquals("us-east-1", dataSource.getEncryptionPlugin().getConfig().getKmsRegion());
    dataSource.close();
  }

  @Test
  void build_takesTheRegionFromTheKeyArn_withoutARegion() throws Exception {
    final EncryptingDataSource dataSource = new EncryptingDataSourceFactory.Builder()
        .dataSource(mock(DataSource.class))
        .allowedMasterKeyArns("arn:aws:kms:ca-central-1:111111111111:key/abc")
        .build();
    assertEquals("ca-central-1", dataSource.getEncryptionPlugin().getConfig().getKmsRegion());
    dataSource.close();
  }

  @Test
  void build_defaultsRegionToUsEast1_whenRegionCannotBeDerived() throws Exception {
    // An alias carries no region; when kms.region is not set the plugin defaults to us-east-1.
    final EncryptingDataSource dataSource = new EncryptingDataSourceFactory.Builder()
        .dataSource(mock(DataSource.class))
        .allowedMasterKeyArns("alias/payments")
        .build();
    assertEquals("us-east-1", dataSource.getEncryptionPlugin().getConfig().getKmsRegion());
    dataSource.close();
  }

  @Test
  void getConnection_preservesDelegateFailureDiagnostics() throws Exception {
    final DataSource delegate = mock(DataSource.class);
    final SQLException cause = new SQLException("connection failed", "08006");
    when(delegate.getConnection()).thenThrow(cause);
    final EncryptingDataSource dataSource = new EncryptingDataSourceFactory.Builder()
        .dataSource(delegate)
        .allowedMasterKeyArns(ARN)
        .region("us-east-1")
        .build();

    try {
      final SQLException exception =
          assertThrows(SQLException.class, dataSource::getConnection);
      assertEquals("08001", exception.getSQLState());
      assertSame(cause, exception.getCause());
    } finally {
      dataSource.close();
    }
  }

  @Test
  void build_withTheWrapper_defaultsWrapperPlugins_whenNoneAreSet() throws Exception {
    final EncryptingDataSource dataSource = wrapperBuilder().build();
    try {
      assertEquals("sqlParser,kmsEncryption", wrapperProperties(dataSource).getProperty("wrapperPlugins"));
    } finally {
      dataSource.close();
    }
  }

  @Test
  void build_withTheWrapper_keepsWrapperPlugins_whenTheyAreSet() throws Exception {
    final EncryptingDataSource dataSource =
        wrapperBuilder().property("wrapperPlugins", "sqlParser,kmsEncryption,efm2").build();
    try {
      assertEquals("sqlParser,kmsEncryption,efm2", wrapperProperties(dataSource).getProperty("wrapperPlugins"));
    } finally {
      dataSource.close();
    }
  }

  @Test
  void build_withTheWrapper_passesTheEncryptionPropertiesAndCredentialsToTheWrapper() throws Exception {
    final EncryptingDataSource dataSource = wrapperBuilder().build();
    try {
      final AwsWrapperDataSource wrapper = (AwsWrapperDataSource) dataSource.getDelegate();
      assertEquals("jdbc:aws-wrapper:postgresql://localhost:5432/db", wrapper.getJdbcUrl());
      assertEquals(ARN, wrapperProperties(dataSource).getProperty(EncryptionConfig.ALLOWED_MASTER_KEY_ARNS.name));
      assertEquals("user", wrapperProperties(dataSource).getProperty("user"));
      assertEquals("secret", wrapperProperties(dataSource).getProperty("password"));
    } finally {
      dataSource.close();
    }
  }

  private static java.util.Properties wrapperProperties(final EncryptingDataSource dataSource) {
    return ((AwsWrapperDataSource) dataSource.getDelegate()).getTargetDataSourceProperties();
  }

  private static EncryptingDataSourceFactory.Builder wrapperBuilder() {
    return new EncryptingDataSourceFactory.Builder()
        .jdbcUrl("jdbc:aws-wrapper:postgresql://localhost:5432/db")
        .username("user")
        .password("secret")
        .allowedMasterKeyArns(ARN)
        .region("us-east-1");
  }

  private static EncryptingDataSourceFactory.Builder builder() {
    return new EncryptingDataSourceFactory.Builder()
        .dataSource(mock(DataSource.class))
        .region("us-east-1");
  }
}
