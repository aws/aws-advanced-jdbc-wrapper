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

package software.amazon.jdbc.plugin.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import glide.api.BaseClient;
import glide.api.models.configuration.BaseClientConfiguration;
import glide.api.models.configuration.GlideClientConfiguration;
import glide.api.models.configuration.GlideClusterClientConfiguration;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Two instances for the same endpoint get their own pools. This checks the other half: the pool of the instance that
 * is created second builds its clients from that instance's own settings, in standalone and in cluster mode. Pools
 * create their clients lazily, so no server is needed.
 */
class CacheConnectionPoolClientConfigTest {
  private static final String ENDPOINT = "localhost:6379";

  @TempDir
  Path tempDir;

  @BeforeEach
  void setUp() {
    CacheConnection.clearEndpointPoolRegistry();
  }

  @AfterEach
  void tearDown() {
    CacheConnection.clearEndpointPoolRegistry();
  }

  private static Properties passwordProps(String user, String password) {
    Properties props = new Properties();
    props.setProperty("cacheEndpointAddrRw", ENDPOINT);
    props.setProperty("cacheUsername", user);
    props.setProperty("cachePassword", password);
    return props;
  }

  private static Properties iamProps(String region, String cacheName) {
    Properties props = new Properties();
    props.setProperty("cacheEndpointAddrRw", ENDPOINT);
    props.setProperty("cacheUsername", "iam-user");
    props.setProperty("cacheIamRegion", region);
    props.setProperty("cacheName", cacheName);
    return props;
  }

  private Path certFile(String name, String content) throws Exception {
    Path file = this.tempDir.resolve(name);
    Files.write(file, content.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  /** Creates the first instance, then the second one, and returns the configuration the second one's pool uses. */
  private static BaseClientConfiguration secondInstanceConfig(Properties first, Properties second,
      boolean clusterMode) throws Exception {
    poolOf(first, clusterMode);
    GenericObjectPool<BaseClient> pool = poolOf(second, clusterMode);

    BaseClientConfiguration config = ((CacheConnection.GlideClientFactory) pool.getFactory()).buildConfiguration();

    if (clusterMode) {
      assertTrue(config instanceof GlideClusterClientConfiguration, "cluster mode needs a cluster configuration");
    } else {
      assertTrue(config instanceof GlideClientConfiguration, "standalone mode needs a standalone configuration");
    }
    return config;
  }

  @SuppressWarnings("unchecked")
  private static GenericObjectPool<BaseClient> poolOf(Properties props, boolean clusterMode) throws Exception {
    CacheConnection connection = new CacheConnection(props);
    connection.setClusterMode(clusterMode); // skip the cluster detection, it needs a server
    connection.triggerPoolInit(false);
    Field f = CacheConnection.class.getDeclaredField("writeConnectionPool");
    f.setAccessible(true);
    return (GenericObjectPool<BaseClient>) f.get(connection);
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void usernameAndPassword_comeFromTheSecondInstance(boolean clusterMode) throws Exception {
    BaseClientConfiguration config = secondInstanceConfig(
        passwordProps("tenant_a", "pw-a"), passwordProps("tenant_b", "pw-b"), clusterMode);

    assertEquals("tenant_b", config.getCredentials().getUsername());
    assertEquals("pw-b", config.getCredentials().getPassword());
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void tlsSetting_comesFromTheSecondInstance(boolean clusterMode) throws Exception {
    Properties plain = passwordProps("app", "pw");
    plain.setProperty("cacheUseSSL", "false");
    Properties tls = passwordProps("app", "pw");
    tls.setProperty("cacheUseSSL", "true");

    assertTrue(secondInstanceConfig(plain, tls, clusterMode).isUseTLS());
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void caCertificate_comesFromTheSecondInstance(boolean clusterMode) throws Exception {
    Properties first = passwordProps("app", "pw");
    first.setProperty("cacheTlsCaCertPath", certFile("first.pem", "first-ca").toString());
    Properties second = passwordProps("app", "pw");
    second.setProperty("cacheTlsCaCertPath", certFile("second.pem", "second-ca").toString());

    BaseClientConfiguration config = secondInstanceConfig(first, second, clusterMode);

    assertArrayEquals("second-ca".getBytes(StandardCharsets.UTF_8),
        config.getAdvancedConfiguration().getTlsAdvancedConfiguration().getRootCertificates());
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void connectionTimeout_comesFromTheSecondInstance(boolean clusterMode) throws Exception {
    Properties first = passwordProps("app", "pw");
    first.setProperty("cacheConnectionTimeoutMs", "100");
    Properties second = passwordProps("app", "pw");
    second.setProperty("cacheConnectionTimeoutMs", "3000");

    BaseClientConfiguration config = secondInstanceConfig(first, second, clusterMode);

    assertEquals(3000, config.getRequestTimeout());
    assertEquals(3000, config.getAdvancedConfiguration().getConnectionTimeout());
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void iamRegionAndCacheName_comeFromTheSecondInstance(boolean clusterMode) throws Exception {
    BaseClientConfiguration config = secondInstanceConfig(
        iamProps("us-east-1", "cache-a"), iamProps("us-west-2", "cache-b"), clusterMode);

    assertEquals("iam-user", config.getCredentials().getUsername());
    assertEquals("us-west-2", config.getCredentials().getIamConfig().getRegion());
    assertEquals("cache-b", config.getCredentials().getIamConfig().getClusterName());
  }

  @ParameterizedTest(name = "clusterMode={0}")
  @ValueSource(booleans = {false, true})
  void authMode_comesFromTheSecondInstance(boolean clusterMode) throws Exception {
    BaseClientConfiguration config = secondInstanceConfig(
        passwordProps("iam-user", "pw"), iamProps("us-east-1", "cache-a"), clusterMode);

    assertNull(config.getCredentials().getPassword());
    assertEquals("us-east-1", config.getCredentials().getIamConfig().getRegion());
  }
}
