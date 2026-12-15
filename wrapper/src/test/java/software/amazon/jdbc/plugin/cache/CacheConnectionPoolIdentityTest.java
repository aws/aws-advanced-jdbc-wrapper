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

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import glide.api.BaseClient;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The connection pools are shared by the whole JVM, so a pool may only be reused by an instance
 * that would have built exactly the same client configuration.
 */
class CacheConnectionPoolIdentityTest {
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

  private static Properties baseProps() {
    Properties props = new Properties();
    props.setProperty("cacheEndpointAddrRw", ENDPOINT);
    props.setProperty("cacheUsername", "app");
    props.setProperty("cachePassword", "pw1");
    props.setProperty("cacheUseSSL", "false"); // cacheUseSSL defaults to true
    return props;
  }

  private static Properties iamProps(String region, String cacheName) {
    Properties props = new Properties();
    props.setProperty("cacheEndpointAddrRw", ENDPOINT);
    props.setProperty("cacheUsername", "app");
    props.setProperty("cacheName", cacheName);
    props.setProperty("cacheIamRegion", region);
    return props;
  }

  @SuppressWarnings("unchecked")
  private static GenericObjectPool<BaseClient> poolField(CacheConnection connection, String name) throws Exception {
    Field f = CacheConnection.class.getDeclaredField(name);
    f.setAccessible(true);
    return (GenericObjectPool<BaseClient>) f.get(connection);
  }

  private static CacheConnection newConnection(Properties props) {
    CacheConnection connection = new CacheConnection(props);
    connection.setClusterMode(false); // skip the cluster detection, it needs a server
    return connection;
  }

  private static GenericObjectPool<BaseClient> writePool(Properties props) throws Exception {
    CacheConnection connection = newConnection(props);
    connection.triggerPoolInit(false);
    return poolField(connection, "writeConnectionPool");
  }

  private static Properties tlsWithCa(Path caCertFile) {
    Properties props = baseProps();
    props.setProperty("cacheUseSSL", "true");
    props.setProperty("cacheTlsCaCertPath", caCertFile.toString());
    return props;
  }

  private Path certFile(String name, String content) throws Exception {
    return Files.write(tempDir.resolve(name), content.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void identicalSettings_shareOnePool() throws Exception {
    assertSame(writePool(baseProps()), writePool(baseProps()));
  }

  @Test
  void secondTenantWithItsOwnUserAndTls_doesNotGetTheFirstTenantsPool() throws Exception {
    Properties tenantA = baseProps();
    tenantA.setProperty("cacheUsername", "tenant_a");
    tenantA.setProperty("cachePassword", "pw_a");
    Properties tenantB = baseProps();
    tenantB.setProperty("cacheUsername", "tenant_b");
    tenantB.setProperty("cachePassword", "pw_b");
    tenantB.setProperty("cacheUseSSL", "true");

    assertNotSame(writePool(tenantA), writePool(tenantB));
  }

  @Test
  void differentUsername_getsSeparatePool() throws Exception {
    Properties other = baseProps();
    other.setProperty("cacheUsername", "other");

    assertNotSame(writePool(baseProps()), writePool(other));
  }

  @Test
  void differentPassword_getsSeparatePool() throws Exception {
    Properties rotated = baseProps();
    rotated.setProperty("cachePassword", "pw2");

    assertNotSame(writePool(baseProps()), writePool(rotated));
  }

  @Test
  void differentTlsSetting_getsSeparatePool() throws Exception {
    Properties tls = baseProps();
    tls.setProperty("cacheUseSSL", "true");

    assertNotSame(writePool(baseProps()), writePool(tls));
  }

  @Test
  void differentConnectionTimeout_getsSeparatePool() throws Exception {
    Properties slower = baseProps();
    slower.setProperty("cacheConnectionTimeoutMs", "5000");

    assertNotSame(writePool(baseProps()), writePool(slower));
  }

  @Test
  void differentIamRegion_getsSeparatePool() throws Exception {
    assertNotSame(writePool(iamProps("us-east-1", "my-cache")), writePool(iamProps("us-west-2", "my-cache")));
  }

  @Test
  void differentCacheName_getsSeparatePool() throws Exception {
    assertNotSame(writePool(iamProps("us-east-1", "cache-a")), writePool(iamProps("us-east-1", "cache-b")));
  }

  @Test
  void iamAuthAndPasswordAuthForTheSameUser_getSeparatePools() throws Exception {
    assertNotSame(writePool(iamProps("us-east-1", "my-cache")), writePool(baseProps()));
  }

  @Test
  void readAndWritePoolsOfTheSameEndpoint_areSeparate() throws Exception {
    Properties props = baseProps();
    props.setProperty("cacheEndpointAddrRo", ENDPOINT);
    CacheConnection connection = newConnection(props);
    connection.triggerPoolInit(false); // write pool
    connection.triggerPoolInit(true); // read pool

    assertNotSame(poolField(connection, "writeConnectionPool"), poolField(connection, "readConnectionPool"));
  }

  @Test
  void sameCaCertContentFromSeparateFiles_sharesOnePool() throws Exception {
    // Every CacheConnection re-reads the certificate file, so the byte arrays are never the same object.
    Properties first = tlsWithCa(certFile("a.pem", "same-certificate"));
    Properties second = tlsWithCa(certFile("b.pem", "same-certificate"));

    assertSame(writePool(first), writePool(second));
  }

  @Test
  void differentCaCertContent_getsSeparatePool() throws Exception {
    Properties first = tlsWithCa(certFile("a.pem", "certificate-one"));
    Properties second = tlsWithCa(certFile("b.pem", "certificate-two"));

    assertNotSame(writePool(first), writePool(second));
  }
}
