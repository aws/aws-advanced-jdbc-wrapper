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

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import glide.api.GlideClient;
import java.lang.reflect.Field;
import java.util.Properties;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A client that leaves a pool, or a pool that is dropped, must release its Glide client. */
class CacheConnectionPoolLifecycleTest {
  private static final String ENDPOINT = "localhost:6379";

  @BeforeEach
  void setUp() {
    CacheConnection.clearEndpointPoolRegistry();
  }

  @AfterEach
  void tearDown() {
    CacheConnection.clearEndpointPoolRegistry();
  }

  private static GenericObjectPool<?> writePool() throws Exception {
    Properties props = new Properties();
    props.setProperty("cacheEndpointAddrRw", ENDPOINT);
    props.setProperty("cacheUsername", "app");
    props.setProperty("cachePassword", "pw1");
    props.setProperty("cacheUseSSL", "false"); // cacheUseSSL defaults to true
    CacheConnection connection = new CacheConnection(props);
    connection.setClusterMode(false); // skip the cluster detection, it needs a server
    connection.triggerPoolInit(false);
    Field f = CacheConnection.class.getDeclaredField("writeConnectionPool");
    f.setAccessible(true);
    return (GenericObjectPool<?>) f.get(connection);
  }

  private static CacheConnection.GlideClientFactory factoryOf(GenericObjectPool<?> pool) {
    return (CacheConnection.GlideClientFactory) pool.getFactory();
  }

  @Test
  void destroyingAPooledClientClosesIt() throws Exception {
    CacheConnection.GlideClientFactory factory = factoryOf(writePool());
    GlideClient client = mock(GlideClient.class);

    factory.destroyObject(new DefaultPooledObject<>(client));

    verify(client).close();
  }

  @Test
  void clearingTheRegistryClosesThePools() throws Exception {
    GenericObjectPool<?> pool = writePool();

    CacheConnection.clearEndpointPoolRegistry();

    assertTrue(pool.isClosed(), "a pool that is dropped from the registry would keep its clients connected");
  }
}
