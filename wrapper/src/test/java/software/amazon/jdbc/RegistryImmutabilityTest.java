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

package software.amazon.jdbc;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.dialect.Dialect;
import software.amazon.jdbc.dialect.DialectManager;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialectManager;

class RegistryImmutabilityTest {

  @Test
  void pluginRegistriesAreUnmodifiable() {
    assertUnmodifiable(ConnectionPluginChainBuilder.pluginFactoriesByCode);
    assertUnmodifiable(ConnectionPluginChainBuilder.pluginCodeByPlugin);
    assertUnmodifiable(ConnectionPluginChainBuilder.pluginWeightByPluginFactory);
    assertUnmodifiable(ConnectionPluginManager.pluginNameByClass);
  }

  @Test
  void dialectRegistriesAreUnmodifiable() {
    assertUnmodifiable(DialectRegistryAccessor.knownDialects());
    assertUnmodifiable(TargetDriverDialectRegistryAccessor.knownDialects());
    assertUnmodifiable(TargetDriverDialectRegistryAccessor.defaultDialectCodes());
  }

  private static <K, V> void assertUnmodifiable(final Map<K, V> registry) {
    final Map.Entry<K, V> entry = registry.entrySet().iterator().next();
    assertThrows(
        UnsupportedOperationException.class,
        () -> registry.put(entry.getKey(), entry.getValue()));
  }

  private static class DialectRegistryAccessor extends DialectManager {

    DialectRegistryAccessor(final PluginService pluginService) {
      super(pluginService);
    }

    static Map<String, Dialect> knownDialects() {
      return knownDialectsByCode;
    }
  }

  private static class TargetDriverDialectRegistryAccessor extends TargetDriverDialectManager {

    static Map<String, TargetDriverDialect> knownDialects() {
      return knownDialectsByCode;
    }

    static Map<String, String> defaultDialectCodes() {
      return defaultDialectCodesByProtocol;
    }
  }
}
