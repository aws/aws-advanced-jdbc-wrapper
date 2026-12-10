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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ConnectionProviderManagerTests {

  private static final String UNSUPPORTED_STRATEGY = "unsupported";

  private ConnectionProviderManager connectionProviderManager;

  @BeforeEach
  void setUp() {
    Driver.resetCustomConnectionProvider();
    final DriverConnectionProvider defaultProvider =
        new DriverConnectionProvider(mock(java.sql.Driver.class));
    this.connectionProviderManager = new ConnectionProviderManager(defaultProvider, null);
  }

  @AfterEach
  void tearDown() {
    Driver.resetCustomConnectionProvider();
  }

  @Test
  void testDefaultProviderStrategyAcceptanceIsRoleIndependent() {
    assertTrue(
        this.connectionProviderManager.acceptsStrategy(null, RandomHostSelector.STRATEGY_RANDOM));
    assertTrue(
        this.connectionProviderManager.acceptsStrategy(
            HostRole.READER, RandomHostSelector.STRATEGY_RANDOM));
    assertFalse(this.connectionProviderManager.acceptsStrategy(null, UNSUPPORTED_STRATEGY));
    assertFalse(
        this.connectionProviderManager.acceptsStrategy(HostRole.READER, UNSUPPORTED_STRATEGY));
  }
}
