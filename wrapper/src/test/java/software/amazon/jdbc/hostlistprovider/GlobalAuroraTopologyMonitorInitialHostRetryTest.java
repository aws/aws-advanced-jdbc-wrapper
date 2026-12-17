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

package software.amazon.jdbc.hostlistprovider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;

/**
 * Panic mode goes back to the initial host only if {@code openAnyConnectionAndUpdateTopology()} would not reject it
 * for being outside the accessible regions.
 */
class GlobalAuroraTopologyMonitorInitialHostRetryTest {

  private static final String US_EAST_2_WRITER = "my-global.cluster-xyz.us-east-2.rds.amazonaws.com";

  @ParameterizedTest
  @CsvSource({
      US_EAST_2_WRITER + ", us-west-2, false",
      US_EAST_2_WRITER + ", us-east-2, true",
      "db.example.internal, us-west-2, true",
      US_EAST_2_WRITER + ", , true"})
  void retriesInitialHostUnlessItsRegionIsInaccessible(
      final String initialHost, final @Nullable String accessibleRegions, final boolean expected) {
    assertEquals(expected, monitor(initialHost, accessibleRegions).canRetryInitialHost());
  }

  @Test
  void openingAnyConnectionThrowsForAnInaccessibleRegion() {
    final GlobalAuroraTopologyMonitor monitor = monitor(US_EAST_2_WRITER, "us-west-2");

    assertThrows(RuntimeException.class, monitor::openAnyConnectionAndUpdateTopology);
  }

  private static GlobalAuroraTopologyMonitor monitor(final String initialHost, final @Nullable String regions) {
    final Properties props = new Properties();
    if (regions != null) {
      props.setProperty(PropertyDefinition.GDB_ACCESSIBLE_REGIONS.name, regions);
    }
    final FullServicesContainer services = mock(FullServicesContainer.class);
    final PluginService pluginService = mock(PluginService.class);
    when(services.getPluginService()).thenReturn(pluginService);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    return new GlobalAuroraTopologyMonitor(services, mock(GlobalAuroraTopologyUtils.class), "my-global",
        host(initialHost), props, host("?.xyz.us-east-2.rds.amazonaws.com"), TimeUnit.SECONDS.toNanos(30),
        TimeUnit.MILLISECONDS.toNanos(100), Collections.emptyMap());
  }

  private static HostSpec host(final String host) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy()).host(host).port(5432).role(HostRole.WRITER)
        .build();
  }
}
