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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.PluginService;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;
import software.amazon.jdbc.util.FullServicesContainer;
import software.amazon.jdbc.util.events.EventPublisher;

class ClusterTopologyMonitorCloseOrderTest {

  /**
   * Node threads can be blocked in JDBC socket reads. Their connections have to close before
   * closeNodeMonitors waits up to 30 seconds for the node executor; interrupt alone is not reliable.
   */
  @Test
  void closeClosesNodeConnectionsBeforeWaitingForNodeThreads() {
    final FullServicesContainer services = mock(FullServicesContainer.class);
    final PluginService pluginService = mock(PluginService.class);
    when(services.getPluginService()).thenReturn(pluginService);
    when(pluginService.getTargetDriverDialect()).thenReturn(mock(TargetDriverDialect.class));
    when(services.getEventPublisher()).thenReturn(mock(EventPublisher.class));
    final List<String> order = new ArrayList<>();
    final ClusterTopologyMonitorImpl monitor = new ClusterTopologyMonitorImpl(
        services,
        mock(TopologyUtils.class),
        "cluster-id",
        mock(HostSpec.class),
        new Properties(),
        mock(HostSpec.class),
        TimeUnit.SECONDS.toNanos(1),
        TimeUnit.MILLISECONDS.toNanos(100)) {
      @Override
      protected void nodeThreadConnectionCleanUp() {
        order.add("connections");
      }

      @Override
      protected void closeNodeMonitors() {
        order.add("threads");
      }
    };

    monitor.close();

    assertEquals(Arrays.asList("connections", "threads"), order);
  }
}
