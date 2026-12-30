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

package software.amazon.jdbc.util;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.HostRole;
import software.amazon.jdbc.HostSpec;
import software.amazon.jdbc.HostSpecBuilder;
import software.amazon.jdbc.hostavailability.SimpleHostAvailabilityStrategy;

class UtilsTest {

  private static HostSpec host(final String name, final HostRole role) {
    return new HostSpecBuilder(new SimpleHostAvailabilityStrategy())
        .host(name).port(5432).role(role).build();
  }

  @Test
  void testGetWriterReturnsNullWhenNoWriter() {
    final List<HostSpec> topology = Arrays.asList(
        host("reader-1", HostRole.READER), host("reader-2", HostRole.READER));

    assertNull(Utils.getWriter(topology));
  }

  @Test
  void testGetWriterReturnsTheFirstWriterInListOrder() {
    // When the list holds more than one writer, the one that comes first in list order is returned.
    final HostSpec firstWriter = host("writer-1", HostRole.WRITER);
    final HostSpec secondWriter = host("writer-2", HostRole.WRITER);

    assertSame(firstWriter, Utils.getWriter(
        Arrays.asList(host("reader", HostRole.READER), firstWriter, secondWriter)));
  }
}
