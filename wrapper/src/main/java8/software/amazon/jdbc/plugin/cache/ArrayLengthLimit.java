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

import java.io.ObjectInputStream;
import sun.misc.ObjectInputFilter;

/**
 * Stops a corrupt or malicious cache entry from exhausting the JVM during deserialization.
 *
 * <p>This Java 8 variant uses the JEP 290 API backported in Java 8u121. Java 9 and later load the
 * public-API variant from the multi-release JAR.
 */
final class ArrayLengthLimit {
  private ArrayLengthLimit() {
  }

  /**
   * Limits the length of every array and the depth of the object graph that {@code in} reads.
   *
   * @param in the stream to protect
   * @param maxBytes the stream's size in bytes; every array it declares draws from this budget
   * @param maxDepth the maximum depth of the object graph
   */
  static void install(final ObjectInputStream in, final int maxBytes, final int maxDepth) {
    final ObjectInputFilter jvmFilter = ObjectInputFilter.Config.getSerialFilter();
    final long[] budget = {maxBytes};
    ObjectInputFilter.Config.setObjectInputFilter(in, info -> {
      if (info.depth() > maxDepth) {
        return ObjectInputFilter.Status.REJECTED;
      }
      final Class<?> type = info.serialClass();
      final long length = info.arrayLength();
      if (type != null && type.isArray() && length != -1) {
        // Each element takes at least its own width in the stream, and a reference at least one byte.
        final long cost = length * elementBytes(type.getComponentType());
        if (length < 0 || cost > budget[0]) {
          return ObjectInputFilter.Status.REJECTED;
        }
        budget[0] -= cost;
      }
      return jvmFilter == null ? ObjectInputFilter.Status.UNDECIDED : jvmFilter.checkInput(info);
    });
  }

  private static int elementBytes(final Class<?> component) {
    if (component == long.class || component == double.class) {
      return 8;
    }
    if (component == int.class || component == float.class) {
      return 4;
    }
    if (component == short.class || component == char.class) {
      return 2;
    }
    return 1;
  }
}
