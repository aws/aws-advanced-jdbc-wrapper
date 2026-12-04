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
   * @param maxLength the longest array to allow, in elements
   * @param maxDepth the maximum depth of the object graph
   */
  static void install(final ObjectInputStream in, final int maxLength, final int maxDepth) {
    final ObjectInputFilter jvmFilter = ObjectInputFilter.Config.getSerialFilter();
    ObjectInputFilter.Config.setObjectInputFilter(in, info -> {
      if (info.arrayLength() > maxLength || info.depth() > maxDepth) {
        return ObjectInputFilter.Status.REJECTED;
      }
      return jvmFilter == null ? ObjectInputFilter.Status.UNDECIDED : jvmFilter.checkInput(info);
    });
  }
}
