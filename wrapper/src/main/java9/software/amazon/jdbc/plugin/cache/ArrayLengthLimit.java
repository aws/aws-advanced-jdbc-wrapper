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

import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;

/**
 * Stops a corrupt or malicious cache entry from exhausting the JVM during deserialization.
 *
 * <p>This is the Java 9+ variant. It sets an {@link ObjectInputFilter} on the stream. The JVM calls
 * the filter before it allocates an array or descends into a nested object. The filter rejects
 * arrays with more elements than the entry has bytes, and object graphs deeper than the limit.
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
    in.setObjectInputFilter(info -> {
      if (info.arrayLength() > maxLength || info.depth() > maxDepth) {
        return ObjectInputFilter.Status.REJECTED;
      }
      return jvmFilter == null ? ObjectInputFilter.Status.UNDECIDED : jvmFilter.checkInput(info);
    });
  }
}
