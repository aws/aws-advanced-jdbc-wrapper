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
 * Stops a corrupt or malicious cache entry from making the JVM allocate a huge array.
 *
 * <p>This is the Java 11+ variant. It sets an {@link ObjectInputFilter} on the stream. The JVM calls
 * the filter with the declared array length before it allocates the array. The filter rejects the
 * stream when the length is larger than the limit. The Java 8 variant in the main source set does
 * nothing.
 */
final class ArrayLengthLimit {
  private ArrayLengthLimit() {
  }

  /**
   * Limits the length of every array that {@code in} reads.
   *
   * @param in the stream to protect
   * @param maxLength the longest array to allow, in elements
   */
  static void install(final ObjectInputStream in, final int maxLength) {
    final ObjectInputFilter jvmFilter = ObjectInputFilter.Config.getSerialFilter();
    in.setObjectInputFilter(info -> {
      if (info.arrayLength() > maxLength) {
        return ObjectInputFilter.Status.REJECTED;
      }
      return jvmFilter == null ? ObjectInputFilter.Status.UNDECIDED : jvmFilter.checkInput(info);
    });
  }
}
