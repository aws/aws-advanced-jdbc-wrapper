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

/**
 * Stops a corrupt or malicious cache entry from making the JVM allocate a huge array.
 *
 * <p>Java serialization writes the length of an array before its elements. The JVM allocates the
 * array as soon as it reads that length, so a bad entry that declares a length of
 * {@code Integer.MAX_VALUE} causes an {@link OutOfMemoryError} before any check in this code can run.
 * A real array of N elements takes at least N bytes in the entry, so the entry size is a safe upper
 * limit.
 *
 * <p>This is the Java 8 variant. It does nothing, because the serialization filter API
 * ({@code ObjectInputFilter}) starts with Java 9. On Java 11 and later, the multi-release JAR
 * replaces this class with a variant that applies the limit.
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
  }
}
