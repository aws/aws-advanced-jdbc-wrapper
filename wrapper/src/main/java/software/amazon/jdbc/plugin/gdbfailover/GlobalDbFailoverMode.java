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

package software.amazon.jdbc.plugin.gdbfailover;

import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.HostRole;

public enum GlobalDbFailoverMode {
  STRICT_WRITER("strict-writer", null),
  STRICT_HOME_READER("strict-home-reader", HostRole.READER),
  STRICT_OUT_OF_HOME_READER("strict-out-of-home-reader", HostRole.READER),
  STRICT_ANY_READER("strict-any-reader", HostRole.READER),
  HOME_READER_OR_WRITER("home-reader-or-writer", null),
  OUT_OF_HOME_READER_OR_WRITER("out-of-home-reader-or-writer", null),
  ANY_READER_OR_WRITER("any-reader-or-writer", null);

  private final String value;
  private final @Nullable HostRole readerSelectionRole;

  private static final Map<String, GlobalDbFailoverMode> BY_VALUE =
      Stream.of(values()).collect(Collectors.toMap(mode -> mode.value, Function.identity()));

  GlobalDbFailoverMode(final String value, final @Nullable HostRole readerSelectionRole) {
    this.value = value;
    this.readerSelectionRole = readerSelectionRole;
  }

  public @Nullable HostRole getReaderSelectionRole() {
    return this.readerSelectionRole;
  }

  /** The values accepted in the failover mode properties. */
  public static String[] configValues() {
    return Stream.of(values()).map(mode -> mode.value).toArray(String[]::new);
  }

  public static @Nullable GlobalDbFailoverMode fromValue(final @Nullable String value) {
    if (value == null) {
      return null;
    }
    final GlobalDbFailoverMode mode = BY_VALUE.get(value.toLowerCase());
    if (mode == null) {
      throw new IllegalArgumentException("Invalid OutOfHomeFailoverMode value: " + value);
    }
    return mode;
  }
}
