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

package software.amazon.jdbc.dialect;

import java.sql.Connection;
import org.checkerframework.checker.nullness.qual.Nullable;

public interface BlueGreenDialect {
  boolean isBlueGreenStatusAvailable(final Connection connection);

  String getBlueGreenStatusQuery();

  /** Status query that returns local_instance_id only on the connected server's own topology row. */
  default @Nullable String getBlueGreenStatusWithIdentityQuery() {
    return null;
  }

  /** Query for a physical instance ID that survives endpoint renames and deployment metadata removal. */
  default @Nullable String getBlueGreenPhysicalIdQuery() {
    return null;
  }
}
