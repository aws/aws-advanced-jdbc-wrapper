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

import java.util.Collections;
import java.util.List;

/**
 * Suitable for the routing endpoints of an Aurora MySQL DB cluster group.
 *
 * <p>The router forwards each statement on a mapped database to a member cluster, so any probe
 * describes the member rather than the router. The dialect therefore has no update candidates, and
 * the host list stays the router endpoint instead of the member's instances.
 */
public class AuroraDbClusterGroupMysqlDialect extends RdsMysqlDialect {

  @Override
  public List<String> getDialectUpdateCandidates() {
    return Collections.emptyList();
  }
}
