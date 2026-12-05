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

public enum RdsUrlType {
  IP_ADDRESS(false, false, false),
  RDS_WRITER_CLUSTER(true, true, true),
  RDS_READER_CLUSTER(true, true, true),
  RDS_CUSTOM_CLUSTER(true, true, true),
  RDS_PROXY(true, false, true),
  RDS_PROXY_ENDPOINT(true, false, true),
  RDS_INSTANCE(true, false, true),
  RDS_AURORA_LIMITLESS_DB_SHARD_GROUP(true, false, true),
  RDS_GLOBAL_WRITER_CLUSTER(true, true, false),
  RDS_CLUSTER_GROUP_WRITER(true, false, true),
  RDS_CLUSTER_GROUP_READER(true, false, true),
  RDS_DATA_GROUP_WRITER(true, false, true),
  RDS_DATA_GROUP_READER(true, false, true),
  OTHER(false, false, false);

  private final boolean isRds;
  private final boolean isRdsCluster;
  private final boolean hasRegion;

  RdsUrlType(final boolean isRds, final boolean isRdsCluster, final boolean hasRegion) {
    this.isRds = isRds;
    this.isRdsCluster = isRdsCluster;
    this.hasRegion = hasRegion;
  }

  public boolean isRds() {
    return this.isRds;
  }

  public boolean isRdsCluster() {
    return this.isRdsCluster;
  }

  public boolean hasRegion() {
    return hasRegion;
  }
}
