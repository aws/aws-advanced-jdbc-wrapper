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

package software.amazon.jdbc.hostlistprovider;

import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * What the topology monitor knows about rejected topology queries. Every write happens under the lock that callers
 * waiting for a topology wait on, so a caller that reads the state under that lock and then waits cannot miss a
 * change. Reads outside the lock see the latest write because the fields are volatile.
 */
final class TopologyRejectionState {

  private final Object lock;

  // Rejected topology queries since the monitor started or was last reset. Drives the retry backoff.
  private int failureCount;
  // Kept across reset(), so a server that served a topology before keeps the fast retry.
  private volatile boolean everFetched;
  // Non-null while the server has no topology to give; waiting callers fail fast with it.
  private volatile @Nullable String noTopologySqlState;

  TopologyRejectionState(final Object lock) {
    this.lock = lock;
  }

  @Nullable String noTopologySqlState() {
    return this.noTopologySqlState;
  }

  boolean everFetched() {
    return this.everFetched;
  }

  /**
   * Counts one more rejected query and publishes its SQLState in one step, so that {@link #reset()} and
   * {@link #topologyStored()} cannot run in between.
   *
   * @param sqlState the SQLState to fail waiting callers with, or {@code null} to keep them waiting
   * @return how many rejected queries came before this one
   */
  int recordRejection(final @Nullable String sqlState) {
    synchronized (this.lock) {
      // A topology stored since the query failed is newer than the rejection.
      this.publish(this.everFetched ? null : sqlState);
      return this.failureCount++;
    }
  }

  /**
   * Records whether the server has no topology to give, and wakes waiting callers when it starts lacking one. Null
   * means callers should wait for a topology again.
   */
  void publish(final @Nullable String sqlState) {
    synchronized (this.lock) {
      final boolean wasNoTopology = this.noTopologySqlState != null;
      this.noTopologySqlState = sqlState;
      if (sqlState != null && !wasNoTopology) {
        this.lock.notifyAll();
      }
    }
  }

  void topologyStored() {
    synchronized (this.lock) {
      this.everFetched = true;
      this.noTopologySqlState = null;
    }
  }

  void reset() {
    synchronized (this.lock) {
      this.failureCount = 0;
      this.noTopologySqlState = null;
    }
  }
}
