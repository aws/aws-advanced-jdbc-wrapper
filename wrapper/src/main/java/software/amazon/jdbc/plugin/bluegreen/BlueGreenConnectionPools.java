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

package software.amazon.jdbc.plugin.bluegreen;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.util.Messages;
import software.amazon.jdbc.util.Pair;

/** Pool identity for one deployment between two switchovers. */
public final class BlueGreenConnectionPools {
  private static final Logger LOGGER = Logger.getLogger(BlueGreenConnectionPools.class.getName());
  private static final ThreadLocal<@Nullable BlueGreenConnectionPools> borrowing = new ThreadLocal<>();
  private final Map<Object, Consumer<Object>> pools = new WeakHashMap<>();
  private final long routingVersion;
  private int acquisitions;
  private @Nullable Executor retirementExecutor;

  public BlueGreenConnectionPools(final long routingVersion) {
    this.routingVersion = routingVersion;
  }

  public long getRoutingVersion() {
    return this.routingVersion;
  }

  /** Keep the original user/host pool key within this generation. */
  public static Object scopeKey(final String poolKey) {
    final BlueGreenConnectionPools scope = borrowing.get();
    return scope == null ? poolKey : Pair.create(scope, poolKey);
  }

  public static <P extends @NonNull Object> void track(final Class<P> type, final P pool, final Consumer<P> drain) {
    final BlueGreenConnectionPools scope = borrowing.get();
    if (scope != null) {
      synchronized (scope) {
        scope.pools.putIfAbsent(pool, item -> drain.accept(type.cast(item)));
      }
    }
  }

  public static <T> T borrow(final @Nullable BlueGreenConnectionPools scope, final JdbcCallable<T, SQLException> open)
      throws SQLException {
    final BlueGreenConnectionPools previous = borrowing.get();
    if (scope != null) {
      synchronized (scope) {
        if (scope.retirementExecutor != null) {
          throw new RetryConnectException();
        }
        scope.acquisitions++;
      }
    }
    borrowing.set(scope);
    try {
      return open.call();
    } finally {
      if (previous == null) {
        borrowing.remove();
      } else {
        borrowing.set(previous);
      }
      if (scope != null) {
        synchronized (scope) {
          scope.acquisitions--;
          scope.drainWhenReady();
        }
      }
    }
  }

  public synchronized void retire(final Executor executor) {
    this.retirementExecutor = executor;
    drainWhenReady();
  }

  // All outstanding borrows must obtain their leases before native pools discard their idle sessions.
  private void drainWhenReady() {
    final Executor executor = this.retirementExecutor;
    if (executor != null && this.acquisitions == 0 && !this.pools.isEmpty()) {
      final Map<Object, Consumer<Object>> retired = new HashMap<>(this.pools);
      this.pools.clear();
      executor.execute(() -> retired.forEach((pool, drain) -> {
        try {
          drain.accept(pool);
        } catch (RuntimeException ex) {
          LOGGER.log(Level.WARNING, Messages.get("bgd.poolDrainFailed"), ex);
        }
      }));
    }
  }

  static final class RetryConnectException extends SQLException {
    private static final long serialVersionUID = 1L;
  }
}
