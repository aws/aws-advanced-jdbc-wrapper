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

import java.sql.SQLException;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Thrown when the server rejects the topology query because the function, table or schema the query reads does not
 * exist there, or because the server does not support the query. Such a server cannot serve a topology, so retrying
 * right away does not help.
 *
 * <p>Callers see the same message and SQLState as before this type existed. The SQLState the server returned stays
 * available through {@link #getServerSqlState()}.
 */
public class TopologyUnavailableSQLException extends SQLException {

  private final @Nullable String serverSqlState;

  /** Shows the server's own message, SQLState and error code. */
  public TopologyUnavailableSQLException(final SQLException serverError) {
    super(serverError.getMessage(), serverError.getSQLState(), serverError.getErrorCode(), serverError);
    this.serverSqlState = serverError.getSQLState();
  }

  /** Shows the given message and SQLState, and keeps the server's error as the cause. */
  public TopologyUnavailableSQLException(
      final String reason, final String sqlState, final SQLException serverError) {
    super(reason, sqlState, serverError);
    this.serverSqlState = serverError.getSQLState();
  }

  /** The SQLState the server returned for the topology query. */
  public @Nullable String getServerSqlState() {
    return this.serverSqlState;
  }
}
