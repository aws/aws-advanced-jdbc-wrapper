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

import java.sql.SQLException;

public class SqlState {

  public static final SqlState GENERAL_ERROR = new SqlState("HY000");
  public static final SqlState INVALID_ATTRIBUTE_VALUE = new SqlState("HY024");
  public static final SqlState FEATURE_NOT_SUPPORTED = new SqlState("0A000");
  public static final SqlState INVALID_AUTHORIZATION_SPECIFICATION = new SqlState("28000");
  public static final SqlState UNKNOWN_STATE = GENERAL_ERROR;
  public static final SqlState CONNECTION_EXCEPTION = new SqlState("08000");
  public static final SqlState CONNECTION_UNABLE_TO_CONNECT = new SqlState("08001");
  public static final SqlState CONNECTION_NOT_OPEN = new SqlState("08003");
  public static final SqlState CONNECTION_FAILURE = new SqlState("08006");
  public static final SqlState CONNECTION_FAILURE_DURING_TRANSACTION = new SqlState("08007");
  public static final SqlState COMMUNICATION_ERROR = new SqlState("08S01");
  public static final SqlState COMMUNICATION_LINK_CHANGED = new SqlState("08S02");
  public static final SqlState TIMEOUT_EXPIRED = new SqlState("HYT00");
  public static final SqlState QUERY_INTERRUPTED = new SqlState("70100");
  public static final SqlState ACTIVE_SQL_TRANSACTION = new SqlState("25001");
  public static final SqlState BASE_TABLE_NOT_FOUND = new SqlState("42S02");
  public static final SqlState UNDEFINED_FUNCTION = new SqlState("42883");
  public static final SqlState INVALID_SCHEMA_NAME = new SqlState("3F000");

  private final String sqlState;

  SqlState(final String sqlState) {
    this.sqlState = sqlState;
  }

  public String getState() {
    return this.sqlState;
  }

  /** Whether the exception carries this SQLState. */
  public boolean matches(final SQLException exception) {
    return this.sqlState.equals(exception.getSQLState());
  }
}
