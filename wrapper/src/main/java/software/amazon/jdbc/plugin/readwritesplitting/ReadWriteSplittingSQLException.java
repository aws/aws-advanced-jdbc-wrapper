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

package software.amazon.jdbc.plugin.readwritesplitting;

import java.sql.SQLException;
import software.amazon.jdbc.util.SqlState;

public class ReadWriteSplittingSQLException extends SQLException {

  public ReadWriteSplittingSQLException(final String reason, final String sqlState, final Throwable cause) {
    super(reason, getState(sqlState), cause);
  }

  public ReadWriteSplittingSQLException(final String reason, final String sqlState) {
    super(reason, getState(sqlState));
  }

  public ReadWriteSplittingSQLException(final String reason) {
    super(reason, SqlState.GENERAL_ERROR.getState());
  }

  private static String getState(final String sqlState) {
    return sqlState == null || sqlState.isEmpty() ? SqlState.GENERAL_ERROR.getState() : sqlState;
  }
}
