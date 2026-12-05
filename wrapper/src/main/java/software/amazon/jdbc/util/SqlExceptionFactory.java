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
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Creates wrapper-originated SQL exceptions with a non-empty SQLSTATE. */
public final class SqlExceptionFactory {

  private SqlExceptionFactory() {}

  public static SQLException create(final SqlState defaultState, final @Nullable String reason) {
    return new SQLException(reason, defaultState.getState());
  }

  public static SQLException create(final SqlState defaultState, final @Nullable Throwable cause) {
    return new SQLException(
        cause == null ? null : cause.toString(), defaultState.getState(), cause);
  }

  public static SQLException create(
      final SqlState defaultState, final @Nullable String reason, final @Nullable Throwable cause) {
    return new SQLException(reason, defaultState.getState(), cause);
  }

  public static SQLException create(
      final SqlState defaultState, final @Nullable String reason, final @Nullable String sqlState) {
    return new SQLException(reason, getState(defaultState, sqlState));
  }

  public static SQLException create(
      final SqlState defaultState,
      final @Nullable String reason,
      final @Nullable String sqlState,
      final @Nullable Throwable cause) {
    return new SQLException(reason, getState(defaultState, sqlState), cause);
  }

  public static SQLException create(
      final SqlState defaultState,
      final @Nullable String reason,
      final @Nullable String sqlState,
      final int vendorCode) {
    return new SQLException(reason, getState(defaultState, sqlState), vendorCode);
  }

  public static SQLException create(
      final SqlState defaultState,
      final @Nullable String reason,
      final @Nullable String sqlState,
      final int vendorCode,
      final @Nullable Throwable cause) {
    return new SQLException(reason, getState(defaultState, sqlState), vendorCode, cause);
  }

  public static SQLTimeoutException createTimeout(final String reason) {
    return new SQLTimeoutException(reason, SqlState.TIMEOUT_EXPIRED.getState());
  }

  public static SQLFeatureNotSupportedException createFeatureNotSupported(
      final String reason) {
    return new SQLFeatureNotSupportedException(
        reason, SqlState.FEATURE_NOT_SUPPORTED.getState());
  }

  private static String getState(
      final SqlState defaultState, final @Nullable String requestedState) {
    return requestedState == null || requestedState.isEmpty()
        ? defaultState.getState()
        : requestedState;
  }
}
