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

package software.amazon.jdbc.exceptions;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PgExceptionHandlerTest {

  private final PgExceptionHandler handler = new PgExceptionHandler();
  private final MultiAzDbClusterPgExceptionHandler multiAzHandler = new MultiAzDbClusterPgExceptionHandler();

  /**
   * 08004 matches the network prefix "08" and is also an access error. A SQLSTATE that is a login problem
   * must not be treated as a network outage, whichever check a caller runs first.
   */
  @Test
  void test08004IsLoginNotNetwork() {
    assertTrue(handler.isLoginException("08004"));
    assertFalse(handler.isNetworkException("08004"));

    final SQLException noPassword = new SQLException(
        "The server requested SCRAM-based authentication, but no password was provided.", "08004");
    assertTrue(handler.isLoginException(noPassword, null));
    assertFalse(handler.isNetworkException(noPassword, null));
    // Wrapped one level down, as pgJDBC surfaces it through a connect wrapper.
    final SQLException wrapped = new SQLException("connect failed", "08001", noPassword);
    assertTrue(handler.isLoginException(wrapped, null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"08001", "08003", "08006", "57P01", "57P02", "57P03", "58000", "99999", "F0000"})
  void testOtherNetworkStatesAreStillNetwork(final String sqlState) {
    assertTrue(handler.isNetworkException(sqlState));
    assertFalse(handler.isLoginException(sqlState));
  }

  @ParameterizedTest
  @ValueSource(strings = {"28P01", "28000"})
  void testAccessStatesAreLoginOnly(final String sqlState) {
    assertTrue(handler.isLoginException(sqlState));
    assertFalse(handler.isNetworkException(sqlState));
  }

  /**
   * The Multi-AZ handler deliberately lists 28000 as a network error (a writer reboot reports it) and
   * not as an access error, so the precedence rule leaves that classification alone.
   */
  @Test
  void testMultiAzKeeps28000AsNetwork() {
    assertTrue(multiAzHandler.isNetworkException("28000"));
    assertFalse(multiAzHandler.isLoginException("28000"));
    assertTrue(multiAzHandler.isLoginException("28P01"));
    assertFalse(multiAzHandler.isNetworkException("28P01"));
    assertTrue(multiAzHandler.isNetworkException("08004"));
  }
}
