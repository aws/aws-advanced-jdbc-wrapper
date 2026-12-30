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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.sql.SQLException;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Each topology dialect names the SQLStates that a server returns when it lacks what that dialect's topology query
 * reads, or when it does not support the query. The states for a missing object are the ones a real PostgreSQL 16 and
 * MySQL 8.0 server returned for each query; 0A000 and error code 1235 are what a cluster group router returns.
 */
class TopologyQueryUnsupportedTest {

  static Stream<Arguments> unsupported() {
    return Stream.of(
        arguments(named("AuroraPg", new AuroraPgDialect()), "42883"),
        arguments(named("AuroraPg", new AuroraPgDialect()), "0A000"),
        arguments(named("GlobalAuroraPg", new GlobalAuroraPgDialect()), "42883"),
        arguments(named("GlobalAuroraPg", new GlobalAuroraPgDialect()), "0A000"),
        arguments(named("MultiAzClusterPg", new MultiAzClusterPgDialect()), "42883"),
        arguments(named("MultiAzClusterPg", new MultiAzClusterPgDialect()), "3F000"),
        arguments(named("MultiAzClusterPg", new MultiAzClusterPgDialect()), "0A000"),
        arguments(named("AuroraMysql", new AuroraMysqlDialect()), "42S02"),
        arguments(named("GlobalAuroraMysql", new GlobalAuroraMysqlDialect()), "42S02"),
        arguments(named("MultiAzClusterMysql", new MultiAzClusterMysqlDialect()), "42S02"));
  }

  static Stream<Arguments> otherErrors() {
    return Stream.of(
        arguments(named("AuroraPg", new AuroraPgDialect()), "42501"),
        arguments(named("AuroraPg", new AuroraPgDialect()), "08006"),
        // The Aurora query reads no schema that can be missing, so 3F000 is not one of its states.
        arguments(named("AuroraPg", new AuroraPgDialect()), "3F000"),
        arguments(named("AuroraPg", new AuroraPgDialect()), "42S02"),
        arguments(named("AuroraMysql", new AuroraMysqlDialect()), "42883"),
        arguments(named("AuroraMysql", new AuroraMysqlDialect()), "42000"));
  }

  static Stream<Arguments> mysqlDialects() {
    return Stream.of(
        arguments(named("AuroraMysql", new AuroraMysqlDialect())),
        arguments(named("GlobalAuroraMysql", new GlobalAuroraMysqlDialect())),
        arguments(named("MultiAzClusterMysql", new MultiAzClusterMysqlDialect())));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("unsupported")
  void namesTheErrorOfAServerWithoutTopology(final TopologyDialect dialect, final String sqlState) {
    assertTrue(dialect.isTopologyQueryUnsupported(new SQLException("server error", sqlState)));
  }

  /** MySQL sends 42000 for an unsupported query and for a syntax error, so only the error code tells them apart. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("mysqlDialects")
  void tellsAnUnsupportedMysqlQueryFromASyntaxError(final TopologyDialect dialect) {
    assertTrue(dialect.isTopologyQueryUnsupported(new SQLException("not supported", "42000", 1235)));
    assertFalse(dialect.isTopologyQueryUnsupported(new SQLException("syntax error", "42000", 1064)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("otherErrors")
  void leavesOtherErrorsAlone(final TopologyDialect dialect, final String sqlState) {
    assertFalse(dialect.isTopologyQueryUnsupported(new SQLException("server error", sqlState)));
  }
}
