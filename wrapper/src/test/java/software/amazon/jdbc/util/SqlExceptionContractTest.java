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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.exceptions.SQLLoginException;
import software.amazon.jdbc.hostlistprovider.TopologyUnavailableSQLException;
import software.amazon.jdbc.plugin.ConnectionLifetimeFailedSQLException;
import software.amazon.jdbc.plugin.ConnectionLifetimeSQLException;
import software.amazon.jdbc.plugin.ConnectionLifetimeSuccessSQLException;
import software.amazon.jdbc.plugin.encryption.exception.IndependentConnectionException;
import software.amazon.jdbc.plugin.encryption.key.KeyManagementException;
import software.amazon.jdbc.plugin.encryption.metadata.MetadataException;
import software.amazon.jdbc.plugin.encryption.service.EncryptionException;
import software.amazon.jdbc.plugin.failover.FailoverFailedSQLException;
import software.amazon.jdbc.plugin.failover.FailoverSQLException;
import software.amazon.jdbc.plugin.failover.FailoverSuccessSQLException;
import software.amazon.jdbc.plugin.failover.TransactionStateUnknownSQLException;
import software.amazon.jdbc.plugin.failover.UnsupportedReaderHostSelectorStrategySQLException;
import software.amazon.jdbc.plugin.failover.XaFailoverNotSupportedSQLException;
import software.amazon.jdbc.plugin.readwritesplitting.ReadWriteSplittingSQLException;

class SqlExceptionContractTest {

  private static final Pattern CONSTRUCTOR =
      Pattern.compile("\\bnew\\s+([\\w.]+)\\s*\\(");
  private static final Pattern IMPORT =
      Pattern.compile("\\bimport\\s+([\\w.]+(?:\\.\\*)?)\\s*;");
  private static final Pattern CLASS_EXTENDS =
      Pattern.compile("\\bclass\\s+(\\w+)\\s+extends\\s+(\\w+)");
  private static final Set<String> EXPECTED_CUSTOM_SQL_EXCEPTION_TYPES =
      new HashSet<>(
          Arrays.asList(
              "ConnectionLifetimeFailedSQLException",
              "ConnectionLifetimeSQLException",
              "ConnectionLifetimeSuccessSQLException",
              "EncryptionException",
              "FailoverFailedSQLException",
              "FailoverSQLException",
              "FailoverSuccessSQLException",
              "IndependentConnectionException",
              "KeyManagementException",
              "MetadataException",
              "ReadWriteSplittingSQLException",
              "SQLLoginException",
              "TopologyUnavailableSQLException",
              "TransactionStateUnknownSQLException",
              "UnsupportedAlgorithmException",
              "UnsupportedReaderHostSelectorStrategySQLException",
              "XaFailoverNotSupportedSQLException"));

  @Test
  void sqlStateConstantsAreNonEmptyFiveCharacterValues() throws IllegalAccessException {
    for (final Field field : SqlState.class.getDeclaredFields()) {
      if (field.getType() != SqlState.class
          || !Modifier.isPublic(field.getModifiers())
          || !Modifier.isStatic(field.getModifiers())) {
        continue;
      }
      final String state = ((SqlState) field.get(null)).getState();
      assertFalse(state.isEmpty(), field.getName());
      assertEquals(5, state.length(), field.getName());
    }
  }

  @Test
  void factoryPreservesClassificationAndCause() {
    final IllegalStateException cause = new IllegalStateException("failure");
    final SQLException exception =
        SqlExceptionFactory.create(SqlState.INVALID_ATTRIBUTE_VALUE, "invalid setting", cause);

    assertEquals("HY024", exception.getSQLState());
    assertSame(cause, exception.getCause());
  }

  @Test
  void topologyUnavailableExceptionHasAStateWhenTheServerErrorHasNone() {
    final SQLException serverError = new SQLException("not supported", null, 1235);
    final TopologyUnavailableSQLException exception = new TopologyUnavailableSQLException(serverError);

    assertEquals("HY000", exception.getSQLState());
    assertEquals("HY000", exception.getServerSqlState());
    assertEquals(1235, exception.getErrorCode());
    assertSame(serverError, exception.getCause());
  }

  @Test
  void unsupportedReaderStrategyExceptionPinsStateAndPreservesCause() {
    final IllegalStateException cause = new IllegalStateException("failure");
    final UnsupportedReaderHostSelectorStrategySQLException withoutCause =
        new UnsupportedReaderHostSelectorStrategySQLException("unsupported strategy");
    final UnsupportedReaderHostSelectorStrategySQLException withCause =
        new UnsupportedReaderHostSelectorStrategySQLException("unsupported strategy", cause);

    assertEquals(
        SQLException.class,
        UnsupportedReaderHostSelectorStrategySQLException.class.getSuperclass());
    assertEquals("HY024", withoutCause.getSQLState());
    assertEquals("HY024", withCause.getSQLState());
    assertSame(cause, withCause.getCause());
  }

  @Test
  void factoryFallsBackWhenAnExistingStateIsEmpty() {
    final SQLException exception =
        SqlExceptionFactory.create(SqlState.FEATURE_NOT_SUPPORTED, "unsupported", "");

    assertEquals("0A000", exception.getSQLState());
  }

  @Test
  void jdkSqlExceptionSubtypeResolutionUsesAssignableTypes() {
    assertEquals(
        java.sql.SQLDataException.class,
        resolveJdkType("SQLDataException", new HashMap<>(), new ArrayList<>()));
    final Map<String, String> imports = new HashMap<>();
    imports.put("RowSetWarning", "javax.sql.rowset.RowSetWarning");
    assertEquals(
        javax.sql.rowset.RowSetWarning.class,
        resolveJdkType("RowSetWarning", imports, new ArrayList<>()));
    assertEquals(
        javax.sql.rowset.RowSetWarning.class,
        resolveJdkType(
            "RowSetWarning", new HashMap<>(), Arrays.asList("javax.sql.rowset")));
  }

  @Test
  void customExceptionsAlwaysCarrySqlState() {
    final IllegalStateException cause = new IllegalStateException("failure");
    final List<SQLException> exceptions =
        Arrays.asList(
            new SQLLoginException("login"),
            new IndependentConnectionException("connect", null),
            new ConnectionLifetimeSQLException("lifetime", null),
            new ConnectionLifetimeFailedSQLException(cause),
            new ConnectionLifetimeSuccessSQLException(),
            new FailoverSQLException("failover", null),
            new FailoverFailedSQLException("failover"),
            new FailoverSuccessSQLException(),
            new TransactionStateUnknownSQLException(),
            new XaFailoverNotSupportedSQLException(),
            new UnsupportedReaderHostSelectorStrategySQLException("unsupported strategy"),
            new ReadWriteSplittingSQLException("read/write"),
            new ReadWriteSplittingSQLException("read/write", ""),
            new KeyManagementException("key"),
            new MetadataException("metadata"),
            new EncryptionException("encryption"),
            new TopologyUnavailableSQLException(new SQLException("no function", "42883")),
            new TopologyUnavailableSQLException(
                "invalid query", "HY000", new SQLException("no table", "42S02")));

    for (final SQLException exception : exceptions) {
      assertFalse(exception.getSQLState().isEmpty(), exception.getClass().getName());
      assertEquals(5, exception.getSQLState().length(), exception.getClass().getName());
    }
    assertEquals("28000", exceptions.get(0).getSQLState());
    assertEquals("08001", exceptions.get(1).getSQLState());
    assertSame(cause, exceptions.get(3).getCause());
  }

  @Test
  void productionCustomSqlExceptionTypesMatchTheReviewedScope() throws IOException {
    final Map<String, String> superclasses = new HashMap<>();
    for (final Path sourceRoot : locateMainJavaRoots()) {
      try (Stream<Path> files = Files.walk(sourceRoot)) {
        files
            .filter(path -> path.toString().endsWith(".java"))
            .forEach(path -> findClassHierarchy(path, superclasses));
      }
    }

    final Set<String> sqlExceptionTypes = new HashSet<>();
    sqlExceptionTypes.add("SQLException");
    boolean changed;
    do {
      changed = false;
      for (final Map.Entry<String, String> entry : superclasses.entrySet()) {
        if (sqlExceptionTypes.contains(entry.getValue())) {
          changed |= sqlExceptionTypes.add(entry.getKey());
        }
      }
    } while (changed);
    sqlExceptionTypes.remove("SQLException");

    assertEquals(EXPECTED_CUSTOM_SQL_EXCEPTION_TYPES, sqlExceptionTypes);
  }

  @Test
  void productionCodeCentralizesJdkSqlExceptionConstruction() throws IOException {
    final List<String> directConstructions = new ArrayList<>();
    for (final Path sourceRoot : locateMainJavaRoots()) {
      try (Stream<Path> files = Files.walk(sourceRoot)) {
        files
            .filter(path -> path.toString().endsWith(".java"))
            .filter(
                path ->
                    !path.endsWith(
                        Paths.get(
                            "software", "amazon", "jdbc", "util", "SqlExceptionFactory.java")))
            .forEach(path -> findDirectConstructions(sourceRoot, path, directConstructions));
      }
    }

    assertTrue(
        directConstructions.isEmpty(),
        "Create JDK SQLExceptions through SqlExceptionFactory with an explicit SqlState: "
            + directConstructions);
  }

  private static void findClassHierarchy(
      final Path source, final Map<String, String> superclasses) {
    try {
      final String text = new String(Files.readAllBytes(source), StandardCharsets.UTF_8);
      final Matcher matcher = CLASS_EXTENDS.matcher(text);
      while (matcher.find()) {
        superclasses.put(matcher.group(1), matcher.group(2));
      }
    } catch (IOException e) {
      throw new IllegalStateException("Could not read " + source, e);
    }
  }

  private static void findDirectConstructions(
      final Path sourceRoot, final Path source, final List<String> directConstructions) {
    try {
      final String text = new String(Files.readAllBytes(source), StandardCharsets.UTF_8);
      final Map<String, String> imports = new HashMap<>();
      final List<String> wildcardImports = new ArrayList<>();
      final Matcher importMatcher = IMPORT.matcher(text);
      while (importMatcher.find()) {
        final String importedType = importMatcher.group(1);
        if (importedType.endsWith(".*")) {
          wildcardImports.add(importedType.substring(0, importedType.length() - 2));
        } else {
          imports.put(
              importedType.substring(importedType.lastIndexOf('.') + 1), importedType);
        }
      }
      final Matcher constructorMatcher = CONSTRUCTOR.matcher(text);
      while (constructorMatcher.find()) {
        final Class<?> constructedType =
            resolveJdkType(constructorMatcher.group(1), imports, wildcardImports);
        if (constructedType != null && SQLException.class.isAssignableFrom(constructedType)) {
          directConstructions.add(sourceRoot.relativize(source).toString());
          return;
        }
      }
    } catch (IOException e) {
      throw new IllegalStateException("Could not read " + source, e);
    }
  }

  private static Class<?> resolveJdkType(
      final String constructedType,
      final Map<String, String> imports,
      final List<String> wildcardImports) {
    if (constructedType.contains(".")) {
      return loadJdkType(constructedType);
    }
    if (imports.containsKey(constructedType)) {
      return loadJdkType(imports.get(constructedType));
    }
    final Class<?> javaSqlType = loadJdkType("java.sql." + constructedType);
    if (javaSqlType != null) {
      return javaSqlType;
    }
    for (final String importedPackage : wildcardImports) {
      final Class<?> importedType = loadJdkType(importedPackage + "." + constructedType);
      if (importedType != null) {
        return importedType;
      }
    }
    return null;
  }

  private static Class<?> loadJdkType(final String qualifiedType) {
    if (!qualifiedType.startsWith("java.") && !qualifiedType.startsWith("javax.")) {
      return null;
    }
    try {
      return Class.forName(qualifiedType);
    } catch (ClassNotFoundException e) {
      return null;
    }
  }

  private static List<Path> locateMainJavaRoots() {
    Path candidate = Paths.get("").toAbsolutePath();
    for (int i = 0; i < 5 && candidate != null; i++) {
      final Path moduleMain = candidate.resolve("wrapper").resolve("src").resolve("main");
      if (Files.isDirectory(moduleMain.resolve("java"))) {
        return existingSourceRoots(moduleMain);
      }
      final Path main = candidate.resolve("src").resolve("main");
      if (Files.isDirectory(
          main.resolve("java").resolve("software").resolve("amazon").resolve("jdbc"))) {
        return existingSourceRoots(main);
      }
      candidate = candidate.getParent();
    }
    throw new IllegalStateException(
        "Could not locate wrapper production sources from " + Paths.get("").toAbsolutePath());
  }

  private static List<Path> existingSourceRoots(final Path main) {
    final List<Path> roots = new ArrayList<>();
    for (final String sourceSet : Arrays.asList("java", "java17")) {
      final Path root = main.resolve(sourceSet);
      if (Files.isDirectory(root)) {
        roots.add(root);
      }
    }
    return roots;
  }
}
