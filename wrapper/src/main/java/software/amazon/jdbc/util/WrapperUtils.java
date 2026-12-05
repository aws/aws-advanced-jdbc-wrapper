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

import java.io.InputStream;
import java.io.Reader;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLData;
import java.sql.SQLException;
import java.sql.SQLInput;
import java.sql.SQLOutput;
import java.sql.SQLType;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.ConnectionBoundObject;
import software.amazon.jdbc.ConnectionPluginManager;
import software.amazon.jdbc.JdbcCallable;
import software.amazon.jdbc.JdbcMethod;
import software.amazon.jdbc.JdbcRunnable;
import software.amazon.jdbc.Rebindable;
import software.amazon.jdbc.exceptions.SnapshotStateException;
import software.amazon.jdbc.util.SqlExceptionFactory;
import software.amazon.jdbc.util.SqlState;
import software.amazon.jdbc.util.telemetry.TelemetryContext;
import software.amazon.jdbc.util.telemetry.TelemetryFactory;
import software.amazon.jdbc.util.telemetry.TelemetryTraceLevel;
import software.amazon.jdbc.wrapper.ArrayWrapper;
import software.amazon.jdbc.wrapper.ArrayWrapperFactory;
import software.amazon.jdbc.wrapper.BlobWrapper;
import software.amazon.jdbc.wrapper.BlobWrapperFactory;
import software.amazon.jdbc.wrapper.CallableStatementWrapper;
import software.amazon.jdbc.wrapper.CallableStatementWrapperFactory;
import software.amazon.jdbc.wrapper.ClobWrapper;
import software.amazon.jdbc.wrapper.ClobWrapperFactory;
import software.amazon.jdbc.wrapper.ConnectionWrapper;
import software.amazon.jdbc.wrapper.DatabaseMetaDataWrapper;
import software.amazon.jdbc.wrapper.DatabaseMetaDataWrapperFactory;
import software.amazon.jdbc.wrapper.NClobWrapper;
import software.amazon.jdbc.wrapper.NClobWrapperFactory;
import software.amazon.jdbc.wrapper.ParameterMetaDataWrapper;
import software.amazon.jdbc.wrapper.ParameterMetaDataWrapperFactory;
import software.amazon.jdbc.wrapper.PreparedStatementWrapper;
import software.amazon.jdbc.wrapper.PreparedStatementWrapperFactory;
import software.amazon.jdbc.wrapper.RefWrapper;
import software.amazon.jdbc.wrapper.RefWrapperFactory;
import software.amazon.jdbc.wrapper.ResultSetMetaDataWrapper;
import software.amazon.jdbc.wrapper.ResultSetMetaDataWrapperFactory;
import software.amazon.jdbc.wrapper.ResultSetWrapper;
import software.amazon.jdbc.wrapper.ResultSetWrapperFactory;
import software.amazon.jdbc.wrapper.SQLDataWrapper;
import software.amazon.jdbc.wrapper.SQLDataWrapperFactory;
import software.amazon.jdbc.wrapper.SQLInputWrapper;
import software.amazon.jdbc.wrapper.SQLInputWrapperFactory;
import software.amazon.jdbc.wrapper.SQLOutputWrapper;
import software.amazon.jdbc.wrapper.SQLOutputWrapperFactory;
import software.amazon.jdbc.wrapper.SQLTypeWrapper;
import software.amazon.jdbc.wrapper.SQLTypeWrapperFactory;
import software.amazon.jdbc.wrapper.SavepointWrapper;
import software.amazon.jdbc.wrapper.SavepointWrapperFactory;
import software.amazon.jdbc.wrapper.StatementWrapper;
import software.amazon.jdbc.wrapper.StatementWrapperFactory;
import software.amazon.jdbc.wrapper.StructWrapper;
import software.amazon.jdbc.wrapper.StructWrapperFactory;
import software.amazon.jdbc.wrapper.WrapperFactory;

public class WrapperUtils {

  private static final Logger LOGGER = Logger.getLogger(WrapperUtils.class.getName());

  private static final String BLANK = "(blank)";
  private static final DateTimeFormatter EVENT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
      .withZone(ZoneId.of("UTC"));

  private static final ConcurrentMap<Class<?>, Boolean> isJdbcInterfaceCache =
      new ConcurrentHashMap<>();

  private static final Map<Class<?>, WrapperFactory> availableWrappers =
      new HashMap<Class<?>, WrapperFactory>() {
        {
          put(CallableStatement.class, new CallableStatementWrapperFactory());
          put(PreparedStatement.class, new PreparedStatementWrapperFactory());
          put(Statement.class, new StatementWrapperFactory());
          put(ResultSet.class, new ResultSetWrapperFactory());
          put(Array.class, new ArrayWrapperFactory());
          put(Blob.class, new BlobWrapperFactory());
          put(NClob.class, new NClobWrapperFactory());
          put(Clob.class, new ClobWrapperFactory());
          put(Ref.class, new RefWrapperFactory());
          put(Struct.class, new StructWrapperFactory());
          put(Savepoint.class, new SavepointWrapperFactory());
          put(DatabaseMetaData.class, new DatabaseMetaDataWrapperFactory());
          put(ParameterMetaData.class, new ParameterMetaDataWrapperFactory());
          put(ResultSetMetaData.class, new ResultSetMetaDataWrapperFactory());
          put(SQLData.class, new SQLDataWrapperFactory());
          put(SQLInput.class, new SQLInputWrapperFactory());
          put(SQLOutput.class, new SQLOutputWrapperFactory());
          put(SQLType.class, new SQLTypeWrapperFactory());
        }
      };

  private static final Set<Class<?>> allWrapperClasses = new HashSet<Class<?>>() {
    {
      add(ArrayWrapper.class);
      add(BlobWrapper.class);
      add(CallableStatementWrapper.class);
      add(ClobWrapper.class);
      add(ConnectionWrapper.class); // additional
      add(DatabaseMetaDataWrapper.class);
      add(NClobWrapper.class);
      add(ParameterMetaDataWrapper.class);
      add(PreparedStatementWrapper.class);
      add(RefWrapper.class);
      add(ResultSetMetaDataWrapper.class);
      add(ResultSetWrapper.class);
      add(SavepointWrapper.class);
      add(SQLDataWrapper.class);
      add(SQLInputWrapper.class);
      add(SQLOutputWrapper.class);
      add(SQLTypeWrapper.class);
      add(StatementWrapper.class);
      add(StructWrapper.class);
    }
  };

  public static final Set<Class<?>> skipWrappingForClasses = new HashSet<Class<?>>() {
    {
      add(Boolean.class);
      add(String.class);
      add(Float.class);
      add(Integer.class);
      add(BigDecimal.class);
      add(Double.class);
      add(Date.class);
      add(Long.class);
      add(Object.class);
      add(Short.class);
      add(Timer.class);
      add(URL.class);
    }
  };

  private enum SnapshotStateInjectionType { INJECT_TO_MESSAGE, ADD_SUPPRESSED_EXCEPTION }

  private static final boolean isSnapshotStateEnabled;
  private static final SnapshotStateInjectionType snapshotStateInjectionType;

  static {
    isSnapshotStateEnabled = Boolean.parseBoolean(
        System.getProperty("aws.jdbc.config.exception.context.enabled", "true"));
    snapshotStateInjectionType = Enum.valueOf(SnapshotStateInjectionType.class,
        System.getProperty("aws.jdbc.config.exception.context.injection.type", "ADD_SUPPRESSED_EXCEPTION"));
  }

  public static final Set<String> skipWrappingForPackages = new HashSet<>();

  public static <E extends Exception> void runWithPlugins(
      final Class<E> exceptionClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcRunnable<E> jdbcMethodFunc,
      final @Nullable Object... jdbcMethodArgs)
      throws E {

    executeWithPlugins(
        Void.TYPE,
        exceptionClass,
        connectionWrapper,
        pluginManager,
        methodInvokeOn,
        jdbcMethod,
        () -> {
          jdbcMethodFunc.call();
          return null;
        },
        jdbcMethodArgs);
  }

  /**
   * Runs a method that does not throw a checked exception through the plugin pipeline. There is no
   * bound object, so no stale-object check can be performed; a {@link JdbcMethod} declared with
   * {@code checkBoundedConnection} must use {@link #executeWithPluginsWithBoundObject} instead, which
   * is asserted at runtime while assertions are enabled.
   *
   * @param resultClass       the expected result type
   * @param connectionWrapper the wrapper connection the call belongs to
   * @param pluginManager     the plugin manager driving the pipeline
   * @param methodInvokeOn    the target object the method is invoked on
   * @param jdbcMethod        the JDBC method being invoked
   * @param jdbcMethodFunc    the call to the target JDBC method
   * @param jdbcMethodArgs    the arguments passed to the JDBC method
   * @param <T>               the result type
   * @return the (possibly wrapped) result of the JDBC method
   */
  public static <T> T executeWithPlugins(
      final Class<T> resultClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, RuntimeException> jdbcMethodFunc,
      final @Nullable Object... jdbcMethodArgs) {

    assertBoundObjectSupplied(jdbcMethod, null);

    if (jdbcMethod.shouldLockConnection) {
      pluginManager.lock();
    }
    TelemetryFactory telemetryFactory = pluginManager.getTelemetryFactory();
    TelemetryContext context =
        telemetryFactory.openTelemetryContext(jdbcMethod.methodName, TelemetryTraceLevel.TOP_LEVEL);

    try {
      if (context != null) {
        context.setAttribute("jdbcCall", jdbcMethod.methodName);
      }

      connectionWrapper.getServicesContainer().getPluginManagerService().resetCallContext();

      final T result =
          pluginManager.execute(
              resultClass,
              RuntimeException.class,
              methodInvokeOn,
              jdbcMethod,
              jdbcMethodFunc,
              jdbcMethodArgs);

      if (context != null) {
        context.setSuccess(true);
      }

      try {
        if (jdbcMethod.wrapResults) {
          return wrapNonNullResult(resultClass, result, connectionWrapper, pluginManager);
        } else {
          return result;
        }
      } catch (final InstantiationException e) {
        if (context != null) {
          context.setSuccess(false);
        }
        throw e;
      }
    } catch (RuntimeException runtimeException) {
      throw runtimeException;
    } catch (Throwable throwable) {
      throw WrapperUtils.wrapExceptionIfNeeded(
          RuntimeException.class,
          WrapperUtils.extendWithContext(throwable, connectionWrapper.getServicesContainer()));
    } finally {
      if (jdbcMethod.shouldLockConnection) {
        pluginManager.unlock();
      }
      if (context != null) {
        context.closeContext();
      }
    }
  }

  public static <T, E extends Exception> T executeWithPlugins(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object... jdbcMethodArgs)
      throws E {
    return doExecuteWithPlugins(resultClass, exceptionClass, connectionWrapper, pluginManager,
        methodInvokeOn, jdbcMethod, jdbcMethodFunc, null, null, jdbcMethodArgs);
  }

  /**
   * Variant of {@link #executeWithPlugins} for a method invoked on an object bound to a connection.
   * The {@code boundObject} is the invoking wrapper itself; it carries the connection generation
   * recorded when it was created, which lets this method reject an object left over from a connection
   * that has since been swapped out. Must be used by every {@link JdbcMethod} declared with
   * {@code checkBoundedConnection}; other methods can use {@link #executeWithPlugins}.
   *
   * @param resultClass       the expected result type
   * @param exceptionClass    the checked exception type the JDBC method may throw
   * @param connectionWrapper the wrapper connection the call belongs to
   * @param pluginManager     the plugin manager driving the pipeline
   * @param boundObject       the invoking wrapper, carrying its connection generation
   * @param methodInvokeOn    the target object the method is invoked on
   * @param jdbcMethod        the JDBC method being invoked
   * @param jdbcMethodFunc    the call to the target JDBC method
   * @param jdbcMethodArgs    the arguments passed to the JDBC method
   * @param <T>               the result type
   * @param <E>               the checked exception type
   * @return the (possibly wrapped) result of the JDBC method
   * @throws E if the JDBC method or a plugin throws it
   */
  public static <T, E extends Exception> T executeWithPluginsWithBoundObject(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final ConnectionBoundObject boundObject,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Object... jdbcMethodArgs)
      throws E {
    return doExecuteWithPlugins(resultClass, exceptionClass, connectionWrapper, pluginManager,
        methodInvokeOn, jdbcMethod, jdbcMethodFunc, boundObject, null, jdbcMethodArgs);
  }

  /**
   * Variant of {@link #executeWithPlugins} that publishes a {@link Rebindable} handle (the invoking
   * statement wrapper) on the per-call {@link software.amazon.jdbc.PluginCallContext}, so a plugin
   * can rebind a bound plain {@code Statement} to a routed connection. Used only by the statement
   * execute-with-SQL methods that support rerouting. The same handle is the bound object of the call
   * (see {@link #executeWithPluginsWithBoundObject}), since a {@link Rebindable} is bound to the
   * connection its target statement was created on.
   *
   * @param resultClass       the expected result type
   * @param exceptionClass    the checked exception type the JDBC method may throw
   * @param connectionWrapper the wrapper connection the call belongs to
   * @param pluginManager     the plugin manager driving the pipeline
   * @param methodInvokeOn    the target object the method is invoked on
   * @param jdbcMethod        the JDBC method being invoked
   * @param jdbcMethodFunc    the call to the target JDBC method
   * @param rebindHandle      the invoking statement wrapper, published for the call, or
   *                          {@code null} when rebinding is not enabled for it
   * @param jdbcMethodArgs    the arguments passed to the JDBC method
   * @param <T>               the result type
   * @param <E>               the checked exception type
   * @return the (possibly wrapped) result of the JDBC method
   * @throws E if the JDBC method or a plugin throws it
   */
  public static <T, E extends Exception> T executeWithPluginsWithRebindHandle(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable Rebindable rebindHandle,
      final @Nullable Object... jdbcMethodArgs)
      throws E {
    return doExecuteWithPlugins(resultClass, exceptionClass, connectionWrapper, pluginManager,
        methodInvokeOn, jdbcMethod, jdbcMethodFunc, rebindHandle, rebindHandle, jdbcMethodArgs);
  }

  /**
   * Fails fast when a method declared with {@code checkBoundedConnection} is routed through a call
   * path that carries no bound object, because {@link #checkNotStale} would then silently skip the
   * check and a stale object would go undetected. Enforced with an assertion: it fails the build in
   * tests (Gradle enables assertions for test tasks) and is a no-op in production, so no working
   * application starts failing on an upgrade. Must be called before the connection lock is taken so
   * a failing assertion cannot leak the lock.
   */
  private static void assertBoundObjectSupplied(
      final JdbcMethod jdbcMethod, final @Nullable ConnectionBoundObject boundObject) {
    // The message is only built when the assertion fails, so the lookup costs nothing on a normal
    // call, and nothing at all when assertions are disabled.
    assert !jdbcMethod.shouldLockConnection
        || !jdbcMethod.checkBoundedConnection
        || boundObject != null
        : Messages.get("WrapperUtils.missingBoundObject", new Object[] {jdbcMethod.methodName});
  }

  /**
   * Rejects a method invoked on a wrapper object that was created against a connection which has
   * since been replaced (by failover or read/write splitting), because such an object is bound to the
   * previous session.
   *
   * <p>Staleness is decided by the internal connection the object recorded when it was created, not
   * by the connection the target driver reports for the underlying object. A driver-reported binding
   * produces false positives whenever the wrapper's current connection is a pooled or logical handle
   * wrapping the physical connection the driver reports: {@code Array#getResultSet} builds its result
   * set on the physical connection, and a pooled XA connection hands out statements bound to the
   * physical session rather than to the logical handle. Both are the same session, so they must not
   * be rejected. It also avoids calling into the target driver ({@code Statement.getConnection()} can
   * block) on every guarded invocation.
   */
  private static void checkNotStale(
      final ConnectionWrapper connectionWrapper,
      final @Nullable ConnectionBoundObject boundObject,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod) throws SQLException {

    if (boundObject == null
        || !jdbcMethod.shouldLockConnection
        || !jdbcMethod.checkBoundedConnection) {
      return;
    }

    if (boundObject.getCreatedOnConnection() != connectionWrapper.getCurrentConnection()) {
      throw SqlExceptionFactory.create(SqlState.GENERAL_ERROR, Messages.get(
          "ConnectionPluginManager.invokedAgainstOldConnection", new Object[]{methodInvokeOn}));
    }
  }

  private static <T, E extends Exception> T doExecuteWithPlugins(
      final Class<T> resultClass,
      final Class<E> exceptionClass,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager,
      final Object methodInvokeOn,
      final JdbcMethod jdbcMethod,
      final JdbcCallable<T, E> jdbcMethodFunc,
      final @Nullable ConnectionBoundObject boundObject,
      final @Nullable Rebindable rebindHandle,
      final @Nullable Object... jdbcMethodArgs)
      throws E {

    assertBoundObjectSupplied(jdbcMethod, boundObject);

    if (jdbcMethod.shouldLockConnection) {
      pluginManager.lock();
    }
    TelemetryFactory telemetryFactory = pluginManager.getTelemetryFactory();
    TelemetryContext context =
        telemetryFactory.openTelemetryContext(jdbcMethod.methodName, TelemetryTraceLevel.TOP_LEVEL);

    try {
      if (context != null) {
        context.setAttribute("jdbcCall", jdbcMethod.methodName);
      }

      connectionWrapper.getServicesContainer().getPluginManagerService().resetCallContext();

      // Publish the rebind handle after the reset so a plugin can rebind a bound plain Statement.
      if (rebindHandle != null) {
        connectionWrapper.getServicesContainer().getPluginService().getCallContext()
            .setRebindHandle(rebindHandle);
      }

      checkNotStale(connectionWrapper, boundObject, methodInvokeOn, jdbcMethod);

      final T result =
          pluginManager.execute(resultClass,
              exceptionClass,
              methodInvokeOn,
              jdbcMethod,
              jdbcMethodFunc,
              jdbcMethodArgs);

      if (context != null) {
        context.setSuccess(true);
      }

      if (jdbcMethod.wrapResults) {
        try {
          return wrapNonNullResult(resultClass, result, connectionWrapper, pluginManager);
        } catch (final InstantiationException e) {
          if (context != null) {
            context.setSuccess(false);
          }
          throw e;
        }
      } else {
        return result;
      }

    } catch (RuntimeException runtimeException) {
      throw runtimeException;
    } catch (Throwable throwable) {
      throw WrapperUtils.wrapExceptionIfNeeded(
          exceptionClass,
          WrapperUtils.extendWithContext(throwable, connectionWrapper.getServicesContainer()));
    } finally {
      if (jdbcMethod.shouldLockConnection) {
        pluginManager.unlock();
      }
      if (context != null) {
        context.closeContext();
      }
    }
  }

  /**
   * Wraps a non-null result via {@link #wrapWithProxyIfNeeded}. Callers invoke this only when the
   * result is known to be non-null (the value comes from {@link ConnectionPluginManager#execute},
   * which returns a non-null value). {@code wrapWithProxyIfNeeded} preserves non-nullness for a
   * non-null input - its only {@code null} return is the {@code toProxy == null} guard - so the
   * declared {@code @Nullable} return type cannot actually be {@code null} here. The nullness
   * checker cannot express "preserves non-nullness" for a type variable whose bound is
   * {@code @Nullable Object}, hence the localized suppression.
   */
  @SuppressWarnings("nullness")
  private static <T> T wrapNonNullResult(
      final Class<T> resultClass,
      final T toProxy,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager) throws InstantiationException {
    return wrapWithProxyIfNeeded(resultClass, toProxy, connectionWrapper, pluginManager);
  }

  public static @Nullable <T> T wrapWithProxyIfNeeded(
      final Class<T> resultClass,
      final @Nullable T toProxy,
      final ConnectionWrapper connectionWrapper,
      final ConnectionPluginManager pluginManager) throws InstantiationException {
    if (toProxy == null) {
      return null;
    }

    final Class<?> toProxyClass = toProxy.getClass();

    // Exceptional case
    if (skipWrappingForClasses.contains(toProxyClass)
        || toProxy instanceof RowId
        || toProxy instanceof SQLXML
        || toProxy instanceof InputStream
        || toProxy instanceof Reader) {
      return toProxy;
    }

    if (allWrapperClasses.contains(toProxy.getClass())) {
      return toProxy;
    }

    Class<?> effectiveResultClass = resultClass;

    if (resultClass == Statement.class) {
      // Statement class is a special case since it has subclasses like PreparedStatement and CallableStatement.
      // We need to choose the best result class based on actual toProxy object.

      // Order of the following if-statements is important!
      if (toProxy instanceof CallableStatement) {
        effectiveResultClass = CallableStatement.class;
      } else if (toProxy instanceof PreparedStatement) {
        effectiveResultClass = PreparedStatement.class;
      }
    }

    WrapperFactory wrapperFactory = availableWrappers.get(effectiveResultClass);

    if (wrapperFactory != null) {
      return resultClass.cast(wrapperFactory.getInstance(toProxy, connectionWrapper, pluginManager));
    }

    for (final Class<?> iface : toProxy.getClass().getInterfaces()) {
      if (isJdbcInterface(iface)) {
        wrapperFactory = availableWrappers.get(iface);
        if (wrapperFactory != null) {
          return resultClass.cast(wrapperFactory.getInstance(toProxy, connectionWrapper, pluginManager));
        }
      }
    }

    final Package toProxyPackage = toProxyClass.getPackage();
    if (toProxyPackage != null && skipWrappingForPackages.contains(toProxyPackage.getName())) {
      return toProxy;
    }
    if (isJdbcInterface(toProxy.getClass())) {
      throw new RuntimeException(
          Messages.get(
              "WrapperUtils.noWrapperClassExists",
              new Object[] {toProxy.getClass().getName()}));
    }

    return toProxy;
  }

  /**
   * Check whether the given package is a JDBC package.
   *
   * @param packageName the name of the package to analyze
   * @return true if the given package is a JDBC package
   */
  public static boolean isJdbcPackage(final @Nullable String packageName) {
    return packageName != null
        && (packageName.startsWith("java.sql")
        || packageName.startsWith("javax.sql")
        || packageName.startsWith("org.postgresql"));
  }

  /**
   * Check whether the given class implements a JDBC interface defined in a JDBC package. See {@link
   * #isJdbcPackage(String)} Calls to this function are cached for improved efficiency.
   *
   * @param clazz the class to analyze
   * @return true if the given class implements a JDBC interface
   */
  public static boolean isJdbcInterface(final Class<?> clazz) {
    if (isJdbcInterfaceCache.containsKey(clazz)) {
      return (isJdbcInterfaceCache.get(clazz));
    }

    if (clazz.isInterface()) {
      try {
        final Package classPackage = clazz.getPackage();
        if (classPackage != null && isJdbcPackage(classPackage.getName())) {
          isJdbcInterfaceCache.putIfAbsent(clazz, true);
          return true;
        }
      } catch (final Exception ex) {
        // Ignore any exceptions since they're caused by runtime-generated classes, or due to class
        // load issues.
      }
    }

    for (final Class<?> iface : clazz.getInterfaces()) {
      if (isJdbcInterface(iface)) {
        isJdbcInterfaceCache.putIfAbsent(clazz, true);
        return true;
      }
    }

    if (clazz.getSuperclass() != null && isJdbcInterface(clazz.getSuperclass())) {
      isJdbcInterfaceCache.putIfAbsent(clazz, true);
      return true;
    }

    isJdbcInterfaceCache.putIfAbsent(clazz, false);
    return false;
  }

  public static <T> T createInstance(
      final Class<?> classToInstantiate,
      final Class<T> resultClass,
      final Class<?> @Nullable [] constructorArgClasses,
      final Object... constructorArgs)
      throws InstantiationException {

    if (classToInstantiate == null) {
      throw new IllegalArgumentException("classToInstantiate");
    }

    if (resultClass == null) {
      throw new IllegalArgumentException("resultClass");
    }

    // Reject before any code of the target class (static initializer or constructor) can run.
    if (!resultClass.isAssignableFrom(classToInstantiate)) {
      throw new InstantiationException(
          Messages.get(
              "WrapperUtils.classNotAssignable",
              new Object[] {classToInstantiate.getName(), resultClass.getName()}));
    }

    try {
      if (constructorArgClasses == null
          || constructorArgClasses.length == 0
          || constructorArgs == null
          || constructorArgs.length == 0) {
        // Class.newInstance() returns a genuinely non-null instance (or throws); the
        // @Nullable result of Class.cast comes from its null-in/null-out contract only.
        return Objects.requireNonNull(resultClass.cast(classToInstantiate.newInstance()));
      }

      final Constructor<?> constructor = classToInstantiate.getConstructor(constructorArgClasses);
      return Objects.requireNonNull(resultClass.cast(constructor.newInstance(constructorArgs)));
    } catch (final Exception e) {
      throw new InstantiationException(
          Messages.get(
              "WrapperUtils.failedToInitializeClass",
              new Object[] {classToInstantiate.getName()}));
    }
  }

  public static <T> T createInstance(
      final @Nullable String className, final Class<T> resultClass, final Object... constructorArgs)
      throws InstantiationException {

    if (StringUtils.isNullOrEmpty(className)) {
      throw new IllegalArgumentException("className");
    }

    if (resultClass == null) {
      throw new IllegalArgumentException("resultClass");
    }

    final Class<?> loaded;
    try {
      // initialize=false: load and link only. The static initializer must not run until the
      // type check in the Class overload has passed. WrapperUtils' own class loader is the one
      // the previous Class.forName(className) resolved against, so lookup semantics are unchanged.
      loaded = Class.forName(className, false, WrapperUtils.class.getClassLoader());
    } catch (final Exception e) {
      throw new InstantiationException(
          Messages.get(
              "WrapperUtils.failedToInitializeClass",
              new Object[] {className}));
    }

    return createInstance(loaded, resultClass, null, constructorArgs);
  }

  public static @Nullable Object getFieldValue(@Nullable Object target, final String accessor) {
    if (target == null) {
      return null;
    }

    final List<String> fieldNames = StringUtils.split(accessor, "\\.", true);
    Class<?> targetClass = target.getClass();

    for (final String fieldName : fieldNames) {
      Field field = null;
      while (targetClass != null && field == null) {
        try {
          field = targetClass.getDeclaredField(fieldName);
        } catch (final Exception ex) {
          // try parent class
          targetClass = targetClass.getSuperclass();
        }
      }

      if (field == null) {
        return null; // field not found
      }

      if (!field.isAccessible()) {
        field.setAccessible(true);
      }

      final Object fieldValue;
      try {
        fieldValue = field.get(target);
      } catch (final Exception ex) {
        return null;
      }

      if (fieldValue == null) {
        return null;
      }

      target = fieldValue;
      targetClass = target.getClass();
    }

    return target;
  }

  /**
   * Check if the throwable is an instance of the given exception and throw it as the required
   * exception class, otherwise throw it as a runtime exception.
   *
   * @param exceptionClass The exception class the exception is expected to be
   * @param exception      The exception that occurred while invoking the given method
   * @param <E>            The exception class the exception is expected to be
   * @return an exception indicating the failure that occurred while invoking the given method
   */
  public static <E extends Exception> E wrapExceptionIfNeeded(final Class<E> exceptionClass,
                                                              final Throwable exception) {
    if (exceptionClass.isAssignableFrom(exception.getClass())) {
      return exceptionClass.cast(exception);
    }

    // wrap in an expected exception type
    E result;
    try {
      result = createInstance(
          exceptionClass,
          exceptionClass,
          new Class<?>[] {Throwable.class},
          exception);
    } catch (InstantiationException e) {
      throw new RuntimeException(e);
    }

    return exceptionClass.cast(result);
  }

  public static <E extends Throwable> E extendWithContext(
      @NonNull E throwable,
      @Nullable FullServicesContainer servicesContainer) {

    if (servicesContainer == null || !isSnapshotStateEnabled) {
      return throwable;
    }

    String snapshotState = collectState(servicesContainer);
    String latestEvents = collectLatestEvents(servicesContainer);
    String context = String.format("\nState snapshot: %sLatest events:%s",
        StringUtils.isNullOrEmpty(snapshotState) ? BLANK + "\n" : "\n" + snapshotState,
        StringUtils.isNullOrEmpty(latestEvents) ? BLANK : "\n" + latestEvents);

    switch (snapshotStateInjectionType) {
      case INJECT_TO_MESSAGE:
        return injectToMessage(throwable, context);
      case ADD_SUPPRESSED_EXCEPTION:
        return injectAsSuppressedException(throwable, context);
      default:
        throw new IllegalArgumentException(
            "Unknown SnapshotStateInjectionType " + snapshotStateInjectionType, throwable);
    }
  }

  /**
   * Inject context information directly to the exception message.
   *
   * @param throwable   the exception to inject context to
   * @param context     the context to inject
   * @param <E>         exception type
   * @return            the same exception with injected context
   */
  @SuppressWarnings("unchecked")
  private static <E extends Throwable> E injectToMessage(
      @NonNull E throwable, @NonNull String context) {

    final String message = throwable.getMessage();
    final String messageWithContext = StringUtils.isNullOrEmpty(message)
        ? context
        : message + context;

    boolean contextUpdated = false;
    try {
      Field f = Throwable.class.getDeclaredField("detailMessage");
      f.setAccessible(true);
      f.set(throwable, messageWithContext);

      String updatedMessage = throwable.getMessage();
      contextUpdated = (updatedMessage != null
          && (message == null || updatedMessage.contains(message))
          && updatedMessage.contains(context));
    } catch (IllegalAccessException | NoSuchFieldException e) {
      // do nothing
    }

    if (contextUpdated) {
      return throwable;
    }

    // Try to instantiate a new exception instance with the original exception message and context information.
    try {
      return createInstance(
          throwable.getClass(),
          (Class<E>) throwable.getClass(),
          new Class[]{String.class, Throwable.class},
          messageWithContext,
          throwable);
    } catch (InstantiationException e) {
      LOGGER.log(Level.WARNING,
          e,
          () -> Messages.get(
            "WrapperUtils.failedToInjectContext",
            new Object[] {throwable.getClass().getName()}));
    }
    return throwable;
  }

  /**
   * Inject context information as suppressed exception.
   *
   * @param throwable   the exception to inject context to
   * @param context     the context to inject
   * @param <E>         exception type
   * @return            the same exception with injected context
   */
  private static <E extends Throwable> E injectAsSuppressedException(
      @NonNull E throwable, @NonNull String context) {

    if (StringUtils.isNullOrEmpty(context)) {
      return throwable;
    }

    final SnapshotStateException snapshotStateException = new SnapshotStateException(context);
    throwable.addSuppressed(snapshotStateException);

    return throwable;
  }

  private static String collectState(@NonNull FullServicesContainer servicesContainer) {
    List<Pair<String, Object>> state = new ArrayList<>();

    addSnapshotState(state, "pluginService", servicesContainer.getPluginService());
    addSnapshotState(state, "pluginManager", servicesContainer.getConnectionPluginManager());
    addSnapshotState(state, "storageService", servicesContainer.getStorageService());
    addSnapshotState(state, "monitorService", servicesContainer.getMonitorService());

    return renderState(state, 1);
  }

  private static String collectLatestEvents(@NonNull FullServicesContainer servicesContainer) {
    List<Pair<String, Object>> state = new ArrayList<>();
    addImportantEvents(state, servicesContainer);
    return renderState(state, 1);
  }

  private static void addImportantEvents(List<Pair<String, Object>> parent, FullServicesContainer servicesContainer) {
    List<ImportantEventService.ImportantEvent> allEvents = new ArrayList<>();

    ImportantEventService connectionEvents = servicesContainer.getImportantEventService();
    if (connectionEvents != null) {
      allEvents.addAll(connectionEvents.getEvents());
    }

    if (DriverImportantEventService.getInstance() != servicesContainer.getImportantEventService()) {
      allEvents.addAll(DriverImportantEventService.getInstance().getEvents());
    }

    if (allEvents.isEmpty()) {
      return;
    }

    allEvents.add(new ImportantEventService.ImportantEvent(
        Instant.now(), "Current time / The exception raised time."));

    allEvents.sort(Comparator.comparingLong(e -> e.timestamp.toEpochMilli()));

    for (ImportantEventService.ImportantEvent event : allEvents) {
      String formattedTimestamp = "[" + EVENT_FORMATTER.format(event.timestamp) + "]";
      parent.add(Pair.create(formattedTimestamp, String.format("[%s] %s", event.threadName, event.description)));
    }
  }

  @SuppressWarnings("unchecked")
  private static String renderState(List<Pair<String, Object>> state, int indent) {
    if (state == null || state.isEmpty()) {
      return "";
    }

    StringBuilder sb = new StringBuilder();
    StringBuilder marginBuilder = new StringBuilder();
    for (int i = 0; i < indent; i++) {
      marginBuilder.append("  ");
    }
    String margin = marginBuilder.toString();

    for (Pair<String, Object> entry : state) {
      sb.append(margin).append(entry.getValue1()).append(": ");
      Object value = entry.getValue2();

      if (value instanceof List) {
        sb.append("\n");
        sb.append(renderState((List<Pair<String, Object>>) value, indent + 1));
      } else {
        sb.append(value).append("\n");
      }
    }

    return sb.toString();
  }

  public static void addSnapshotState(
      final @Nullable List<Pair<String, Object>> state,
      final @NonNull String name,
      final @Nullable Object value) {
    addSnapshotState(state, name, value, false);
  }

  public static void addSnapshotState(
      final @Nullable List<Pair<String, Object>> state,
      final @NonNull String name,
      final @Nullable Object value,
      final boolean includeValueClassName) {
    if (state == null) {
      return;
    }
    if (value != null) {
      if (value instanceof StateSnapshotProvider) {
        List<Pair<String, Object>> providerState = ((StateSnapshotProvider) value).getSnapshotState();
        if (providerState != null) {
          if (includeValueClassName) {
            List<Pair<String, Object>> nestedState = new ArrayList<>();
            nestedState.add(Pair.create(value.getClass().getName(), providerState));
            state.add(Pair.create(name, nestedState));
          } else {
            state.add(Pair.create(name, providerState));
          }
        } else {
          state.add(Pair.create(name, BLANK));
        }
      } else {
        state.add(Pair.create(name, value.toString()));
      }
    } else {
      state.add(Pair.create(name, "null"));
    }
  }
}
