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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.jdbc.AwsWrapperProperty;
import software.amazon.jdbc.PropertyDefinition;
import software.amazon.jdbc.targetdriverdialect.TargetDriverDialect;

public class PropertyUtils {
  private static final Logger LOGGER = Logger.getLogger(PropertyUtils.class.getName());

  // Node-selection property names already reported by removeHostSelectionProperties, so the warning is
  // emitted once per property per JVM rather than once per monitor created.
  private static final Set<String> reportedHostSelectionProperties = ConcurrentHashMap.newKeySet();
  private static final String IAM_ACCESS_TOKEN_PROPERTY_NAME = "iamAccessTokenPropertyName";
  private static final Set<Object> SECRET_PROPERTIES = Collections.unmodifiableSet(
      new HashSet<>(Collections.singletonList(PropertyDefinition.PASSWORD.name))
  );

  public static void applyProperties(final Object target, final Properties properties) {
    if (target == null || properties == null) {
      return;
    }

    final List<Method> methods = Arrays.asList(target.getClass().getMethods());
    final Enumeration<?> propertyNames = properties.propertyNames();
    while (propertyNames.hasMoreElements()) {
      final Object key = propertyNames.nextElement();
      if (key == null) {
        continue;
      }
      final String propName = key.toString();
      Object propValue = properties.getProperty(propName);
      if (propValue == null) {
        propValue = properties.get(key);
      }

      setPropertyOnTarget(target, propName, propValue, methods);
    }
  }

  public static void setPropertyOnTarget(
      final Object target,
      final String propName,
      final @Nullable Object propValue,
      final List<Method> methods) {
    if (propValue == null) {
      return;
    }
    Method writeMethod = null;
    String methodName = "set" + propName.substring(0, 1).toUpperCase() + propName.substring(1);

    for (final Method method : methods) {
      if (method.getName().equals(methodName) && method.getParameterTypes().length == 1) {
        writeMethod = method;
        break;
      }
    }

    if (writeMethod == null) {
      methodName = "set" + propName.toUpperCase();
      for (final Method method : methods) {
        if (method.getName().equals(methodName) && method.getParameterTypes().length == 1) {
          writeMethod = method;
          break;
        }
      }
    }

    if (writeMethod == null) {
      LOGGER.finest(
          () ->
              Messages.get(
                  "PropertyUtils.setMethodDoesNotExistOnTarget",
                  new Object[] {propName, target.getClass()}));
      return;
    }

    try {
      final Class<?> paramClass = writeMethod.getParameterTypes()[0];
      if (paramClass == String.class) {
        writeMethod.invoke(target, propValue.toString());
      } else if (paramClass == int.class) {
        writeMethod.invoke(target, Integer.parseInt(propValue.toString()));
      } else if (paramClass == long.class) {
        writeMethod.invoke(target, Long.parseLong(propValue.toString()));
      } else if (paramClass == boolean.class || paramClass == Boolean.class) {
        writeMethod.invoke(target, Boolean.parseBoolean(propValue.toString()));
      } else {
        writeMethod.invoke(target, propValue);
      }
      Object cleanPropValue = isSecretProperty(propName) ? "***" : propValue;
      LOGGER.finest(() -> String.format("Set property '%s' with value: %s", propName, cleanPropValue));

    } catch (final InvocationTargetException ex) {
      final Throwable cause = ex.getCause();
      LOGGER.warning(
          () ->
              Messages.get(
                  "PropertyUtils.failedToSetPropertyWithReason",
                  new Object[] {propName, target.getClass(), cause == null ? "" : cause.getMessage()}));
      throw new RuntimeException(cause);
    } catch (final Exception e) {
      LOGGER.warning(
          () ->
              Messages.get(
                  "PropertyUtils.failedToSetProperty", new Object[] {propName, target.getClass()}));
      throw new RuntimeException(e);
    }
  }

  public static @NonNull Properties copyProperties(final @Nullable Properties props) {
    final Properties copy = new Properties();

    if (props == null) {
      return copy;
    }

    return addProperties(copy, props);
  }

  public static @NonNull Properties addProperties(
      final Properties dest, final @Nullable Properties propsToAdd) {

    if (propsToAdd == null) {
      return dest;
    }

    for (final Map.Entry<Object, Object> entry : propsToAdd.entrySet()) {
      dest.setProperty(entry.getKey().toString(), entry.getValue().toString());
    }
    return dest;
  }

  /**
   * Strips properties that restrict which database node the target driver will accept, from properties
   * about to be used for an internal monitoring connection.
   *
   * <p>Monitoring connections are opened against one specific node that the wrapper has already
   * chosen, and often against a reader or a replica deliberately. A target driver setting that makes
   * the driver reject a node by role would make those connections fail, silently disabling whichever
   * monitor relies on them. Which properties qualify is decided by the target driver dialect, so no
   * driver-specific property name is needed here.
   *
   * <p>A warning is logged when something is removed, so the configuration issue is visible rather
   * than silently corrected.
   *
   * <p>This is best-effort hygiene called while monitors are being constructed, so a missing dialect
   * is tolerated and simply skipped. Failing to strip a property must never be the reason a monitor
   * cannot be created.
   *
   * @param monitoringProps      the monitoring connection properties to adjust in place.
   * @param targetDriverDialect  the dialect that knows which properties restrict node selection.
   */
  public static void removeHostSelectionProperties(
      final @NonNull Properties monitoringProps,
      final @Nullable TargetDriverDialect targetDriverDialect) {

    if (targetDriverDialect == null) {
      return;
    }

    final Set<String> removed = targetDriverDialect.removeHostSelectionProperties(monitoringProps);

    // Report each property once per JVM. This runs for every monitor that gets created - one per node
    // for host monitoring, and again whenever monitors are recreated - while the message describes a
    // static configuration problem, so repeating it per monitor would be noise.
    //
    // Set.add returns true only for the caller that actually inserted the name, so filtering on it
    // claims the reporting slot atomically: concurrent monitor creation cannot log the same property
    // twice. Collected into a sorted set so the message reads the same regardless of iteration order.
    final Set<String> newlyReported = removed.stream()
        .filter(reportedHostSelectionProperties::add)
        .collect(Collectors.toCollection(TreeSet::new));

    if (!newlyReported.isEmpty()) {
      LOGGER.warning(() -> Messages.get("PropertyUtils.hostSelectionPropertiesRemoved",
          new Object[] {String.join(", ", newlyReported)}));
    }
  }

  /**
   * Forgets which node-selection properties have already been reported, so the once-per-JVM warning in
   * {@link #removeHostSelectionProperties} can be exercised in isolation. Intended for tests.
   */
  public static void clearReportedHostSelectionProperties() {
    reportedHostSelectionProperties.clear();
  }

  private static boolean isSecretProperty(final Object propertyKey) {
    return SECRET_PROPERTIES.contains(propertyKey);
  }

  public static @NonNull Properties maskProperties(final Properties props) {
    final Properties maskedProperties = copyProperties(props);
    final String iamAccessTokenPropertyName = props.getProperty(IAM_ACCESS_TOKEN_PROPERTY_NAME);
    for (Object key : maskedProperties.keySet()) {
      if (isSecretProperty(key)
          || key.toString().toLowerCase().contains("password")
          || key.toString().equals(iamAccessTokenPropertyName)) {
        maskedProperties.setProperty(key.toString(), "***");
      }
    }
    return maskedProperties;
  }

  public static String logProperties(final Properties props, final String caption) {
    final StringBuilder sb = new StringBuilder();
    for (final Object key : props.keySet()) {
      if (sb.length() > 0) {
        sb.append("\n");
      }
      sb.append("[").append(key.toString()).append("] ").append(props.get(key).toString());
    }
    if (sb.length() == 0) {
      sb.append("<empty>");
    }
    if (caption != null) {
      sb.insert(0, caption);
    }
    return sb.toString();
  }

  public static @Nullable Integer getIntegerPropertyValue(
      final @NonNull Properties props,
      final @NonNull AwsWrapperProperty wrapperProperty) {

    Integer result = null;
    if (!StringUtils.isNullOrEmpty(wrapperProperty.getString(props))) {
      result = wrapperProperty.getInteger(props);
    }
    return result;
  }

  public static @Nullable Boolean getBooleanPropertyValue(
      final @NonNull Properties props,
      final @NonNull AwsWrapperProperty wrapperProperty) {

    Boolean result = null;
    if (!StringUtils.isNullOrEmpty(wrapperProperty.getString(props))) {
      result = wrapperProperty.getBoolean(props);
    }
    return result;
  }

  public static void addSnapshotState(
      final @Nullable List<Pair<String, Object>> state,
      final @NonNull String name,
      final @Nullable Properties properties) {
    if (state == null) {
      return;
    }
    if (properties != null) {
      Properties maskedProps = maskProperties(properties);
      List<Pair<String, Object>> propsMap = new ArrayList<>();
      for (Map.Entry<Object, Object> entry : maskedProps.entrySet()) {
        propsMap.add(Pair.create(entry.getKey().toString(), entry.getValue().toString()));
      }
      state.add(Pair.create(name, propsMap));
    } else {
      state.add(Pair.create(name, "null"));
    }

  }
}
