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

package software.amazon.jdbc.plugin.cache;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * Stops a corrupt or malicious cache entry from making the JVM allocate a huge array.
 *
 * <p>Java serialization writes the length of an array before its elements. The JVM allocates the
 * array as soon as it reads that length, so a bad entry that declares a length of
 * {@code Integer.MAX_VALUE} causes an {@link OutOfMemoryError} before any check in this code can run.
 * A real array of N elements takes at least N bytes in the entry, so the entry size is a safe upper
 * limit.
 *
 * <p>This variant uses reflection because Java 8u121 exposes the filter as
 * {@code sun.misc.ObjectInputFilter}, while Java 9 and later expose it as
 * {@code java.io.ObjectInputFilter}. On Java 11 and later, the multi-release JAR replaces this
 * class with a variant that uses the public API directly.
 */
final class ArrayLengthLimit {
  private static final int MAX_DEPTH = 32;
  private static final FilterApi FILTER_API = FilterApi.load();

  private ArrayLengthLimit() {
  }

  /**
   * Limits the length of every array that {@code in} reads.
   *
   * @param in the stream to protect
   * @param maxLength the longest array to allow, in elements
   */
  static void install(final ObjectInputStream in, final int maxLength) throws IOException {
    FILTER_API.install(in, maxLength);
  }

  private static final class FilterApi {
    private final Class<?> filterClass;
    private final Method getSerialFilter;
    private final Method setObjectInputFilter;
    private final Method arrayLength;
    private final Method depth;
    private final Method checkInput;
    private final Object rejected;
    private final Object undecided;
    private final boolean legacyApi;

    private FilterApi(
        final Class<?> filterClass,
        final Method getSerialFilter,
        final Method setObjectInputFilter,
        final Method arrayLength,
        final Method depth,
        final Method checkInput,
        final Object rejected,
        final Object undecided,
        final boolean legacyApi) {
      this.filterClass = filterClass;
      this.getSerialFilter = getSerialFilter;
      this.setObjectInputFilter = setObjectInputFilter;
      this.arrayLength = arrayLength;
      this.depth = depth;
      this.checkInput = checkInput;
      this.rejected = rejected;
      this.undecided = undecided;
      this.legacyApi = legacyApi;
    }

    private static FilterApi load() {
      try {
        Class<?> filterClass;
        boolean legacyApi = false;
        try {
          filterClass = Class.forName("java.io.ObjectInputFilter");
        } catch (ClassNotFoundException e) {
          filterClass = Class.forName("sun.misc.ObjectInputFilter");
          legacyApi = true;
        }

        final Class<?> configClass = Class.forName(filterClass.getName() + "$Config");
        final Class<?> filterInfoClass = Class.forName(filterClass.getName() + "$FilterInfo");
        final Class<?> statusClass = Class.forName(filterClass.getName() + "$Status");
        final Method setObjectInputFilter = legacyApi
            ? configClass.getMethod("setObjectInputFilter", ObjectInputStream.class, filterClass)
            : ObjectInputStream.class.getMethod("setObjectInputFilter", filterClass);
        @SuppressWarnings({"rawtypes", "unchecked"})
        final Object rejected = Enum.valueOf((Class<? extends Enum>) statusClass, "REJECTED");
        @SuppressWarnings({"rawtypes", "unchecked"})
        final Object undecided = Enum.valueOf((Class<? extends Enum>) statusClass, "UNDECIDED");
        return new FilterApi(
            filterClass,
            configClass.getMethod("getSerialFilter"),
            setObjectInputFilter,
            filterInfoClass.getMethod("arrayLength"),
            filterInfoClass.getMethod("depth"),
            filterClass.getMethod("checkInput", filterInfoClass),
            rejected,
            undecided,
            legacyApi);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    @SuppressWarnings({"argument", "nullness"})
    private void install(final ObjectInputStream in, final int maxLength) throws IOException {
      try {
        final Object jvmFilter = getSerialFilter.invoke(null);
        final Object filter = Proxy.newProxyInstance(
            filterClass.getClassLoader(),
            new Class<?>[]{filterClass},
            (proxy, method, args) -> {
              if ("checkInput".equals(method.getName())) {
                final Object info = args[0];
                final Object declaredLength = arrayLength.invoke(info);
                final Object declaredDepth = depth.invoke(info);
                if ((declaredLength != null && (long) declaredLength > maxLength)
                    || (declaredDepth != null && (long) declaredDepth > MAX_DEPTH)) {
                  return rejected;
                }
                if (jvmFilter == null) {
                  return undecided;
                }
                final Object status = checkInput.invoke(jvmFilter, info);
                return status == null ? undecided : status;
              }
              if ("toString".equals(method.getName())) {
                return ArrayLengthLimit.class.getName();
              }
              if ("hashCode".equals(method.getName())) {
                return System.identityHashCode(proxy);
              }
              if ("equals".equals(method.getName())) {
                return proxy == args[0];
              }
              throw new UnsupportedOperationException(method.getName());
            });
        if (legacyApi) {
          setObjectInputFilter.invoke(null, in, filter);
        } else {
          setObjectInputFilter.invoke(in, filter);
        }
      } catch (IllegalAccessException e) {
        throw new IOException("Unable to install the serialization filter", e);
      } catch (InvocationTargetException e) {
        throw new IOException("Unable to install the serialization filter", e.getCause());
      }
    }
  }
}
