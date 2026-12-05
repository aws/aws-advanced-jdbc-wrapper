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

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.logging.ConsoleHandler;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.PropertyDefinition;

public class LogUtilsTest {

  private final Logger wrapperLogger = Logger.getLogger("software.amazon.jdbc");
  private final Logger rootLogger = Logger.getLogger("");
  private final Map<ConsoleHandler, Level> rootConsoleHandlerLevels = new IdentityHashMap<>();
  private final ConsoleHandler testConsoleHandler = new ConsoleHandler();
  private Level originalWrapperLoggerLevel;

  @BeforeEach
  public void setUp() {
    originalWrapperLoggerLevel = wrapperLogger.getLevel();
    testConsoleHandler.setLevel(Level.INFO);
    rootLogger.addHandler(testConsoleHandler);
    for (final Handler handler : rootLogger.getHandlers()) {
      if (handler instanceof ConsoleHandler) {
        rootConsoleHandlerLevels.put((ConsoleHandler) handler, handler.getLevel());
      }
    }
  }

  @AfterEach
  public void tearDown() {
    wrapperLogger.setLevel(originalWrapperLoggerLevel);
    for (final Map.Entry<ConsoleHandler, Level> entry : rootConsoleHandlerLevels.entrySet()) {
      entry.getKey().setLevel(entry.getValue());
    }
    rootLogger.removeHandler(testConsoleHandler);
    testConsoleHandler.close();
  }

  @Test
  public void testApplyLoggerLevelChangesOnlyWrapperLogger() {
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.LOGGER_LEVEL.name, "FINE");

    LogUtils.applyLoggerLevel(props);

    assertEquals(Level.FINE, wrapperLogger.getLevel());
    assertRootConsoleHandlerLevelsUnchanged();
  }

  @Test
  public void testApplyLoggerLevelDoesNothingWhenPropertyIsAbsent() {
    wrapperLogger.setLevel(Level.WARNING);

    LogUtils.applyLoggerLevel(new Properties());

    assertEquals(Level.WARNING, wrapperLogger.getLevel());
    assertRootConsoleHandlerLevelsUnchanged();
  }

  private void assertRootConsoleHandlerLevelsUnchanged() {
    for (final Map.Entry<ConsoleHandler, Level> entry : rootConsoleHandlerLevels.entrySet()) {
      assertEquals(entry.getValue(), entry.getKey().getLevel());
    }
  }
}
