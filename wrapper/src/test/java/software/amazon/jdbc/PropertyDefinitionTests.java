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

package software.amazon.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;
import org.junit.jupiter.api.Test;
import software.amazon.jdbc.util.PropertyUtils;

public class PropertyDefinitionTests {

  @Test
  public void testRemoveAllExceptCredentials() {

    final String expectedKeyToBeRemoved = PropertyDefinition.DATABASE.name;
    final String expectedOtherKeyToBeRemoved = PropertyDefinition.PROFILE_NAME.name;
    final String expectedKeyToRemain = "someKeyToRemain";
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.USER.name, "someUsername");
    props.setProperty(PropertyDefinition.PASSWORD.name, "somePassword");
    props.setProperty(expectedKeyToBeRemoved, "someValue");
    props.setProperty(expectedOtherKeyToBeRemoved, "someOtherValue");
    props.setProperty(expectedKeyToRemain, "someValue");
    PropertyDefinition.removeAllExceptCredentials(props);

    assertFalse(props.containsKey(expectedKeyToBeRemoved));
    assertFalse(props.containsKey(expectedOtherKeyToBeRemoved));
    assertTrue(props.containsKey(PropertyDefinition.USER.name));
    assertTrue(props.containsKey(PropertyDefinition.PASSWORD.name));
    assertTrue(props.containsKey(expectedKeyToRemain));
    assertEquals(3, props.size());
  }

  @Test
  public void testRemoveAllExceptCredentialsGivenNoUserProperty() {
    final String expectedKeyToBeRemoved = PropertyDefinition.DATABASE.name;
    final String expectedOtherKeyToBeRemoved = PropertyDefinition.PROFILE_NAME.name;
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.PASSWORD.name, "somePassword");
    props.setProperty(expectedKeyToBeRemoved, "someValue");
    props.setProperty(expectedOtherKeyToBeRemoved, "someOtherValue");

    PropertyDefinition.removeAllExceptCredentials(props);
    assertTrue(props.containsKey(PropertyDefinition.PASSWORD.name));
    assertEquals(1, props.size());
  }

  @Test
  public void testRemoveAllExceptCredentialsGivenNoPasswordProperty() {
    final String expectedKeyToBeRemoved = PropertyDefinition.DATABASE.name;
    final String expectedOtherKeyToBeRemoved = PropertyDefinition.PROFILE_NAME.name;
    final Properties props = new Properties();
    props.setProperty(PropertyDefinition.USER.name, "someUser");
    props.setProperty(expectedKeyToBeRemoved, "someValue");
    props.setProperty(expectedOtherKeyToBeRemoved, "someOtherValue");

    PropertyDefinition.removeAllExceptCredentials(props);
    assertTrue(props.containsKey(PropertyDefinition.USER.name));
    assertEquals(1, props.size());
  }

  @Test
  public void testRemoveAllExceptCredentialsGivenNoUserAndPasswordProperty() {
    final String expectedKeyToBeRemoved = PropertyDefinition.DATABASE.name;
    final String expectedOtherKeyToBeRemoved = PropertyDefinition.PROFILE_NAME.name;
    final Properties props = new Properties();
    props.setProperty(expectedKeyToBeRemoved, "someValue");
    props.setProperty(expectedOtherKeyToBeRemoved, "someOtherValue");

    PropertyDefinition.removeAllExceptCredentials(props);

    assertTrue(props.isEmpty());
  }

  @Test
  public void testMaskedProperties_1() {
    final String someRandomPassword = "some_random_password";

    final Properties properties = new Properties();
    properties.setProperty(PropertyDefinition.PASSWORD.name, someRandomPassword);
    assertEquals(someRandomPassword, properties.getProperty(PropertyDefinition.PASSWORD.name));

    final Properties maskedProperties = PropertyUtils.maskProperties(properties);
    assertEquals("***", maskedProperties.getProperty(PropertyDefinition.PASSWORD.name));
  }

  @Test
  public void testMaskedProperties_2() {
    final String someRandomPassword = "some_random_password";
    final String propertyKey = "somePropertyWithPassword";

    final Properties properties = new Properties();
    properties.setProperty(propertyKey, someRandomPassword);
    assertEquals(someRandomPassword, properties.getProperty(propertyKey));

    final Properties maskedProperties = PropertyUtils.maskProperties(properties);
    assertEquals("***", maskedProperties.getProperty(propertyKey));
  }

  @Test
  public void testMaskedProperties_IamAccessTokenProperty() {
    final String tokenPropertyKey = "customToken";
    final String token = "some_random_token";
    final Properties properties = new Properties();
    properties.setProperty("iamAccessTokenPropertyName", tokenPropertyKey);
    properties.setProperty(tokenPropertyKey, token);

    final Properties maskedProperties = PropertyUtils.maskProperties(properties);

    assertEquals("***", maskedProperties.getProperty(tokenPropertyKey));
    assertEquals(token, properties.getProperty(tokenPropertyKey));
  }

  @Test
  public void testDeclaredChoiceIsCaseInsensitiveAndPreservesSpelling() {
    final Properties properties = new Properties();
    properties.setProperty(PropertyDefinition.LOGGER_LEVEL.name, "fInEr");

    assertEquals("fInEr", PropertyDefinition.LOGGER_LEVEL.getString(properties));
  }

  @Test
  public void testOptionalDeclaredChoiceAllowsNull() {
    assertNull(PropertyDefinition.TELEMETRY_TRACES_BACKEND.getString(new Properties()));
  }

  @Test
  public void testInvalidDeclaredChoiceIsRejected() {
    final Properties properties = new Properties();
    properties.setProperty(PropertyDefinition.LOGGER_LEVEL.name, "VERBOSE");

    assertThrows(
        IllegalArgumentException.class,
        () -> PropertyDefinition.LOGGER_LEVEL.getString(properties));
  }

}
