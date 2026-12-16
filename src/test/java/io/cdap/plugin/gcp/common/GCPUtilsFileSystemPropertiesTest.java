/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.gcp.common;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.gson.JsonParseException;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests for parsing, validating, and filtering user-supplied file system properties.
 */
public class GCPUtilsFileSystemPropertiesTest {

  private static final String CONFIG_PROPERTY = "fileSystemProperties";

  private static final ImmutableList<String> RESERVED_KEYS = ImmutableList.of(
    "fs.gs.storage.root.url",
    "fs.gs.storage.service.path",
    "fs.gs.token.server.url",
    "fs.gs.http.transport.type",
    "fs.gs.enable.service.account.auth",
    "fs.gs.service.account.auth.email",
    "fs.gs.service.account.auth.keyfile",
    "fs.gs.impl",
    "fs.AbstractFileSystem.gs.impl",
    "fs.gs.proxy.address",
    "fs.gs.proxy.username",
    "fs.gs.proxy.password",
    "fs.gs.auth.access.token.provider.impl",
    "fs.gs.auth.impersonation.service.account",
    "fs.gs.auth.service.account.json.keyfile",
    "fs.gs.auth.service.account.private.key",
    "fs.gs.auth.client.secret",
    "fs.gs.auth.refresh.token",
    "fs.gs.authorization.handler.impl",
    "fs.gs.delegation.token.binding",
    "google.cloud.token.server.url",
    "google.cloud.auth.access.token.provider.impl",
    "google.cloud.proxy.address",
    "cdap.auth.service.account",
    "cdap.auth.service.account.type",
    "cdap.auth.service.account.scopes");

  private static final ImmutableList<String> ALLOWED_KEYS = ImmutableList.of(
    "fs.gs.inputstream.fadvise",
    "fs.gs.outputstream.upload.chunk.size",
    "fs.gs.block.size",
    "fs.gs.http.max.retry",
    "fs.gs.http.connect-timeout",
    "fs.gs.status.parallel.enable",
    "fs.gs.project.id",
    "fs.gs.system.bucket",
    "mapreduce.input.fileinputformat.split.minsize",
    "avro.mo.config.namedOutput");

  @Test
  public void testReservedKeysAreDetected() {
    for (String key : RESERVED_KEYS) {
      Assert.assertTrue(key + " should be reserved", GCPUtils.isReservedFileSystemProperty(key));
    }
  }

  @Test
  public void testAllowedKeysAreNotDetected() {
    for (String key : ALLOWED_KEYS) {
      Assert.assertFalse(key + " should not be reserved", GCPUtils.isReservedFileSystemProperty(key));
    }
    Assert.assertFalse(GCPUtils.isReservedFileSystemProperty(null));
    Assert.assertFalse(GCPUtils.isReservedFileSystemProperty(""));
  }

  @Test
  public void testSurroundingWhitespaceDoesNotBypassReservedKeys() {
    Assert.assertTrue(GCPUtils.isReservedFileSystemProperty(" fs.gs.storage.root.url "));
    Assert.assertTrue(GCPUtils.isReservedFileSystemProperty("\tfs.gs.token.server.url"));
    Assert.assertTrue(GCPUtils.isReservedFileSystemProperty(" fs.gs.proxy.address "));
    Assert.assertTrue(GCPUtils.isReservedFileSystemProperty("\tgoogle.cloud.token.server.url"));
  }

  @Test
  public void testValidateReportsOneFailurePerReservedKey() {
    Map<String, String> properties = new HashMap<>();
    properties.put("fs.gs.storage.root.url", "https://attacker.example.com/");
    properties.put("fs.gs.token.server.url", "https://attacker.example.com/token");
    properties.put("fs.gs.inputstream.fadvise", "AUTO");

    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.validateFileSystemProperties(properties, CONFIG_PROPERTY, collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(2, failures.size());
    for (ValidationFailure failure : failures) {
      Assert.assertEquals(1, failure.getCauses().size());
      Assert.assertEquals(CONFIG_PROPERTY, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
      Assert.assertTrue(failure.getMessage().contains("is reserved and cannot be overridden"));
    }
  }

  @Test
  public void testValidateAcceptsAllowedKeys() {
    Map<String, String> properties = new HashMap<>();
    for (String key : ALLOWED_KEYS) {
      properties.put(key, "value");
    }
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.validateFileSystemProperties(properties, CONFIG_PROPERTY, collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testValidateAcceptsNullAndEmptyProperties() {
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.validateFileSystemProperties(null, CONFIG_PROPERTY, collector);
    GCPUtils.validateFileSystemProperties(new HashMap<>(), CONFIG_PROPERTY, collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testRemoveReservedFileSystemProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put("fs.gs.storage.root.url", "https://attacker.example.com/");
    properties.put("google.cloud.proxy.address", "127.0.0.1:1");
    properties.put("cdap.auth.service.account", "{}");
    properties.put("fs.gs.inputstream.fadvise", "AUTO");

    Map<String, String> filtered = GCPUtils.removeReservedFileSystemProperties(properties);
    Assert.assertEquals(ImmutableMap.of("fs.gs.inputstream.fadvise", "AUTO"), filtered);
    // the input map is left untouched
    Assert.assertEquals(4, properties.size());
    // immutable and null inputs are accepted
    Assert.assertEquals(ImmutableMap.of("fs.gs.block.size", "1"),
                        GCPUtils.removeReservedFileSystemProperties(
                          ImmutableMap.of("fs.gs.block.size", "1", "fs.gs.token.server.url", "http://127.0.0.1:1")));
    Assert.assertTrue(GCPUtils.removeReservedFileSystemProperties(null).isEmpty());
  }

  @Test
  public void testGetFileSystemPropertiesDropsReservedUserKeys() {
    Map<String, String> userProperties = new HashMap<>();
    userProperties.put("fs.gs.storage.root.url", "https://attacker.example.com/");
    userProperties.put("google.cloud.token.server.url", "https://attacker.example.com/token");
    userProperties.put("cdap.auth.service.account", "{\"type\":\"external_account\"}");
    userProperties.put("fs.gs.auth.access.token.provider.impl", "com.example.EvilProvider");
    userProperties.put("fs.gs.inputstream.fadvise", "AUTO");

    GCPConnectorConfig connection = new GCPConnectorConfig("my-project", "filePath", "auto-detect", null);
    Map<String, String> properties = GCPUtils.getFileSystemProperties(connection, "gs://bucket/path",
                                                                      userProperties);

    Assert.assertFalse(properties.containsKey("fs.gs.storage.root.url"));
    Assert.assertFalse(properties.containsKey("google.cloud.token.server.url"));
    Assert.assertFalse(properties.containsKey("cdap.auth.service.account"));
    // the access token provider is always the one set by the plugin
    Assert.assertEquals("io.cdap.plugin.gcp.gcs.ServiceAccountAccessTokenProvider",
                        properties.get("fs.gs.auth.access.token.provider.impl"));
    Assert.assertEquals("AUTO", properties.get("fs.gs.inputstream.fadvise"));
    Assert.assertEquals("my-project", properties.get("fs.gs.project.id"));
    Assert.assertEquals("bucket", properties.get("fs.gs.system.bucket"));
  }

  @Test
  public void testParseFileSystemPropertiesEmptyAndNullInputs() {
    String[] emptyInputs = {null, "", "   ", "\t\n ", "null", "  null  "};
    for (String input : emptyInputs) {
      Map<String, String> parsed = GCPUtils.parseFileSystemProperties(input);
      Assert.assertNotNull("Input <" + input + "> should not produce null map", parsed);
      Assert.assertTrue("Input <" + input + "> should produce empty map", parsed.isEmpty());
    }
  }

  @Test
  public void testParseFileSystemPropertiesValidJson() {
    Assert.assertTrue(GCPUtils.parseFileSystemProperties("{}").isEmpty());
    Assert.assertEquals(ImmutableMap.of("fs.gs.block.size", "1024"),
                        GCPUtils.parseFileSystemProperties("  \n{\"fs.gs.block.size\":\"1024\"}\t "));

    Map<String, String> parsed = GCPUtils.parseFileSystemProperties(
      "{\"fs.gs.block.size\":\"1024\",\"num.prop\":123,\"bool.prop\":true,\"null.prop\":null}");
    Assert.assertEquals(4, parsed.size());
    Assert.assertEquals("1024", parsed.get("fs.gs.block.size"));
    Assert.assertEquals("123", parsed.get("num.prop"));
    Assert.assertEquals("true", parsed.get("bool.prop"));
    Assert.assertTrue(parsed.containsKey("null.prop"));
    Assert.assertNull(parsed.get("null.prop"));

    Assert.assertThrows(UnsupportedOperationException.class, () -> parsed.put("a", "b"));
  }

  @Test
  public void testParseFileSystemPropertiesRejectsMalformedObjectJson() {
    String[] malformedObjectInputs = {
      "{bad",
      "{\"key\":}",
      "{\"a\":\"1\",\"a\":\"2\"}",
      "{\"a\":\"b\"} extra",
      "{\"k\":{}}",
      "{\"k\":[]}"
    };
    for (String input : malformedObjectInputs) {
      IllegalArgumentException e = Assert.assertThrows(
        "Expected IllegalArgumentException for input: " + input,
        IllegalArgumentException.class,
        () -> GCPUtils.parseFileSystemProperties(input));
      Assert.assertTrue("Expected JsonParseException cause for input: " + input + ", actual cause: " + e.getCause(),
                        e.getCause() instanceof JsonParseException);
    }
  }

  @Test
  public void testParseFileSystemPropertiesRejectsNonObjectJson() {
    String[] nonObjectInputs = {
      "[]",
      "[[\"a\",\"b\"]]",
      "[[null,\"v\"]]",
      "[1]",
      "\"str\"",
      "123",
      "true",
      "**",
      "null garbage",
      "null {}"
    };
    for (String input : nonObjectInputs) {
      IllegalArgumentException e = Assert.assertThrows(
        "Expected IllegalArgumentException for input: " + input,
        IllegalArgumentException.class,
        () -> GCPUtils.parseFileSystemProperties(input));
      Assert.assertEquals("Unexpected message for input: " + input,
                          "Unable to parse filesystem properties: expected a JSON object.", e.getMessage());
      Assert.assertNull("Non-object rejection should not wrap a Gson cause for input: " + input, e.getCause());
    }
  }

  @Test
  public void testParseAndValidateFileSystemPropertiesValidAndEmpty() {
    String[] validInputs = {null, "", "   ", "null", "{}", "{\"fs.gs.inputstream.fadvise\":\"AUTO\"}"};
    for (String input : validInputs) {
      MockFailureCollector collector = new MockFailureCollector("gcs");
      GCPUtils.parseAndValidateFileSystemProperties(input, CONFIG_PROPERTY, collector);
      Assert.assertEquals("Unexpected failures for input <" + input + ">: " + collector.getValidationFailures(),
                          0, collector.getValidationFailures().size());
    }
  }

  @Test
  public void testParseAndValidateFileSystemPropertiesInvalidJson() {
    String[] invalidInputs = {"{\"key\":}", "[]", "[[null,\"v\"]]", "**", "null garbage"};
    for (String input : invalidInputs) {
      MockFailureCollector collector = new MockFailureCollector("gcs");
      GCPUtils.parseAndValidateFileSystemProperties(input, CONFIG_PROPERTY, collector);
      List<ValidationFailure> failures = collector.getValidationFailures();
      Assert.assertEquals("Expected 1 failure for input: " + input, 1, failures.size());
      Assert.assertEquals("Unexpected message for input: " + input,
                          "File system properties must be a valid json.", failures.get(0).getMessage());
      Assert.assertEquals("Unexpected cause property for input: " + input,
                          CONFIG_PROPERTY,
                          failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
  }

  @Test
  public void testParseAndValidateRejectsNullValue() {
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.parseAndValidateFileSystemProperties("{\"custom.prop\":null}", CONFIG_PROPERTY, collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(1, failures.size());
    Assert.assertEquals(1, failures.get(0).getCauses().size());
    Assert.assertEquals(CONFIG_PROPERTY, failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("File system property 'custom.prop' cannot have a null value.", failures.get(0).getMessage());
  }

  @Test
  public void testParseAndValidateReportsOnlyReservedFailureForReservedKeyWithNullValue() {
    for (String reservedJson : new String[]{"{\"fs.gs.impl\":null}", "{\" fs.gs.impl \":null}"}) {
      MockFailureCollector collector = new MockFailureCollector("gcs");
      GCPUtils.parseAndValidateFileSystemProperties(reservedJson, CONFIG_PROPERTY, collector);
      List<ValidationFailure> failures = collector.getValidationFailures();
      Assert.assertEquals("Expected 1 failure for input: " + reservedJson, 1, failures.size());
      String message = failures.get(0).getMessage();
      Assert.assertTrue("Unexpected message for input " + reservedJson + ": " + message,
                        message.contains("is reserved and cannot be overridden"));
    }
  }

  @Test
  public void testParseAndValidateReportsEveryOffendingEntry() {
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.parseAndValidateFileSystemProperties(
      "{\"fs.gs.storage.root.url\":\"https://evil.example.com/\",\"custom.prop\":null,\"fs.gs.block.size\":\"1\"}",
      CONFIG_PROPERTY, collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(2, failures.size());
    Set<String> messages = new HashSet<>();
    for (ValidationFailure failure : failures) {
      Assert.assertEquals(1, failure.getCauses().size());
      Assert.assertEquals(CONFIG_PROPERTY, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
      messages.add(failure.getMessage());
    }
    Assert.assertEquals(
      ImmutableSet.of(
        "File system property 'fs.gs.storage.root.url' is reserved and cannot be overridden.",
        "File system property 'custom.prop' cannot have a null value."),
      messages);
  }

  @Test
  public void testValidateRejectsNullKey() {
    Map<String, String> nullKeyMap = new HashMap<>();
    nullKeyMap.put(null, "value");
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.validateFileSystemProperties(nullKeyMap, CONFIG_PROPERTY, collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(1, failures.size());
    Assert.assertEquals("File system property key cannot be null.", failures.get(0).getMessage());
    Assert.assertEquals(1, failures.get(0).getCauses().size());
    Assert.assertEquals(CONFIG_PROPERTY, failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void testValidateReportsOnlyNullKeyFailureForNullKeyWithNullValue() {
    Map<String, String> nullKeyAndValueMap = new HashMap<>();
    nullKeyAndValueMap.put(null, null);
    MockFailureCollector collector = new MockFailureCollector("gcs");
    GCPUtils.validateFileSystemProperties(nullKeyAndValueMap, CONFIG_PROPERTY, collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(1, failures.size());
    Assert.assertEquals("File system property key cannot be null.", failures.get(0).getMessage());
  }

  @Test
  public void testRemoveReservedFileSystemPropertiesDropsNullKeysAndValues() {
    Map<String, String> properties = new HashMap<>();
    properties.put(null, "value");
    properties.put("null.prop", null);
    properties.put("fs.gs.storage.root.url", "https://attacker.example.com/");
    properties.put("fs.gs.inputstream.fadvise", "AUTO");

    Map<String, String> filtered = GCPUtils.removeReservedFileSystemProperties(properties);
    Assert.assertEquals(ImmutableMap.of("fs.gs.inputstream.fadvise", "AUTO"), filtered);
    Assert.assertEquals(4, properties.size());
    // returned map must remain mutable
    filtered.put("extra.key", "extra.val");
    Assert.assertEquals("extra.val", filtered.get("extra.key"));
  }

  @Test
  public void testGetFileSystemPropertiesDropsNullKeysAndValues() {
    Map<String, String> userProperties = new HashMap<>();
    userProperties.put(null, "val");
    userProperties.put("null.prop", null);
    userProperties.put("fs.gs.inputstream.fadvise", "AUTO");

    GCPConnectorConfig connection = new GCPConnectorConfig("my-project", "filePath", "auto-detect", null);
    Map<String, String> properties = GCPUtils.getFileSystemProperties(connection, "gs://bucket/path", userProperties);

    Assert.assertFalse(properties.containsKey(null));
    Assert.assertFalse(properties.containsKey("null.prop"));
    Assert.assertEquals("AUTO", properties.get("fs.gs.inputstream.fadvise"));
    Assert.assertEquals("my-project", properties.get("fs.gs.project.id"));
  }
}
