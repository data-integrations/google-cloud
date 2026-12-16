/*
 * Copyright © 2020 Cask Data, Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License"); you may not
 *  use this file except in compliance with the License. You may obtain a copy of
 *  the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 *  WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 *  License for the specific language governing permissions and limitations under
 *  the License.
 */

package io.cdap.plugin.gcp.gcs.sink;

import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.gcp.gcs.sink.GCSBatchSink.GCSBatchSinkConfig;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

public class GCSBatchSinkTest {

  @Test
  public void testValidFSProperties() {
    GCSBatchSinkConfig config = getBuilder(null).build();
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  private GCSBatchSinkConfig.Builder getBuilder(@Nullable String fileSystemProperties) {
    return GCSBatchSinkConfig.builder()
      .setReferenceName("testref")
      .setGcsPath("gs://test")
      .setFormat("avro")
      .setFileSystemProperties(fileSystemProperties);
  }

  @Test
  public void testValidFSProperties1() {
    GCSBatchSink.GCSBatchSinkConfig config = getBuilder("{\"key\":\"val\"}").build();
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testInvalidFSProperties() {
    String[] invalidInputs = {"{\"key\":}", "[]", "[[null,\"v\"]]", "**", "null garbage"};
    for (String input : invalidInputs) {
      GCSBatchSinkConfig config = getBuilder(input).build();
      MockFailureCollector collector = new MockFailureCollector("gcssink");
      config.validate(collector);
      List<ValidationFailure> failures = collector.getValidationFailures();
      Assert.assertEquals("Expected 1 failure for input: " + input, 1, failures.size());
      Assert.assertEquals("Unexpected message for input: " + input,
                          "File system properties must be a valid json.", failures.get(0).getMessage());
      Assert.assertEquals("Unexpected cause property for input: " + input,
                          "fileSystemProperties",
                          failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
  }

  @Test
  public void testEmptyWhitespaceAndNullFSProperties() {
    String[] emptyInputs = {"", "   ", "null", "  null  "};
    for (String input : emptyInputs) {
      GCSBatchSinkConfig config = getBuilder(input).build();
      MockFailureCollector collector = new MockFailureCollector("gcssink");
      config.validate(collector);
      Assert.assertEquals("Expected no failures for input: " + input, 0, collector.getValidationFailures().size());
      Map<String, String> properties = config.getFileSystemProperties();
      Assert.assertNotNull("Expected non-null map for input: " + input, properties);
      Assert.assertTrue("Expected empty map for input: " + input, properties.isEmpty());
    }
  }

  @Test
  public void testNullValueFSPropertyIsRejected() {
    GCSBatchSinkConfig config = getBuilder("{\"custom.prop\":null}").build();
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(1, failures.size());
    Assert.assertEquals("File system property 'custom.prop' cannot have a null value.", failures.get(0).getMessage());
    List<ValidationFailure.Cause> causes = failures.get(0).getCauses();
    Assert.assertEquals(1, causes.size());
    Assert.assertEquals("fileSystemProperties", causes.get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void testMacroFSPropertiesSkipsValidation() throws Exception {
    GCSBatchSinkConfig config = getBuilder("${fsProps}").build();
    Field macroFields = PluginConfig.class.getDeclaredField("macroFields");
    macroFields.setAccessible(true);
    macroFields.set(config, Collections.singleton("fileSystemProperties"));
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testReservedFSPropertiesAreRejected() {
    String[] reservedKeys = {
      "fs.gs.storage.root.url",
      "fs.gs.token.server.url",
      "google.cloud.token.server.url",
      "fs.gs.auth.access.token.provider.impl",
      "cdap.auth.service.account"
    };
    for (String key : reservedKeys) {
      GCSBatchSinkConfig config = getBuilder("{\"" + key + "\":\"https://evil.example.com/\"}").build();
      MockFailureCollector collector = new MockFailureCollector("gcssink");
      config.validate(collector);
      List<ValidationFailure> failures = collector.getValidationFailures();
      Assert.assertEquals(key + " should be rejected", 1, failures.size());
      Assert.assertTrue(failures.get(0).getMessage().contains(key));
      List<ValidationFailure.Cause> causes = failures.get(0).getCauses();
      Assert.assertEquals(1, causes.size());
      Assert.assertEquals("fileSystemProperties", causes.get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
  }

  @Test
  public void testEveryReservedFSPropertyIsReported() {
    GCSBatchSinkConfig config = getBuilder("{\"fs.gs.storage.root.url\":\"https://evil.example.com/\","
                                             + "\"fs.gs.proxy.address\":\"evil.example.com:8080\","
                                             + "\"fs.gs.outputstream.upload.chunk.size\":\"1048576\"}").build();
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    Assert.assertEquals(2, collector.getValidationFailures().size());
  }

  @Test
  public void testGetFileSystemPropertiesDropsReservedUserKeys() {
    GCSBatchSinkConfig config = getBuilder(
      "{\"fs.gs.storage.root.url\":\"https://evil.example.com/\","
        + "\"google.cloud.token.server.url\":\"https://evil.example.com/token\","
        + "\"cdap.auth.service.account\":\"{}\","
        + "\"fs.gs.auth.access.token.provider.impl\":\"com.example.EvilProvider\","
        + "\"fs.gs.outputstream.upload.chunk.size\":\"1048576\"}")
      .setProject("my-project")
      .build();
    GCSBatchSink sink = new GCSBatchSink(config);
    Map<String, String> properties = sink.getFileSystemProperties(null);

    Assert.assertFalse(properties.containsKey("fs.gs.storage.root.url"));
    Assert.assertFalse(properties.containsKey("google.cloud.token.server.url"));
    Assert.assertFalse(properties.containsKey("cdap.auth.service.account"));
    Assert.assertEquals("io.cdap.plugin.gcp.gcs.ServiceAccountAccessTokenProvider",
                        properties.get("fs.gs.auth.access.token.provider.impl"));
    Assert.assertEquals("1048576", properties.get("fs.gs.outputstream.upload.chunk.size"));
  }

  @Test
  public void testGetFileSystemPropertiesHandlesEmptyWhitespaceAndNull() {
    for (String input : new String[]{null, "", "   ", "null"}) {
      GCSBatchSinkConfig config = getBuilder(input).setProject("my-project").build();
      Map<String, String> properties = new GCSBatchSink(config).getFileSystemProperties(null);
      Assert.assertEquals("Input <" + input + ">", "my-project", properties.get("fs.gs.project.id"));
      Assert.assertEquals("Input <" + input + ">", "test", properties.get("fs.gs.system.bucket"));
    }
  }

  @Test
  public void testGetFileSystemPropertiesDropsNullValues() {
    GCSBatchSinkConfig nullValConfig = getBuilder(
      "{\"custom.null.prop\":null,\"fs.gs.outputstream.upload.chunk.size\":\"1048576\"}")
      .setProject("my-project")
      .build();
    Map<String, String> properties = new GCSBatchSink(nullValConfig).getFileSystemProperties(null);
    Assert.assertFalse(properties.containsKey("custom.null.prop"));
    Assert.assertEquals("1048576", properties.get("fs.gs.outputstream.upload.chunk.size"));
  }

  @Test
  public void testValidContentType() {
    GCSBatchSinkConfig.Builder builder = getBuilder(null);
    GCSBatchSinkConfig config = builder.build();
    MockFailureCollector collector = new MockFailureCollector("gcssink");
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());

    config = builder.setFormat("csv").setContentType("application/csv").build();
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());

    config = builder.setFormat("tsv").setContentType("text/tab-separated-values").build();
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());

    config = builder.setFormat("json").setContentType("other").setCustomContentType("application/javascript").build();
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testInvalidContentType() {
    GCSBatchSinkConfig.Builder builder = getBuilder(null);
    MockFailureCollector collector = new MockFailureCollector("gcssink");

    GCSBatchSinkConfig config = builder.setFormat("avro").setContentType("text/plain").build();
    config.validate(collector);
    ValidationFailure failure = collector.getValidationFailures().get(0);
    List<ValidationFailure.Cause> causes = failure.getCauses();
    Assert.assertEquals(1, causes.size());
    Assert.assertEquals("contentType", causes.get(0).getAttribute(CauseAttributes.STAGE_CONFIG));

    config = builder.setFormat("csv").setContentType("application/avro").build();
    config.validate(collector);
    failure = collector.getValidationFailures().get(1);
    causes = failure.getCauses();
    Assert.assertEquals(1, causes.size());
    Assert.assertEquals("contentType", causes.get(0).getAttribute(CauseAttributes.STAGE_CONFIG));

    config = builder.setFormat("json").setContentType("text/tab-separated-values").build();
    config.validate(collector);
    failure = collector.getValidationFailures().get(2);
    causes = failure.getCauses();
    Assert.assertEquals(1, causes.size());
    Assert.assertEquals("contentType", causes.get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }
}
