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

package io.cdap.plugin.gcp.bigtable.sink;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.cloud.bigtable.hbase.BigtableOptionsFactory;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageConfigurer;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.gcp.bigtable.common.BigtableTestUtil;
import io.cdap.plugin.gcp.common.GCPConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.mapreduce.TableOutputFormat;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;

public class BigtableSinkTest {

  private static final Schema VALID_SCHEMA =
    Schema.recordOf("record", Schema.Field.of("id", Schema.of(Schema.Type.LONG)));

  private static String validServiceAccountJson;

  private BigtableTestUtil.RecordingHttpServer server;

  @BeforeClass
  public static void setUpClass() {
    validServiceAccountJson = BigtableTestUtil.createValidServiceAccountJson();
  }

  @Before
  public void setUp() throws Exception {
    server = new BigtableTestUtil.RecordingHttpServer();
  }

  @After
  public void tearDown() {
    server.close();
  }

  @Test
  public void testConfigurePipelineRecordsValidationFailuresWithoutHttpCalls() {
    BigtableSinkConfig maliciousConfig = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    assertConfigurePipelineRecordsSingleFailure(maliciousConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON);

    BigtableSinkConfig reservedOptionsConfig = baseBuilder()
      .setBigtableOptions("hbase.mapred.output.google.bigtable.endpoint.host=127.0.0.1:" + server.getPort())
      .build();
    assertConfigurePipelineRecordsSingleFailure(reservedOptionsConfig, BigtableSinkConfig.BIGTABLE_OPTIONS);
  }

  @Test
  public void testConfigurePipelineSkipsConnectWhenValidationFails() {
    // Set GOOGLE_CLOUD_PROJECT so tryGetProject() is non-null hermetically. If configurePipeline() omitted the
    // collector.getValidationFailures().isEmpty() guard when connectionParamsConfigured() is true, getConfiguration()
    // would throw on the malicious credentials and configurePipeline() would log a warning on BigtableSink's logger.
    Logger logger = (Logger) LoggerFactory.getLogger(BigtableSink.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    String previousProject = System.getProperty("GOOGLE_CLOUD_PROJECT");
    try {
      System.setProperty("GOOGLE_CLOUD_PROJECT", "test-project");
      appender.start();
      logger.addAppender(appender);
      BigtableSinkConfig emptyParamsConfig = baseBuilder()
        .setInstance("")
        .setProject("")
        .setTable("")
        .setServiceAccountJson(server.maliciousExternalAccountJson())
        .build();

      MockFailureCollector collector = new MockFailureCollector();
      new BigtableSink(emptyParamsConfig).configurePipeline(mockPipelineConfigurer(collector));
      Assert.assertFalse("Expected validation failures for empty params and malicious credentials",
                         collector.getValidationFailures().isEmpty());
      Assert.assertTrue("configurePipeline should skip getConfiguration()/connect() when validation fails",
                        appender.list.isEmpty());
      Assert.assertEquals("configurePipeline must not make outbound HTTP calls", 0, server.getHits());
    } finally {
      if (previousProject == null) {
        System.clearProperty("GOOGLE_CLOUD_PROJECT");
      } else {
        System.setProperty("GOOGLE_CLOUD_PROJECT", previousProject);
      }
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  public void testPrepareRunFailsFastBeforeConnectOnMaliciousCredentialsAndReservedOptions() {
    BigtableSinkConfig maliciousConfig = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    assertPrepareRunFailsWithSingleProperty(maliciousConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON);

    // Include non-numeric channel count so deleting the fail-fast throw before getConfiguration()/connect()
    // deterministically triggers IllegalStateException instead of ValidationException without network calls.
    BigtableSinkConfig reservedOptionsConfig = baseBuilder()
      .setBigtableOptions("hbase.mapred.output.google.bigtable.endpoint.host=127.0.0.1:" + server.getPort()
                            + "," + BigtableOptionsFactory.BIGTABLE_DATA_CHANNEL_COUNT_KEY + "=not-a-number")
      .build();
    assertPrepareRunFailsWithSingleProperty(reservedOptionsConfig, BigtableSinkConfig.BIGTABLE_OPTIONS);
    Assert.assertEquals("prepareRun must fail before connecting", 0, server.getHits());
  }

  @Test
  public void testPrepareRunRecordsConfigurationIOExceptionWithoutMisattributingToBigtableOptions() {
    // Macro on serviceAccountType bypasses validate(), causing getConfiguration() to throw IOException.
    BigtableSinkConfig unresolvedTypeConfig = baseBuilder()
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_TYPE))
      .build();
    MockFailureCollector collector = new MockFailureCollector();
    BatchSinkContext context = Mockito.mock(BatchSinkContext.class);
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    BigtableSink sink = new BigtableSink(unresolvedTypeConfig);

    ValidationException thrown = Assert.assertThrows(ValidationException.class, () -> sink.prepareRun(context));
    Assert.assertEquals(1, thrown.getFailures().size());
    ValidationFailure failure = thrown.getFailures().get(0);
    Assert.assertTrue("Expected failure message to describe configuration error, got: " + failure.getMessage(),
                      failure.getMessage().contains("Failed to prepare configuration for job"));
    Assert.assertTrue("Expected failure message to mention invalid service account type, got: " + failure.getMessage(),
                      failure.getMessage().contains("Invalid service account type"));
    Assert.assertNull(failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void testGetConfigurationFiltersReservedOptionsAndPreservesPluginTargetKeys() throws Exception {
    String options = "google.bigtable.app_profile.id=my-profile,"
      + "google.bigtable.auth.json.value=injected,"
      + "hbase.mapred.output.google.bigtable.endpoint.host=attacker.com,"
      + "google.bigtable.custom.user.agent=${google.bigtable.auth.json.value},"
      + "hbase.mapred.outputtable=wrong-table";
    BigtableSinkConfig config = baseBuilder()
      .setBigtableOptions(options)
      .build();

    Configuration conf = new BigtableSink(config).getConfiguration();

    Assert.assertEquals("my-profile", conf.get(BigtableOptionsFactory.APP_PROFILE_ID_KEY));
    Assert.assertNull(conf.get(TableOutputFormat.OUTPUT_CONF_PREFIX + BigtableOptionsFactory.BIGTABLE_HOST_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.CUSTOM_USER_AGENT_KEY));
    Assert.assertEquals(validServiceAccountJson,
                        conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));
    Assert.assertEquals("test-table", conf.get(TableOutputFormat.OUTPUT_TABLE));
  }

  @Test
  public void testGetConfigurationRejectsMaliciousCredentialsAndTableVarSubstitution() {
    BigtableSinkConfig config = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    BigtableSink sink = new BigtableSink(config);

    IOException thrown = Assert.assertThrows(IOException.class, sink::getConfiguration);
    Assert.assertTrue("Expected IOException message to mention token_url, got: " + thrown.getMessage(),
                      thrown.getMessage().contains("token_url"));
    Assert.assertEquals(0, server.getHits());

    BigtableSinkConfig badTableConfig = baseBuilder()
      .setTable("${google.bigtable.auth.json.value}")
      .build();
    IOException tableThrown = Assert.assertThrows(
      IOException.class, () -> new BigtableSink(badTableConfig).getConfiguration());
    Assert.assertTrue("Expected IOException message to mention '${', got: " + tableThrown.getMessage(),
                      tableThrown.getMessage().contains("${"));
  }

  private void assertConfigurePipelineRecordsSingleFailure(BigtableSinkConfig config, String expectedProperty) {
    MockFailureCollector collector = new MockFailureCollector();
    new BigtableSink(config).configurePipeline(mockPipelineConfigurer(collector));

    Assert.assertEquals(1, collector.getValidationFailures().size());
    Assert.assertEquals(expectedProperty,
                        collector.getValidationFailures().get(0)
                          .getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("configurePipeline must not make outbound HTTP calls", 0, server.getHits());
  }

  private static void assertPrepareRunFailsWithSingleProperty(BigtableSinkConfig config, String expectedProperty) {
    MockFailureCollector collector = new MockFailureCollector();
    BatchSinkContext context = Mockito.mock(BatchSinkContext.class);
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    BigtableSink sink = new BigtableSink(config);

    ValidationException thrown = Assert.assertThrows(ValidationException.class, () -> sink.prepareRun(context));
    Assert.assertEquals(1, thrown.getFailures().size());
    Assert.assertEquals(expectedProperty,
                        thrown.getFailures().get(0)
                          .getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  private static PipelineConfigurer mockPipelineConfigurer(MockFailureCollector collector) {
    PipelineConfigurer pipelineConfigurer = Mockito.mock(PipelineConfigurer.class);
    StageConfigurer stageConfigurer = Mockito.mock(StageConfigurer.class);
    Mockito.when(pipelineConfigurer.getStageConfigurer()).thenReturn(stageConfigurer);
    Mockito.when(stageConfigurer.getFailureCollector()).thenReturn(collector);
    Mockito.when(stageConfigurer.getInputSchema()).thenReturn(VALID_SCHEMA);
    return pipelineConfigurer;
  }

  private static BigtableSinkConfigBuilder baseBuilder() {
    return BigtableSinkConfigBuilder.aBigtableSinkConfig()
      .setReferenceName("test-ref")
      .setTable("test-table")
      .setInstance("test-instance")
      .setProject("test-project")
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(validServiceAccountJson)
      .setKeyAlias("id")
      .setColumnMappings("id=cf:id");
  }
}
