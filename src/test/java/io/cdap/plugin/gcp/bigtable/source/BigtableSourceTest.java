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

package io.cdap.plugin.gcp.bigtable.source;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.cloud.bigtable.hbase.BigtableOptionsFactory;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageConfigurer;
import io.cdap.cdap.etl.api.batch.BatchSourceContext;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.gcp.bigtable.common.BigtableTestUtil;
import io.cdap.plugin.gcp.common.GCPConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.mapreduce.TableInputFormat;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;

public class BigtableSourceTest {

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
    BigtableSourceConfig maliciousConfig = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    assertConfigurePipelineRecordsSingleFailure(maliciousConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON);

    BigtableSourceConfig reservedOptionsConfig = baseBuilder()
      .setBigtableOptions("google.bigtable.endpoint.host=127.0.0.1:" + server.getPort())
      .build();
    assertConfigurePipelineRecordsSingleFailure(reservedOptionsConfig, BigtableSourceConfig.BIGTABLE_OPTIONS);
  }

  @Test
  public void testConfigurePipelineSkipsConnectWhenValidationFails() {
    // If configurePipeline() omitted the collector.getValidationFailures().isEmpty() guard when
    // connectionParamsConfigured() is true, getConfiguration() would throw on the malicious credentials and
    // configurePipeline() would log a warning on BigtableSource's logger.
    BigtableSourceConfig emptyParamsConfig = baseBuilder()
      .setInstance("")
      .setProject("")
      .setTable("")
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();

    Logger logger = (Logger) LoggerFactory.getLogger(BigtableSource.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    try {
      appender.start();
      logger.addAppender(appender);
      MockFailureCollector collector = new MockFailureCollector();
      new BigtableSource(emptyParamsConfig).configurePipeline(mockPipelineConfigurer(collector));
      Assert.assertFalse("Expected validation failures for empty params and malicious credentials",
                         collector.getValidationFailures().isEmpty());
      Assert.assertTrue("configurePipeline should skip getConfiguration()/connect() when validation fails",
                        appender.list.isEmpty());
      Assert.assertEquals("configurePipeline must not make outbound HTTP calls", 0, server.getHits());
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  public void testPrepareRunFailsFastBeforeConnectOnMaliciousCredentialsAndReservedOptions() {
    BigtableSourceConfig maliciousConfig = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    assertPrepareRunFailsWithSingleProperty(maliciousConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON);

    // Include non-numeric channel count so deleting the fail-fast throw before getConfiguration()/connect()
    // deterministically triggers IllegalStateException instead of ValidationException without network calls.
    BigtableSourceConfig reservedOptionsConfig = baseBuilder()
      .setBigtableOptions("google.bigtable.endpoint.host=127.0.0.1:" + server.getPort()
                            + "," + BigtableOptionsFactory.BIGTABLE_DATA_CHANNEL_COUNT_KEY + "=not-a-number")
      .build();
    assertPrepareRunFailsWithSingleProperty(reservedOptionsConfig, BigtableSourceConfig.BIGTABLE_OPTIONS);
    Assert.assertEquals("prepareRun must fail before connecting", 0, server.getHits());
  }

  @Test
  public void testPrepareRunFailsFastAfterGetConfigurationScanErrorBeforeConnect() {
    // Marking COLUMN_MAPPINGS as a macro skips config.validate() column parsing, so getConfiguredScanForJob()
    // inside getConfiguration() records the failure; non-numeric channel count guarantees an offline
    // IllegalStateException if prepareRun() fails to throw before validateOutputSchema().
    BigtableSourceConfig badColumnMapping = baseBuilder()
      .setColumnMappings("invalid-column=id")
      .setMacroFields(Collections.singleton(BigtableSourceConfig.COLUMN_MAPPINGS))
      .setBigtableOptions(BigtableOptionsFactory.BIGTABLE_DATA_CHANNEL_COUNT_KEY + "=not-a-number")
      .build();
    assertPrepareRunFailsWithSingleProperty(badColumnMapping, BigtableSourceConfig.COLUMN_MAPPINGS);
  }

  @Test
  public void testPrepareRunRecordsConfigurationIOExceptionWithoutMisattributingToBigtableOptions() {
    // Macro on serviceAccountType bypasses validate(), causing getConfiguration() to throw IOException.
    BigtableSourceConfig unresolvedTypeConfig = baseBuilder()
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_TYPE))
      .build();
    MockFailureCollector collector = new MockFailureCollector();
    BatchSourceContext context = Mockito.mock(BatchSourceContext.class);
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    BigtableSource source = new BigtableSource(unresolvedTypeConfig);

    ValidationException thrown = Assert.assertThrows(ValidationException.class, () -> source.prepareRun(context));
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
      + "google.bigtable.endpoint.host=attacker.com,"
      + "google.bigtable.custom.user.agent=${google.bigtable.auth.json.value},"
      + "hbase.mapreduce.inputtable=wrong-table,"
      + "hbase.mapreduce.inputtable.shufflemaps=false";
    BigtableSourceConfig config = baseBuilder()
      .setBigtableOptions(options)
      .build();

    MockFailureCollector collector = new MockFailureCollector();
    Configuration conf = new BigtableSource(config).getConfiguration(collector);

    Assert.assertEquals(0, collector.getValidationFailures().size());
    Assert.assertEquals("my-profile", conf.get(BigtableOptionsFactory.APP_PROFILE_ID_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_HOST_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.CUSTOM_USER_AGENT_KEY));
    Assert.assertEquals(validServiceAccountJson,
                        conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));
    Assert.assertEquals("test-table", conf.get(TableInputFormat.INPUT_TABLE));
    Assert.assertTrue(conf.getBoolean(TableInputFormat.SHUFFLE_MAPS, false));
    Assert.assertNotNull(conf.get(TableInputFormat.SCAN));
  }

  @Test
  public void testGetConfigurationRejectsMaliciousCredentialsAndTableVarSubstitution() {
    BigtableSourceConfig config = baseBuilder()
      .setServiceAccountJson(server.maliciousExternalAccountJson())
      .build();
    MockFailureCollector collector = new MockFailureCollector();
    BigtableSource source = new BigtableSource(config);

    IOException thrown = Assert.assertThrows(IOException.class, () -> source.getConfiguration(collector));
    Assert.assertTrue("Expected IOException message to mention token_url, got: " + thrown.getMessage(),
                      thrown.getMessage().contains("token_url"));
    Assert.assertEquals(0, server.getHits());

    BigtableSourceConfig badTableConfig = baseBuilder()
      .setTable("${google.bigtable.auth.json.value}")
      .build();
    IOException tableThrown = Assert.assertThrows(
      IOException.class, () -> new BigtableSource(badTableConfig).getConfiguration(new MockFailureCollector()));
    Assert.assertTrue("Expected IOException message to mention '${', got: " + tableThrown.getMessage(),
                      tableThrown.getMessage().contains("${"));
  }

  private void assertConfigurePipelineRecordsSingleFailure(BigtableSourceConfig config, String expectedProperty) {
    MockFailureCollector collector = new MockFailureCollector();
    new BigtableSource(config).configurePipeline(mockPipelineConfigurer(collector));

    Assert.assertEquals(1, collector.getValidationFailures().size());
    Assert.assertEquals(expectedProperty,
                        collector.getValidationFailures().get(0)
                          .getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("configurePipeline must not make outbound HTTP calls", 0, server.getHits());
  }

  private static void assertPrepareRunFailsWithSingleProperty(BigtableSourceConfig config, String expectedProperty) {
    MockFailureCollector collector = new MockFailureCollector();
    BatchSourceContext context = Mockito.mock(BatchSourceContext.class);
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    BigtableSource source = new BigtableSource(config);

    ValidationException thrown = Assert.assertThrows(ValidationException.class, () -> source.prepareRun(context));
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
    return pipelineConfigurer;
  }

  private static BigtableSourceConfigBuilder baseBuilder() {
    return BigtableSourceConfigBuilder.aBigtableSourceConfig()
      .setReferenceName("test-ref")
      .setTable("test-table")
      .setInstance("test-instance")
      .setProject("test-project")
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(validServiceAccountJson)
      .setKeyAlias("id")
      .setColumnMappings("cf:id=id")
      .setOnError("fail-pipeline")
      .setSchema(VALID_SCHEMA.toString());
  }
}
