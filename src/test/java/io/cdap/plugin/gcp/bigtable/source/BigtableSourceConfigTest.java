/*
 * Copyright © 2019 Cask Data, Inc.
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

import com.google.bigtable.repackaged.com.google.cloud.ServiceOptions;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.common.Constants;
import io.cdap.plugin.gcp.bigtable.common.BigtableTestUtil;
import io.cdap.plugin.gcp.common.GCPConfig;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;

public class BigtableSourceConfigTest {
  private static final String VALID_REF = "test-ref";
  private static final String VALID_TABLE = "test-table";
  private static final String VALID_INSTANCE = "test-instance";
  private static final String VALID_COLUMN_MAPPING = "test-family:id=id";
  private static final String VALID_BIGTABLE_OPTIONS = "";
  private static final String VALID_PROJECT = "test-project";
  private static final String VALID_SERVICE_ACCOUNT_TYPE = "filePath";
  private static final String VALID_KEY_ALIAS = "test-alias";
  private static final String VALID_SCAN_ROW_START = "test-scan-row-start";
  private static final String VALID_SCAN_ROW_STOP = "test-scan-row-stop";
  private static final Long VALID_SCAN_TIME_RANGE_START = 0L;
  private static final Long VALID_SCAN_TIME_RANGE_STOP = 1L;
  private static final String VALID_ON_ERROR = "fail-pipeline";
  private static final String VALID_SCHEMA =
    Schema.recordOf("record", Schema.Field.of("id", Schema.of(Schema.Type.LONG))).toString();

  @ClassRule
  public static TemporaryFolder temporaryFolder = new TemporaryFolder();

  private static String validAccountFilePath;

  @BeforeClass
  public static void setUpClass() throws Exception {
    String validServiceAccountJson = BigtableTestUtil.createValidServiceAccountJson();
    File keyFile = temporaryFolder.newFile("valid-credentials.json");
    Files.write(keyFile.toPath(), validServiceAccountJson.getBytes(StandardCharsets.UTF_8));
    validAccountFilePath = keyFile.getAbsolutePath();
  }

  @Test
  public void testValidateValidConfig() {
    BigtableSourceConfig config = getBuilder()
      .build();

    MockFailureCollector collector = new MockFailureCollector();
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testValidateDelegatesServiceAccountValidation() {
    String malicious = BigtableTestUtil.createMaliciousExternalAccountJson(
      "http://127.0.0.1:1/meta", "http://127.0.0.1:1/steal");
    BigtableSourceConfig config = getBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceFilePath(null)
      .setServiceAccountJson(malicious)
      .build();

    ValidationFailure failure = validateConfigValidationFail(config, GCPConfig.NAME_SERVICE_ACCOUNT_JSON);
    Assert.assertTrue("Expected failure message to mention token_url, got: " + failure.getMessage(),
                      failure.getMessage().contains("token_url"));
  }

  @Test
  public void testValidateDelegatesBigtableOptionsAndRespectsMacro() {
    BigtableSourceConfig reserved = getBuilder()
      .setBigtableOptions("google.bigtable.auth.json.value=foo")
      .build();
    validateConfigValidationFail(reserved, BigtableSourceConfig.BIGTABLE_OPTIONS);

    BigtableSourceConfig benign = getBuilder()
      .setBigtableOptions("google.bigtable.app_profile.id=my-profile,"
                            + "google.bigtable.rpc.timeout.ms=60000,"
                            + "google.bigtable.endpoint.host=bigtable-xyz.p.googleapis.com")
      .build();
    MockFailureCollector benignCollector = new MockFailureCollector();
    benign.validate(benignCollector);
    Assert.assertEquals(0, benignCollector.getValidationFailures().size());

    BigtableSourceConfig macroOptions = getBuilder()
      .setBigtableOptions("google.bigtable.auth.json.value=foo")
      .setMacroFields(Collections.singleton(BigtableSourceConfig.BIGTABLE_OPTIONS))
      .build();
    MockFailureCollector macroCollector = new MockFailureCollector();
    macroOptions.validate(macroCollector);
    Assert.assertEquals(0, macroCollector.getValidationFailures().size());
  }

  @Test
  public void testValidateRejectsHadoopVarSubstitutionInConnectionFields() {
    validateConfigValidationFail(getBuilder().setTable("${env.PATH}").build(), BigtableSourceConfig.TABLE);
    validateConfigValidationFail(getBuilder().setInstance("${env.PATH}").build(), BigtableSourceConfig.INSTANCE);
    validateConfigValidationFail(getBuilder().setProject("${env.PATH}").build(), BigtableSourceConfig.NAME_PROJECT);

    BigtableSourceConfig macroFieldsConfig = getBuilder()
      .setTable("${table}")
      .setInstance("${instance}")
      .setProject("${project}")
      .setMacroFields(new HashSet<>(Arrays.asList(
        BigtableSourceConfig.TABLE, BigtableSourceConfig.INSTANCE, BigtableSourceConfig.NAME_PROJECT)))
      .build();
    MockFailureCollector macroCollector = new MockFailureCollector();
    macroFieldsConfig.validate(macroCollector);
    Assert.assertEquals(0, macroCollector.getValidationFailures().size());
  }

  @Test
  public void testValidateReference() {
    BigtableSourceConfig config = getBuilder()
      .setReferenceName("")
      .build();

    validateConfigValidationFail(config, Constants.Reference.REFERENCE_NAME);
  }

  @Test
  public void testValidateMissingTable() {
    BigtableSourceConfig config = getBuilder()
      .setTable(null)
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.TABLE);
  }

  @Test
  public void testValidateMissingInstanceId() {
    BigtableSourceConfig config = getBuilder()
      .setInstance(null)
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.INSTANCE);
  }

  @Test
  public void testValidateMissingProjectId() {
    Assume.assumeTrue(ServiceOptions.getDefaultProjectId() == null);

    BigtableSourceConfig config = getBuilder()
      .setProject(null)
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.NAME_PROJECT);
  }

  @Test
  public void testValidateMissingCredentialsFile() {
    BigtableSourceConfig config = getBuilder()
      .setServiceFilePath("/tmp/non_existing_file")
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.NAME_SERVICE_ACCOUNT_FILE_PATH);
  }

  @Test
  public void testValidateMissingErrorHandling() {
    BigtableSourceConfig config = getBuilder()
      .setOnError("")
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.ON_ERROR);
  }

  @Test
  public void testValidateMissingSchema() {
    BigtableSourceConfig config = getBuilder()
      .setSchema(null)
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.SCHEMA);
  }

  @Test
  public void testValidateInvalidSchema() {
    BigtableSourceConfig config = getBuilder()
      .setSchema("")
      .build();

    validateConfigValidationFail(config, BigtableSourceConfig.SCHEMA);
  }

  @Test
  public void testValidateInvalidFieldNameInSchema() {
    BigtableSourceConfig config = getBuilder()
      .setSchema(Schema.recordOf("record", Schema.Field.of("my_id", Schema.of(Schema.Type.LONG))).toString())
      .build();

    validateOutputValidationFail(config, "my_id");
  }

  @Test
  public void testValidateNoColumnInMapping() {
    BigtableSourceConfig config = getBuilder()
      .setColumnMappings("test-family:id=my_id") // no mapping for 'id' column
      .build();

    validateOutputValidationFail(config, "id");
  }

  @Test
  public void testValidateNoMappedColumnsInSchema() {
    BigtableSourceConfig config = getBuilder()
      .setSchema(
        Schema.recordOf(
          "record",
          Schema.Field.of("id", Schema.of(Schema.Type.INT)),
          Schema.Field.of("age", Schema.of(Schema.Type.INT))
        ).toString())
      .build();

    validateOutputValidationFail(config, "age");
  }

  private static BigtableSourceConfigBuilder getBuilder() {
    return BigtableSourceConfigBuilder.aBigtableSourceConfig()
      .setReferenceName(VALID_REF)
      .setTable(VALID_TABLE)
      .setInstance(VALID_INSTANCE)
      .setProject(VALID_PROJECT)
      .setServiceAccountType(VALID_SERVICE_ACCOUNT_TYPE)
      .setServiceFilePath(validAccountFilePath)
      .setScanRowStart(VALID_SCAN_ROW_START)
      .setScanRowStop(VALID_SCAN_ROW_STOP)
      .setScanTimeRangeStart(VALID_SCAN_TIME_RANGE_START)
      .setScanTimeRangeStop(VALID_SCAN_TIME_RANGE_STOP)
      .setOnError(VALID_ON_ERROR)
      .setKeyAlias(VALID_KEY_ALIAS)
      .setSchema(VALID_SCHEMA)
      .setColumnMappings(VALID_COLUMN_MAPPING)
      .setBigtableOptions(VALID_BIGTABLE_OPTIONS);
  }

  private static ValidationFailure validateConfigValidationFail(BigtableSourceConfig config, String propertyValue,
                                                                String outputField) {
    FailureCollector collector = new MockFailureCollector();
    ValidationFailure failure;
    try {
      config.validate(collector);
      Assert.assertEquals(1, collector.getValidationFailures().size());
      failure = collector.getValidationFailures().get(0);
    } catch (ValidationException e) {
      // it is possible that validation exception was thrown during validation. so catch the exception
      Assert.assertEquals(1, e.getFailures().size());
      failure = e.getFailures().get(0);
    }

    if (outputField != null) {
      Assert.assertEquals(outputField, failure.getCauses().get(0).getAttribute(CauseAttributes.OUTPUT_SCHEMA_FIELD));
    } else {
      Assert.assertEquals(propertyValue, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
    return failure;
  }

  private static ValidationFailure validateConfigValidationFail(BigtableSourceConfig config, String propertyValue) {
    return validateConfigValidationFail(config, propertyValue, null);
  }

  private static void validateOutputValidationFail(BigtableSourceConfig config, String outputField) {
    validateConfigValidationFail(config, null, outputField);
  }
}
