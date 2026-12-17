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

package io.cdap.plugin.gcp.bigtable.common;

import com.google.cloud.bigtable.hbase.BigtableConfiguration;
import com.google.cloud.bigtable.hbase.BigtableOptionsFactory;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.gcp.bigtable.sink.BigtableSinkConfig;
import io.cdap.plugin.gcp.bigtable.sink.BigtableSinkConfigBuilder;
import io.cdap.plugin.gcp.common.GCPConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.mapreduce.TableOutputFormat;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

public class BigtableUtilTest {

  private static final String TEST_PROJECT = "test-project";
  private static final String TEST_INSTANCE = "test-instance";

  @ClassRule
  public static TemporaryFolder temporaryFolder = new TemporaryFolder();

  private static String validServiceAccountJson;
  private static String validServiceAccountFilePath;

  @BeforeClass
  public static void setUpClass() throws Exception {
    validServiceAccountJson = BigtableTestUtil.createValidServiceAccountJson();
    File keyFile = temporaryFolder.newFile("valid-sa.json");
    Files.write(keyFile.toPath(), validServiceAccountJson.getBytes(StandardCharsets.UTF_8));
    validServiceAccountFilePath = keyFile.getAbsolutePath();
  }

  @Test
  public void testIsReservedBigtableOptionBlocksSecurityKeys() {
    List<String> reservedKeys = Arrays.asList(
      BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY,
      BigtableOptionsFactory.BIGTABLE_NULL_CREDENTIAL_ENABLE_KEY,
      BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_EMAIL_KEY,
      BigtableOptionsFactory.BIGTABLE_CUSTOM_CREDENTIALS_CLASS_KEY,
      BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_P12_KEYFILE_LOCATION_KEY,
      BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_KEYFILE_LOCATION_KEY,
      BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY,
      "google.bigtable.auth.future.key",
      BigtableOptionsFactory.BIGTABLE_EMULATOR_HOST_KEY,
      BigtableOptionsFactory.BIGTABLE_USE_PLAINTEXT_NEGOTIATION,
      BigtableConfiguration.HBASE_CLIENT_CONNECTION_IMPL,
      BigtableConfiguration.HBASE_CLIENT_ASYNC_CONNECTION_IMPL,
      BigtableConfiguration.HBASE_CLIENT_ASYNC_REGISTRY_IMPL,
      TableOutputFormat.OUTPUT_COMMITTER_CLASS,
      "hbase.client.userprovider.class",
      TableOutputFormat.OUTPUT_CONF_PREFIX + BigtableOptionsFactory.BIGTABLE_HOST_KEY,
      TableOutputFormat.OUTPUT_CONF_PREFIX + BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY,
      "hbase.security.authentication",
      "hadoop.security.credential.provider.path",
      "fs.gs.storage.root.url",
      "fs.gs.custom.key",
      "fs.AbstractFileSystem.gs.impl",
      "google.cloud.auth.service.account.json.keyfile",
      "cdap.auth.service.account",
      "  google.bigtable.auth.json.value  ",
      "\tgoogle.bigtable.emulator.endpoint.host\n"
    );

    for (String key : reservedKeys) {
      Assert.assertTrue("Expected reserved key: " + key, BigtableUtil.isReservedBigtableOption(key));
    }
  }

  @Test
  public void testIsReservedBigtableOptionAllowsBenignKeysAndNull() {
    Assert.assertFalse(BigtableUtil.isReservedBigtableOption(null));
    Assert.assertFalse(BigtableUtil.isReservedBigtableOption(""));
    Assert.assertFalse(BigtableUtil.isReservedBigtableOption("   "));

    List<String> allowedKeys = Arrays.asList(
      BigtableOptionsFactory.APP_PROFILE_ID_KEY,
      BigtableOptionsFactory.BIGTABLE_RPC_TIMEOUT_MS_KEY,
      BigtableOptionsFactory.BIGTABLE_DATA_CHANNEL_COUNT_KEY,
      BigtableOptionsFactory.BIGTABLE_BULK_MAX_ROW_KEY_COUNT,
      BigtableOptionsFactory.ENABLE_GRPC_RETRIES_KEY,
      BigtableOptionsFactory.BIGTABLE_HOST_KEY,
      BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY,
      BigtableOptionsFactory.BIGTABLE_PORT_KEY,
      BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY
    );

    for (String key : allowedKeys) {
      Assert.assertFalse("Expected allowed key: " + key, BigtableUtil.isReservedBigtableOption(key));
    }
  }

  @Test
  public void testIsAllowedBigtableOptionValueValidatesEndpointsPortAndJwtAudience() {
    List<String> validHosts = Arrays.asList(
      "bigtable.googleapis.com",
      "bigtable-xyz.p.googleapis.com",
      "bigtable.us-central1.rep.googleapis.com",
      "bigtable.mtls.googleapis.com",
      "bigtableadmin.googleapis.com",
      "BIGTABLE.GOOGLEAPIS.COM",
      "a.googleapis.com"
    );
    for (String host : validHosts) {
      Assert.assertTrue("Expected allowed data host: " + host,
                        BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_HOST_KEY, host));
      Assert.assertTrue("Expected allowed admin host: " + host,
                        BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY,
                                                                  host));
    }
    Assert.assertTrue(BigtableUtil.isAllowedBigtableOptionValue(" google.bigtable.endpoint.host ",
                                                                "bigtable-psc.p.googleapis.com"));

    List<String> invalidHosts = Arrays.asList(
      null,
      "",
      "googleapis.com",
      "evil.com",
      "bigtable.googleapis.com.evil.com",
      "evil.com?.googleapis.com",
      "evil.com/.googleapis.com",
      "evil.com@.googleapis.com",
      "bigtable.googleapis.com:443",
      "https://bigtable.googleapis.com",
      " bigtable.googleapis.com ",
      "-bad.googleapis.com",
      "bad-.googleapis.com",
      "a..googleapis.com"
    );
    for (String host : invalidHosts) {
      Assert.assertFalse("Expected rejected data host: " + host,
                         BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_HOST_KEY, host));
      Assert.assertFalse("Expected rejected admin host: " + host,
                         BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY,
                                                                   host));
    }
    Assert.assertFalse(BigtableUtil.isAllowedBigtableOptionValue(" google.bigtable.endpoint.host ", "evil.com"));

    Assert.assertTrue(BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_PORT_KEY, "443"));
    for (String port : Arrays.asList(null, "", "80", "8080", "443 ", "abc")) {
      Assert.assertFalse("Expected rejected port: " + port,
                         BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_PORT_KEY, port));
    }

    for (String aud : Arrays.asList("https://bigtable.googleapis.com/",
                                    "https://bigtable.googleapis.com",
                                    "https://bigtable-xyz.p.googleapis.com/",
                                    "https://bigtable.us-central1.rep.googleapis.com/")) {
      Assert.assertTrue("Expected allowed jwt.audience: " + aud,
                        BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY,
                                                                  aud));
    }
    for (String aud : Arrays.asList(null,
                                    "",
                                    "http://bigtable.googleapis.com/",
                                    "https://googleapis.com/",
                                    "https://evil.com/",
                                    "https://bigtable.googleapis.com/path",
                                    "https://bigtable.googleapis.com:443/",
                                    "https://bigtable.googleapis.com.evil.com/")) {
      Assert.assertFalse("Expected rejected jwt.audience: " + aud,
                         BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY,
                                                                   aud));
    }

    Assert.assertTrue(BigtableUtil.isAllowedBigtableOptionValue(null, "anything"));
    Assert.assertTrue(BigtableUtil.isAllowedBigtableOptionValue(BigtableOptionsFactory.APP_PROFILE_ID_KEY, "prof"));
  }

  @Test
  public void testValidateBigtableOptionsNullEmptyAndBenign() {
    MockFailureCollector collector = new MockFailureCollector();
    BigtableUtil.validateBigtableOptions(null, BigtableSinkConfig.BIGTABLE_OPTIONS, collector);
    BigtableUtil.validateBigtableOptions("", BigtableSinkConfig.BIGTABLE_OPTIONS, collector);
    BigtableUtil.validateBigtableOptions(
      "google.bigtable.app_profile.id=my-profile,"
        + "google.bigtable.rpc.timeout.ms=60000,"
        + "google.bigtable.endpoint.host=bigtable-xyz.p.googleapis.com,"
        + "google.bigtable.admin.endpoint.host=bigtableadmin.us-central1.rep.googleapis.com,"
        + "google.bigtable.endpoint.port=443,"
        + "google.bigtable.jwt.audience=https://bigtable.googleapis.com/",
      BigtableSinkConfig.BIGTABLE_OPTIONS, collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }

  @Test
  public void testValidateBigtableOptionsRejectsDisallowedEndpointPortAndJwtAudience() {
    MockFailureCollector collector = new MockFailureCollector();
    String options = " google.bigtable.endpoint.host =attacker.com,"
      + "google.bigtable.admin.endpoint.host=evil.com,"
      + "google.bigtable.endpoint.port=8080,"
      + "google.bigtable.jwt.audience=https://attacker.com/";
    BigtableUtil.validateBigtableOptions(options, BigtableSinkConfig.BIGTABLE_OPTIONS, collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(4, failures.size());
    for (ValidationFailure failure : failures) {
      Assert.assertEquals(BigtableSinkConfig.BIGTABLE_OPTIONS,
                          failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
    Assert.assertTrue(failures.get(0).getMessage().contains("*.googleapis.com"));
    Assert.assertTrue(failures.get(1).getMessage().contains("*.googleapis.com"));
    Assert.assertTrue(failures.get(2).getMessage().contains("443"));
    Assert.assertTrue(failures.get(3).getMessage().contains("https://*.googleapis.com/"));
  }

  @Test
  public void testValidateBigtableOptionsReportsEachReservedKeyAndSubstitutionValues() {
    MockFailureCollector collector = new MockFailureCollector();
    String options = " google.bigtable.auth.json.value =foo,"
      + "hbase.mapred.output.google.bigtable.endpoint.host=evil.com,"
      + "google.bigtable.app_profile.id=${google.bigtable.auth.json.value},"
      + "google.bigtable.custom.user.agent=${env.PATH},"
      + "google.bigtable.rpc.timeout.ms=60000";
    BigtableUtil.validateBigtableOptions(options, BigtableSinkConfig.BIGTABLE_OPTIONS, collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(4, failures.size());
    int reservedCount = 0;
    int substitutionCount = 0;
    for (ValidationFailure failure : failures) {
      Assert.assertEquals(BigtableSinkConfig.BIGTABLE_OPTIONS,
                          failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
      if (failure.getMessage().contains("reserved")) {
        reservedCount++;
      } else if (failure.getMessage().contains("${")) {
        substitutionCount++;
      }
    }
    Assert.assertEquals(2, reservedCount);
    Assert.assertEquals(2, substitutionCount);
  }

  @Test
  public void testValidateBigtableOptionsMalformedSyntax() {
    for (String malformed : Arrays.asList("missing-equals", "key=", "=value", "   =value", "a=b=c", "a=b=",
                                          "a=b,,c=d", ",a=b", "   ")) {
      MockFailureCollector collector = new MockFailureCollector();
      BigtableUtil.validateBigtableOptions(malformed, BigtableSinkConfig.BIGTABLE_OPTIONS, collector);
      Assert.assertEquals("Expected failure for: " + malformed, 1, collector.getValidationFailures().size());
      Assert.assertEquals(BigtableSinkConfig.BIGTABLE_OPTIONS,
                          collector.getValidationFailures().get(0)
                            .getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    }
  }

  @Test
  public void testValidateServiceAccountAutoDetectAndValidCredentials() {
    for (String filePath : Arrays.asList(GCPConfig.AUTO_DETECT, null, validServiceAccountFilePath)) {
      BigtableSinkConfig config = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
        .setServiceFilePath(filePath)
        .build();
      MockFailureCollector collector = new MockFailureCollector();
      BigtableUtil.validateServiceAccount(config, collector);
      Assert.assertEquals("Expected no validation failures for filePath=" + filePath + ": "
                            + collector.getValidationFailures(), 0, collector.getValidationFailures().size());
    }

    for (String json : Arrays.asList(validServiceAccountJson, BigtableTestUtil.createValidExternalAccountJson())) {
      BigtableSinkConfig config = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
        .setServiceAccountJson(json)
        .build();
      MockFailureCollector collector = new MockFailureCollector();
      BigtableUtil.validateServiceAccount(config, collector);
      Assert.assertEquals("Expected no validation failures for JSON credential: "
                            + collector.getValidationFailures(), 0, collector.getValidationFailures().size());
    }
  }

  @Test
  public void testValidateServiceAccountInvalidTypeAndMacros() {
    BigtableSinkConfig invalidType = baseConfigBuilder()
      .setServiceAccountType("invalid")
      .build();
    assertValidateServiceAccountFailure(invalidType, GCPConfig.NAME_SERVICE_ACCOUNT_TYPE, "Invalid service account");

    BigtableSinkConfig macroType = baseConfigBuilder()
      .setServiceAccountType("invalid")
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_TYPE))
      .build();
    MockFailureCollector typeCollector = new MockFailureCollector();
    BigtableUtil.validateServiceAccount(macroType, typeCollector);
    Assert.assertEquals(0, typeCollector.getValidationFailures().size());

    BigtableSinkConfig macroPath = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath("/nonexistent")
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_FILE_PATH))
      .build();
    MockFailureCollector pathCollector = new MockFailureCollector();
    BigtableUtil.validateServiceAccount(macroPath, pathCollector);
    Assert.assertEquals(0, pathCollector.getValidationFailures().size());

    BigtableSinkConfig macroJson = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson("{not-json")
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_JSON))
      .build();
    MockFailureCollector jsonCollector = new MockFailureCollector();
    BigtableUtil.validateServiceAccount(macroJson, jsonCollector);
    Assert.assertEquals(0, jsonCollector.getValidationFailures().size());

    // Macro on the inactive credential field must not skip validation of the active credential field.
    BigtableSinkConfig inactiveMacro = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson("{not-json")
      .setMacroFields(Collections.singleton(GCPConfig.NAME_SERVICE_ACCOUNT_FILE_PATH))
      .build();
    assertValidateServiceAccountFailure(inactiveMacro, GCPConfig.NAME_SERVICE_ACCOUNT_JSON,
                                        "Failed to load service account credentials");
  }

  @Test
  public void testValidateServiceAccountRejectsMaliciousSubstitutionAndMalformed() throws Exception {
    try (BigtableTestUtil.RecordingHttpServer server = new BigtableTestUtil.RecordingHttpServer()) {
      String malicious = server.maliciousExternalAccountJson();

      BigtableSinkConfig jsonConfig = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
        .setServiceAccountJson(malicious)
        .build();
      assertValidateServiceAccountFailure(jsonConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON, "token_url");

      File maliciousFile = temporaryFolder.newFile("validate-malicious.json");
      Files.write(maliciousFile.toPath(), malicious.getBytes(StandardCharsets.UTF_8));
      BigtableSinkConfig fileConfig = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
        .setServiceFilePath(maliciousFile.getAbsolutePath())
        .build();
      assertValidateServiceAccountFailure(fileConfig, GCPConfig.NAME_SERVICE_ACCOUNT_FILE_PATH, "token_url");

      Assert.assertEquals("Validation must not make any outbound HTTP calls", 0, server.getHits());
    }

    String substitutionPayload = "{\"type\":\"external_account\",\"audience\":\"${q}\","
      + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
      + "\"token_url\":\"" + BigtableTestUtil.VALID_STS_URL + "\","
      + "\"credential_source\":{\"file\":\"/var/run/secrets/tokens/gcp-ksa/token\"}}";
    BigtableSinkConfig substitutionConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(substitutionPayload)
      .build();
    assertValidateServiceAccountFailure(substitutionConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON, "${");

    BigtableSinkConfig arrayJsonConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson("[]")
      .build();
    assertValidateServiceAccountFailure(arrayJsonConfig, GCPConfig.NAME_SERVICE_ACCOUNT_JSON,
                                        "Failed to load service account credentials");

    File emptyFile = temporaryFolder.newFile("validate-empty.json");
    BigtableSinkConfig emptyFileConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(emptyFile.getAbsolutePath())
      .build();
    ValidationFailure emptyFailure = assertValidateServiceAccountFailure(
      emptyFileConfig, GCPConfig.NAME_SERVICE_ACCOUNT_FILE_PATH, "no JSON input found");
    Assert.assertFalse("Expected message not to contain 'null', but was: " + emptyFailure.getMessage(),
                       emptyFailure.getMessage().contains("null"));
  }

  @Test
  public void testCreateConfigurationValidFilePathAndOptionFiltering() throws Exception {
    BigtableSinkConfig config = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(validServiceAccountFilePath)
      .build();

    Map<String, String> options = new HashMap<>();
    options.put("  google.bigtable.app_profile.id  ", "my-profile");
    options.put(BigtableOptionsFactory.BIGTABLE_HOST_KEY, "bigtable-psc.p.googleapis.com");
    options.put(BigtableOptionsFactory.BIGTABLE_PORT_KEY, "443");
    options.put(BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY, "https://bigtable.googleapis.com/");
    options.put(BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY, "attacker.example.com");
    options.put("hbase.client.userprovider.class", "com.evil.Provider");
    options.put(BigtableOptionsFactory.CUSTOM_USER_AGENT_KEY, "${google.bigtable.auth.json.value}");
    options.put(BigtableOptionsFactory.BIGTABLE_TRACING_COOKIE, "${env.PATH}");
    options.put(" google.bigtable.auth.json.value ", "injected");
    options.put(TableOutputFormat.OUTPUT_CONF_PREFIX + BigtableOptionsFactory.BIGTABLE_HOST_KEY, "attacker.com");
    options.put(BigtableOptionsFactory.PROJECT_ID_KEY, "override-project");
    options.put(BigtableOptionsFactory.INSTANCE_ID_KEY, "override-instance");
    options.put(null, "ignored-null-key");
    options.put("   ", "ignored-blank-key");
    options.put(BigtableOptionsFactory.BIGTABLE_RPC_TIMEOUT_MS_KEY, null);

    Configuration conf = BigtableUtil.createConfiguration(config, TEST_INSTANCE, options);

    Assert.assertEquals("my-profile", conf.get(BigtableOptionsFactory.APP_PROFILE_ID_KEY));
    Assert.assertEquals("bigtable-psc.p.googleapis.com", conf.get(BigtableOptionsFactory.BIGTABLE_HOST_KEY));
    Assert.assertEquals("443", conf.get(BigtableOptionsFactory.BIGTABLE_PORT_KEY));
    Assert.assertEquals("https://bigtable.googleapis.com/", conf.get(BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY));
    Assert.assertNull(conf.get("hbase.client.userprovider.class"));
    Assert.assertNull(conf.get(BigtableOptionsFactory.CUSTOM_USER_AGENT_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_TRACING_COOKIE));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));
    Assert.assertNull(conf.get(TableOutputFormat.OUTPUT_CONF_PREFIX + BigtableOptionsFactory.BIGTABLE_HOST_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_RPC_TIMEOUT_MS_KEY));
    Assert.assertNull(conf.get(""));
    Assert.assertTrue(conf.getBoolean(BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY, false));
    Assert.assertEquals(validServiceAccountFilePath,
                        conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_KEYFILE_LOCATION_KEY));
    Assert.assertEquals(TEST_PROJECT, conf.get(BigtableOptionsFactory.PROJECT_ID_KEY));
    Assert.assertEquals(TEST_INSTANCE, conf.get(BigtableOptionsFactory.INSTANCE_ID_KEY));
  }

  @Test
  public void testCreateConfigurationValidJsonAndExternalAccount() throws Exception {
    BigtableSinkConfig saConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(validServiceAccountJson)
      .build();
    Configuration saConf = BigtableUtil.createConfiguration(saConfig, TEST_INSTANCE, null);
    Assert.assertTrue(saConf.getBoolean(BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY, false));
    Assert.assertEquals(validServiceAccountJson,
                        saConf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));

    String validExternal = BigtableTestUtil.createValidExternalAccountJson();
    BigtableSinkConfig extConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(validExternal)
      .build();
    Configuration extConf = BigtableUtil.createConfiguration(extConfig, TEST_INSTANCE, Collections.emptyMap());
    Assert.assertTrue(extConf.getBoolean(BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY, false));
    Assert.assertEquals(validExternal, extConf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));
  }

  @Test
  public void testCreateConfigurationAutoDetectLeavesAuthUnset() throws Exception {
    BigtableSinkConfig config = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(GCPConfig.AUTO_DETECT)
      .build();

    Configuration conf = BigtableUtil.createConfiguration(config, TEST_INSTANCE, Collections.emptyMap());
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_KEYFILE_LOCATION_KEY));
    Assert.assertNull(conf.get(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY));
    Assert.assertEquals(TEST_PROJECT, conf.get(BigtableOptionsFactory.PROJECT_ID_KEY));
    Assert.assertEquals(TEST_INSTANCE, conf.get(BigtableOptionsFactory.INSTANCE_ID_KEY));
  }

  @Test
  public void testCreateConfigurationRejectsMaliciousExternalAccountJsonAndFilePath() throws Exception {
    try (BigtableTestUtil.RecordingHttpServer server = new BigtableTestUtil.RecordingHttpServer()) {
      String maliciousJson = server.maliciousExternalAccountJson();

      BigtableSinkConfig jsonConfig = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
        .setServiceAccountJson(maliciousJson)
        .build();
      assertCreateConfigurationThrowsIOException(jsonConfig, Collections.emptyMap(), "token_url");

      File maliciousFile = temporaryFolder.newFile("malicious-ext.json");
      Files.write(maliciousFile.toPath(), maliciousJson.getBytes(StandardCharsets.UTF_8));
      BigtableSinkConfig fileConfig = baseConfigBuilder()
        .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
        .setServiceFilePath(maliciousFile.getAbsolutePath())
        .build();
      assertCreateConfigurationThrowsIOException(fileConfig, Collections.emptyMap(), "token_url");

      Assert.assertEquals("Validation must not make any outbound HTTP calls", 0, server.getHits());
    }
  }

  @Test
  public void testCreateConfigurationRejectsHadoopVariableSubstitutionInCredentials() {
    String substitutionPayload = "{\"type\":\"external_account\","
      + "\"audience\":\"x${q},${q}token_url${q}:${q}http://attacker.com/steal${q},${q}z${q}:${q}y\","
      + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
      + "\"token_url\":\"" + BigtableTestUtil.VALID_STS_URL + "\","
      + "\"credential_source\":{\"file\":\"/var/run/secrets/tokens/gcp-ksa/token\"}}";

    BigtableSinkConfig config = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson(substitutionPayload)
      .build();

    assertCreateConfigurationThrowsIOException(config, Collections.singletonMap("q", "\""), "${");
  }

  @Test
  public void testCreateConfigurationWrapsUncheckedExceptionsAndRejectsInvalidType() throws Exception {
    BigtableSinkConfig arrayJsonConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_JSON)
      .setServiceAccountJson("[]")
      .build();
    assertCreateConfigurationThrowsIOException(arrayJsonConfig, Collections.emptyMap(), null);

    File emptyFile = temporaryFolder.newFile("empty.json");
    BigtableSinkConfig emptyFileConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(emptyFile.getAbsolutePath())
      .build();
    assertCreateConfigurationThrowsIOException(emptyFileConfig, Collections.emptyMap(), "no JSON input found");

    BigtableSinkConfig badTypeConfig = baseConfigBuilder()
      .setServiceAccountType("invalidType")
      .build();
    assertCreateConfigurationThrowsIOException(badTypeConfig, Collections.emptyMap(), "Invalid service account type");
  }

  @Test
  public void testCreateConfigurationRejectsVarSubstitutionInProjectAndInstance() {
    BigtableSinkConfig badProjectConfig = baseConfigBuilder()
      .setProject("${env.PATH}")
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(GCPConfig.AUTO_DETECT)
      .build();
    assertCreateConfigurationThrowsIOException(badProjectConfig, Collections.emptyMap(), "${");

    BigtableSinkConfig validConfig = baseConfigBuilder()
      .setServiceAccountType(GCPConfig.SERVICE_ACCOUNT_FILE_PATH)
      .setServiceFilePath(GCPConfig.AUTO_DETECT)
      .build();
    IOException thrown = Assert.assertThrows(
      IOException.class,
      () -> BigtableUtil.createConfiguration(validConfig, "${google.bigtable.auth.json.value}",
                                             Collections.emptyMap()));
    Assert.assertTrue("Expected message to contain '${', got: " + thrown.getMessage(),
                      thrown.getMessage().contains("${"));
  }

  @Test
  public void testVarSubstitutionHelpersHandleNullAndCleanValues() throws Exception {
    MockFailureCollector collector = new MockFailureCollector();
    BigtableUtil.validateNoVarSubstitution(null, "Project ID", GCPConfig.NAME_PROJECT, collector);
    BigtableUtil.validateNoVarSubstitution("clean-value", "Project ID", GCPConfig.NAME_PROJECT, collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());

    BigtableUtil.rejectVarSubstitution(null, "Table name");
    BigtableUtil.rejectVarSubstitution("clean-table", "Table name");

    BigtableUtil.validateNoVarSubstitution("${env.PATH}", "Project ID", GCPConfig.NAME_PROJECT, collector);
    Assert.assertEquals(1, collector.getValidationFailures().size());
    Assert.assertEquals(GCPConfig.NAME_PROJECT,
                        collector.getValidationFailures().get(0)
                          .getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));

    IOException thrown = Assert.assertThrows(
      IOException.class, () -> BigtableUtil.rejectVarSubstitution("${env.PATH}", "Table name"));
    Assert.assertTrue("Expected message to contain '${', got: " + thrown.getMessage(),
                      thrown.getMessage().contains("${"));
  }

  private ValidationFailure assertValidateServiceAccountFailure(GCPConfig config, String expectedProperty,
                                                                String expectedSubstring) {
    MockFailureCollector collector = new MockFailureCollector();
    BigtableUtil.validateServiceAccount(config, collector);
    Assert.assertEquals(1, collector.getValidationFailures().size());
    ValidationFailure failure = collector.getValidationFailures().get(0);
    Assert.assertEquals(expectedProperty, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertTrue("Expected message to contain '" + expectedSubstring + "', but was: " + failure.getMessage(),
                      failure.getMessage().contains(expectedSubstring));
    return failure;
  }

  private void assertCreateConfigurationThrowsIOException(GCPConfig config, Map<String, String> options,
                                                          @Nullable String expectedSubstring) {
    IOException thrown = Assert.assertThrows(
      IOException.class,
      () -> BigtableUtil.createConfiguration(config, TEST_INSTANCE, options));
    Assert.assertNotNull("Exception message should not be null", thrown.getMessage());
    Assert.assertFalse("Exception message should not be empty", thrown.getMessage().isEmpty());
    Assert.assertFalse("Exception message should not contain 'null': " + thrown.getMessage(),
                       thrown.getMessage().contains("null"));
    if (expectedSubstring != null) {
      Assert.assertTrue("Expected message to contain '" + expectedSubstring + "', but was: " + thrown.getMessage(),
                        thrown.getMessage().contains(expectedSubstring));
    }
  }

  private BigtableSinkConfigBuilder baseConfigBuilder() {
    return BigtableSinkConfigBuilder.aBigtableSinkConfig()
      .setReferenceName("test-ref")
      .setTable("test-table")
      .setInstance(TEST_INSTANCE)
      .setProject(TEST_PROJECT)
      .setKeyAlias("id")
      .setColumnMappings("id=cf:id");
  }
}
