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
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.plugin.gcp.common.GCPConfig;
import io.cdap.plugin.gcp.common.GCPUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.mapreduce.TableOutputFormat;

import java.io.IOException;
import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Utility methods for validating Bigtable credentials and options and constructing Hadoop {@link Configuration}
 * instances for Bigtable plugins.
 */
public final class BigtableUtil {

  /**
   * Hadoop/Bigtable configuration keys that users are unconditionally disallowed from setting through the
   * {@code bigtableOptions} plugin property. Allowing users to override these keys would let them route RPCs through
   * an emulator, downgrade TLS negotiation, or instantiate arbitrary HBase/MapReduce provider classes.
   */
  private static final ImmutableSet<String> RESERVED_BIGTABLE_OPTION_KEYS = ImmutableSet.of(
    BigtableOptionsFactory.BIGTABLE_EMULATOR_HOST_KEY,
    BigtableOptionsFactory.BIGTABLE_USE_PLAINTEXT_NEGOTIATION,
    BigtableConfiguration.HBASE_CLIENT_CONNECTION_IMPL,
    BigtableConfiguration.HBASE_CLIENT_ASYNC_CONNECTION_IMPL,
    BigtableConfiguration.HBASE_CLIENT_ASYNC_REGISTRY_IMPL,
    TableOutputFormat.OUTPUT_COMMITTER_CLASS,
    "hbase.client.userprovider.class"
  );

  // Google API hostnames (including Private Service Connect *.p.googleapis.com, regional *.rep.googleapis.com,
  // and mTLS *.mtls.googleapis.com endpoints).
  private static final Pattern GOOGLE_API_HOST_PATTERN =
    Pattern.compile("^(?i)(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\\.)+googleapis\\.com$");
  private static final Pattern GOOGLE_API_JWT_AUDIENCE_PATTERN =
    Pattern.compile("^(?i)https://(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\\.)+googleapis\\.com/?$");
  private static final String BIGTABLE_TLS_PORT = "443";

  /**
   * Prefixes of Hadoop/Bigtable/HBase configuration keys that users are not allowed to set through
   * {@code bigtableOptions}.
   */
  private static final ImmutableList<String> RESERVED_BIGTABLE_OPTION_PREFIXES = ImmutableList.of(
    // Bigtable credential sources, null-credential bypass, and custom credential class loading.
    "google.bigtable.auth.",
    // TableOutputFormat.setConf() strips this prefix and merges the remainder into the HBase Configuration.
    TableOutputFormat.OUTPUT_CONF_PREFIX,
    // HBase and Hadoop security / credential provider configuration.
    "hbase.security.",
    "hadoop.security.",
    // GCS connector properties are never valid Bigtable options.
    "fs.gs."
  );

  // Hadoop Configuration expands ${...} tokens against system properties, env vars, and other conf keys.
  private static final String HADOOP_VAR_SUBSTITUTION_PREFIX = "${";

  /**
   * Returns whether the given Hadoop/Bigtable configuration key is reserved and must not be set by users through
   * {@code bigtableOptions}.
   *
   * @param key the configuration key
   * @return true if the key is reserved
   */
  public static boolean isReservedBigtableOption(@Nullable String key) {
    if (key == null) {
      return false;
    }
    String trimmedKey = key.trim();
    if (GCPUtils.isReservedFileSystemProperty(trimmedKey)
      || RESERVED_BIGTABLE_OPTION_KEYS.contains(trimmedKey)) {
      return true;
    }
    for (String prefix : RESERVED_BIGTABLE_OPTION_PREFIXES) {
      if (trimmedKey.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns whether the given value is allowed for a value-restricted Bigtable option key (such as endpoint host,
   * port, or JWT audience). For non-restricted keys, returns {@code true}.
   *
   * @param key the configuration key
   * @param value the configuration value
   * @return true if the value is allowed for the key
   */
  public static boolean isAllowedBigtableOptionValue(@Nullable String key, @Nullable String value) {
    if (key == null) {
      return true;
    }
    String trimmedKey = key.trim();
    if (BigtableOptionsFactory.BIGTABLE_HOST_KEY.equals(trimmedKey)
      || BigtableOptionsFactory.BIGTABLE_ADMIN_HOST_KEY.equals(trimmedKey)) {
      return value != null && GOOGLE_API_HOST_PATTERN.matcher(value).matches();
    }
    if (BigtableOptionsFactory.BIGTABLE_PORT_KEY.equals(trimmedKey)) {
      return BIGTABLE_TLS_PORT.equals(value);
    }
    if (BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY.equals(trimmedKey)) {
      return value != null && GOOGLE_API_JWT_AUDIENCE_PATTERN.matcher(value).matches();
    }
    return true;
  }

  /**
   * Validates that a configuration value does not contain Hadoop variable substitution syntax ({@code ${...}}).
   *
   * @param value the configuration value to validate
   * @param fieldName human-readable field name for the failure message
   * @param configProperty plugin config property name for failure attribution
   * @param collector failure collector to report validation failures to
   */
  public static void validateNoVarSubstitution(@Nullable String value, String fieldName, String configProperty,
                                               FailureCollector collector) {
    if (value != null && value.contains(HADOOP_VAR_SUBSTITUTION_PREFIX)) {
      collector.addFailure(
        String.format("%s cannot contain Hadoop variable substitution syntax '${...}'.", fieldName),
        String.format("Remove variable substitution syntax from %s.", fieldName))
        .withConfigProperty(configProperty);
    }
  }

  /**
   * Rejects a configuration value at runtime if it contains Hadoop variable substitution syntax ({@code ${...}}).
   *
   * @param value the configuration value to validate
   * @param fieldName human-readable field name for the error message
   * @throws IOException if the value contains {@code ${...}}
   */
  public static void rejectVarSubstitution(@Nullable String value, String fieldName) throws IOException {
    if (value != null && value.contains(HADOOP_VAR_SUBSTITUTION_PREFIX)) {
      throw new IOException(
        String.format("%s cannot contain Hadoop variable substitution syntax '${...}'.", fieldName));
    }
  }

  /**
   * Validates user-supplied {@code bigtableOptions} syntax and ensures no reserved configuration keys, disallowed
   * endpoint values, or values containing Hadoop variable substitution syntax ({@code ${...}}) are present.
   *
   * @param rawBigtableOptions raw comma-separated key=value string, may be null or empty
   * @param configProperty plugin config property name for failure attribution
   * @param collector failure collector to report validation failures to
   */
  public static void validateBigtableOptions(@Nullable String rawBigtableOptions, String configProperty,
                                             FailureCollector collector) {
    if (Strings.isNullOrEmpty(rawBigtableOptions)) {
      return;
    }
    String[] entries = rawBigtableOptions.split(",");
    for (String entry : entries) {
      String[] parts = entry.split("=", -1);
      if (parts.length != 2 || parts[0].trim().isEmpty() || parts[1].isEmpty()) {
        collector.addFailure("Invalid Bigtable options format.",
                             "Specify Bigtable options as comma-separated key=value pairs.")
          .withConfigProperty(configProperty);
        return;
      }
    }
    for (String entry : entries) {
      String[] parts = entry.split("=", -1);
      String key = parts[0];
      String value = parts[1];
      String trimmedKey = key.trim();
      if (isReservedBigtableOption(trimmedKey)) {
        collector.addFailure(
          String.format("Bigtable option '%s' is reserved and cannot be overridden.", key),
          "Remove it from the Bigtable options.").withConfigProperty(configProperty);
      } else if (value.contains(HADOOP_VAR_SUBSTITUTION_PREFIX)) {
        collector.addFailure(
          String.format("Bigtable option '%s' cannot contain Hadoop variable substitution syntax '${...}'.", key),
          "Remove variable substitution syntax from the Bigtable option value.").withConfigProperty(configProperty);
      } else if (!isAllowedBigtableOptionValue(trimmedKey, value)) {
        addInvalidOptionValueFailure(key, trimmedKey, configProperty, collector);
      }
    }
  }

  /**
   * Validates the service account configuration using {@link GCPUtils#loadServiceAccountCredentials(String, boolean)}.
   * Skips validation when the service account type or active credential field is a macro, or when using auto-detect.
   *
   * @param config the GCP plugin configuration
   * @param collector failure collector to report validation errors to
   */
  public static void validateServiceAccount(GCPConfig config, FailureCollector collector) {
    if (config.containsMacro(GCPConfig.NAME_SERVICE_ACCOUNT_TYPE)) {
      return;
    }
    String serviceAccountType = config.getServiceAccountType();
    if (!isValidServiceAccountType(serviceAccountType)) {
      collector.addFailure(
        String.format("Invalid service account type '%s'.", serviceAccountType),
        String.format("Service account type must be '%s' or '%s'.",
                      GCPConfig.SERVICE_ACCOUNT_FILE_PATH, GCPConfig.SERVICE_ACCOUNT_JSON))
        .withConfigProperty(GCPConfig.NAME_SERVICE_ACCOUNT_TYPE);
      return;
    }
    String serviceAccount = config.getServiceAccount();
    if (serviceAccount == null) {
      return;
    }
    boolean isFilePath = GCPConfig.SERVICE_ACCOUNT_FILE_PATH.equals(serviceAccountType);
    try {
      validateResolvedServiceAccount(serviceAccount, isFilePath);
    } catch (IOException e) {
      String configProperty = isFilePath
        ? GCPConfig.NAME_SERVICE_ACCOUNT_FILE_PATH
        : GCPConfig.NAME_SERVICE_ACCOUNT_JSON;
      collector.addFailure(
        String.format("Failed to load service account credentials: %s", e.getMessage()),
        "Ensure the service account credentials are valid.")
        .withConfigProperty(configProperty);
    }
  }

  /**
   * Builds a Bigtable Hadoop {@link Configuration} after validating service account credentials and filtering out
   * reserved {@code bigtableOptions} and values containing Hadoop variable substitution syntax ({@code ${...}}). Safe
   * user options are applied before plugin-managed auth, project, and instance keys so user options cannot override
   * them.
   *
   * @param config the GCP plugin configuration
   * @param instance the Bigtable instance ID
   * @param bigtableOptions user-supplied Bigtable options, may be null
   * @return configured Hadoop {@link Configuration}
   * @throws IOException if the service account type or credentials are invalid
   */
  public static Configuration createConfiguration(GCPConfig config, String instance,
                                                  @Nullable Map<String, String> bigtableOptions) throws IOException {
    String serviceAccountType = config.getServiceAccountType();
    if (!isValidServiceAccountType(serviceAccountType)) {
      throw new IOException(
        String.format("Invalid service account type '%s'. Must be '%s' or '%s'.",
                      serviceAccountType, GCPConfig.SERVICE_ACCOUNT_FILE_PATH, GCPConfig.SERVICE_ACCOUNT_JSON));
    }
    String serviceAccount = config.getServiceAccount();
    boolean isFilePath = GCPConfig.SERVICE_ACCOUNT_FILE_PATH.equals(serviceAccountType);
    if (serviceAccount != null) {
      validateResolvedServiceAccount(serviceAccount, isFilePath);
    }
    String project = config.getProject();
    rejectVarSubstitution(project, "Project ID");
    rejectVarSubstitution(instance, "Instance ID");

    Configuration conf = new Configuration();
    if (bigtableOptions != null) {
      for (Map.Entry<String, String> entry : bigtableOptions.entrySet()) {
        String key = entry.getKey();
        String value = entry.getValue();
        if (key == null || value == null) {
          continue;
        }
        String trimmedKey = key.trim();
        if (!trimmedKey.isEmpty() && !isReservedBigtableOption(trimmedKey)
          && !value.contains(HADOOP_VAR_SUBSTITUTION_PREFIX)
          && isAllowedBigtableOptionValue(trimmedKey, value)) {
          conf.set(trimmedKey, value);
        }
      }
    }
    if (serviceAccount != null) {
      conf.setBoolean(BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_KEY,
                      BigtableOptionsFactory.BIGTABLE_USE_SERVICE_ACCOUNTS_DEFAULT);
      if (isFilePath) {
        conf.set(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_KEYFILE_LOCATION_KEY, serviceAccount);
      } else {
        conf.set(BigtableOptionsFactory.BIGTABLE_SERVICE_ACCOUNT_JSON_VALUE_KEY, serviceAccount);
      }
    }
    BigtableConfiguration.configure(conf, project, instance);
    return conf;
  }

  private static void addInvalidOptionValueFailure(String rawKey, String trimmedKey, String configProperty,
                                                   FailureCollector collector) {
    if (BigtableOptionsFactory.BIGTABLE_PORT_KEY.equals(trimmedKey)) {
      collector.addFailure(
        String.format("Bigtable option '%s' must be '%s'.", rawKey, BIGTABLE_TLS_PORT),
        String.format("Set '%s' to '%s' or remove it from the Bigtable options.", rawKey, BIGTABLE_TLS_PORT))
        .withConfigProperty(configProperty);
    } else if (BigtableOptionsFactory.BIGTABLE_JWT_AUDIENCE_KEY.equals(trimmedKey)) {
      collector.addFailure(
        String.format("Bigtable option '%s' must be a valid 'https://*.googleapis.com/' URL.", rawKey),
        "Specify a Google API HTTPS URL (for example 'https://bigtable.googleapis.com/') or remove it.")
        .withConfigProperty(configProperty);
    } else {
      collector.addFailure(
        String.format("Bigtable option '%s' must be a valid '*.googleapis.com' host.", rawKey),
        "Specify a Google API host (for example 'bigtable.googleapis.com' or a Private Service Connect "
          + "'*.p.googleapis.com' host) or remove it.")
        .withConfigProperty(configProperty);
    }
  }

  private static boolean isValidServiceAccountType(@Nullable String serviceAccountType) {
    return GCPConfig.SERVICE_ACCOUNT_FILE_PATH.equals(serviceAccountType)
      || GCPConfig.SERVICE_ACCOUNT_JSON.equals(serviceAccountType);
  }

  private static void validateResolvedServiceAccount(String serviceAccount, boolean isFilePath) throws IOException {
    rejectVarSubstitution(serviceAccount, "Service account credentials");
    try {
      GCPUtils.loadServiceAccountCredentials(serviceAccount, isFilePath);
    } catch (RuntimeException e) {
      String message = Strings.isNullOrEmpty(e.getMessage())
        ? "Service account credentials are empty or malformed."
        : e.getMessage();
      throw new IOException(message, e);
    }
  }

  private BigtableUtil() {
  }
}
