/*
 * Copyright © 2018 Cask Data, Inc.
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

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.google.api.client.json.GenericJson;
import com.google.api.client.json.JsonObjectParser;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.util.Data;
import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.Credentials;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem;
import com.google.cloud.hadoop.util.CredentialFactory;
import com.google.cloud.hadoop.util.HadoopCredentialConfiguration;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.kms.v1.CryptoKeyName;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.ByteStreams;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.plugin.gcp.gcs.GCSPath;
import io.cdap.plugin.gcp.gcs.ServiceAccountAccessTokenProvider;
import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * GCP utility class to get service account credentials
 */
public class GCPUtils {

  private static final Logger LOG = LoggerFactory.getLogger(GCPUtils.class);
  // BigQuery supports up to 100 MB rows (base64-encoded BYTES columns can reach ~134 MB).
  // Jackson 2.15+ defaults StreamReadConstraints maxStringLength to 20 MB; raise the plugin-scoped
  // default so google-http-client-jackson2's JacksonFactory can parse wide BigQuery REST JSON rows.
  @VisibleForTesting
  static final int BIGQUERY_MAX_JSON_STRING_LENGTH = 150_000_000;
  private static final Object STREAM_READ_CONSTRAINTS_LOCK = new Object();
  public static final String FS_GS_PROJECT_ID = "fs.gs.project.id";
  private static final Gson GSON = new Gson();
  private static final Type SCOPES_TYPE = new TypeToken<List<String>>() { }.getType();
  private static final Type MAP_STRING_STRING_TYPE = new TypeToken<Map<String, String>>() { }.getType();
  private static final String SERVICE_ACCOUNT_TYPE = "cdap.auth.service.account.type";
  private static final String SERVICE_ACCOUNT = "cdap.auth.service.account";
  public static final String SERVICE_ACCOUNT_SCOPES = "cdap.auth.service.account.scopes";
  private static final String SERVICE_ACCOUNT_TYPE_FILE_PATH = "filePath";
  // fs.gs prefix is for GoogleHadoopFileSystemBase.getCredential(), used by the GCS connector.
  private static final String GCS_PREFIX = "fs.gs";
  // mapred.bq prefix is for BigQueryFactory.createBigQueryCredential(), used by the BigQueryOutputFormat
  private static final String BQ_PREFIX = "mapred.bq";
  // according to https://cloud.google.com/bigquery/external-data-drive, to read from external table, drive scope
  // needs to be added, by default, this scope is not included
  public static final List<String> BIGQUERY_SCOPES = Arrays.asList("https://www.googleapis.com/auth/drive",
                                                                   "https://www.googleapis.com/auth/bigquery");
  public static final String FQN_RESERVED_CHARACTERS_PATTERN = ".*[.:` \t\n].*";
  public static final int MILLISECONDS_MULTIPLIER = 1000;
  public static final String GCS_SUPPORTED_DOC_URL = "https://cloud.google.com/storage/docs/json_api/v1/status-codes";
  public static final String BQ_SUPPORTED_DOC_URL = "https://cloud.google.com/bigquery/docs/error-messages";
  public static final String PUBSUB_SUPPORTED_DOC_URL = "https://cloud.google.com/pubsub/docs/reference/error-codes";
  public static final String SPANNER_SUPPORTED_DOC_URL = "https://cloud.google.com/spanner/docs/error-codes";
  public static final int BQ_DEFAULT_READ_TIMEOUT_SECONDS = 120;
  public static final String DATASTORE_SUPPORTED_DOC_URL = "https://cloud.google.com/datastore/docs/concepts/errors";
  public static final String BIG_TABLE_SUPPORTED_DOC_URL = "https://cloud.google.com/bigtable/docs/status-codes";
  public static final String GCE_METADATA_SERVER_ERROR_SUPPORTED_DOC_URL =
    "https://cloud.google.com/compute/docs/troubleshooting/troubleshoot-metadata-server";

  // Credential configuration type for workload identity federation
  private static final String EXTERNAL_ACCOUNT_TYPE = "external_account";
  // Upper bound on service account credential content read into memory to prevent OOM or unbounded reads on
  // oversized or special files (such as /dev/zero).
  @VisibleForTesting
  static final int MAX_SERVICE_ACCOUNT_BYTES = 1024 * 1024;
  // Google endpoints an external account configuration may send tokens to, including the locational (.rep) and
  // mTLS (.mtls) variants generated by 'gcloud iam workload-identity-pools create-cred-config'. See
  // https://cloud.google.com/docs/authentication/client-libraries#validate_other_credential_configurations
  private static final Pattern STS_TOKEN_URL_PATTERN = Pattern.compile(
    "^https://sts(\\.[a-z0-9-]+\\.rep)?(\\.mtls)?\\.googleapis\\.com/v1/token$");
  private static final Pattern IAM_IMPERSONATION_URL_PATTERN = Pattern.compile(
    "^https://iamcredentials(\\.mtls)?\\.googleapis\\.com/v1/projects/-/serviceAccounts/[^/?#:]+:generateAccessToken$");

  /**
   * Hadoop configuration keys that users are not allowed to set through the 'fileSystemProperties' plugin
   * property. These keys control where the GCS connector sends requests and the bearer token that authenticates
   * them, or which credentials and classes it loads. Letting a user override them would allow the credentials of
   * the environment the plugin runs in (for example, the service account of the CDAP system service during
   * pipeline validation) to be sent to an arbitrary endpoint or used to impersonate another identity.
   */
  // TODO: Remove RESERVED_FS_PROPERTY_KEYS, RESERVED_FS_PROPERTY_PREFIXES, isReservedFileSystemProperty(),
  // parseFileSystemProperties(), parseAndValidateFileSystemProperties(), validateFileSystemProperties(), and
  // removeReservedFileSystemProperties() below in favor of io.cdap.plugin.format.FileSystemPropertiesValidator once
  // cdap.plugin.version is bumped to a release that includes https://github.com/cdapio/hydrator-plugins/pull/2006 as
  // well as non-object JSON rejection and null key/value validation and filtering.
  private static final ImmutableSet<String> RESERVED_FS_PROPERTY_KEYS = ImmutableSet.of(
    // GCS API endpoint. The connector sends 'Authorization: Bearer <token>' to whatever is configured here.
    "fs.gs.storage.root.url",
    "fs.gs.storage.service.path",
    // OAuth token endpoint used to obtain or refresh access tokens.
    "fs.gs.token.server.url",
    // HTTP transport used by the credential and proxy code paths.
    "fs.gs.http.transport.type",
    // Deprecated aliases of 'fs.gs.auth.service.account.*' keys that the connector still honors.
    "fs.gs.enable.service.account.auth",
    "fs.gs.service.account.auth.email",
    "fs.gs.service.account.auth.keyfile",
    // FileSystem implementation classes.
    "fs.gs.impl",
    "fs.AbstractFileSystem.gs.impl");

  /**
   * Prefixes of Hadoop configuration keys that users are not allowed to set through the 'fileSystemProperties'
   * plugin property. See {@link #RESERVED_FS_PROPERTY_KEYS}.
   */
  private static final ImmutableList<String> RESERVED_FS_PROPERTY_PREFIXES = ImmutableList.of(
    // Proxy address, username and password. Routes every connector request through a user-controlled host.
    "fs.gs.proxy.",
    // Credential sources, access token provider class and service account impersonation.
    "fs.gs.auth.",
    // Classes instantiated by the connector.
    "fs.gs.authorization.handler.",
    "fs.gs.delegation.token.",
    // The connector resolves every 'fs.gs.<suffix>' credential key through 'google.cloud.<suffix>' as well,
    // so the fallback prefix has to be reserved too or the keys above could be set through it.
    "google.cloud.",
    // Keys this class uses to pass the service account of the plugin to ServiceAccountAccessTokenProvider.
    "cdap.auth.");

  /**
   * Load a service account from the local file system.
   *
   * @param path path to the service account file
   * @return credentials generated from the service account file
   * @throws IOException if there was an error reading the file
   */
  public static GoogleCredentials loadServiceAccountFileCredentials(String path) throws IOException {
    return loadServiceAccountCredentials(path, true);
  }

  /**
   * Load a service account from either a file on the local file system, or from the raw json content of the
   * service account
   *
   * @param serviceAccount either a path to the service account file or the raw contents of the service account
   * @param isServiceAccountFilePath whether the service account if a file path or not
   * @return credentials loaded from the file or account contents
   * @throws IOException if there was an error reading from the service account file
   */
  public static GoogleCredentials loadServiceAccountCredentials(String serviceAccount,
                                                                boolean isServiceAccountFilePath)
    throws IOException {
    byte[] serviceAccountBytes;
    try (InputStream inputStream = openServiceAccount(serviceAccount, isServiceAccountFilePath)) {
      serviceAccountBytes = ByteStreams.toByteArray(
        ByteStreams.limit(inputStream, MAX_SERVICE_ACCOUNT_BYTES + 1L));
    }
    if (serviceAccountBytes.length > MAX_SERVICE_ACCOUNT_BYTES) {
      throw new IOException(
        String.format("Service account credentials exceed the maximum allowed size of %d bytes.",
                      MAX_SERVICE_ACCOUNT_BYTES));
    }
    validateExternalAccountCredentials(serviceAccountBytes);
    return GoogleCredentials.fromStream(new ByteArrayInputStream(serviceAccountBytes));
  }

  /**
   * Validates a credential configuration of type 'external_account' before it is used.
   *
   * An external account (workload identity federation) configuration instructs the auth library where to obtain a
   * subject token from ({@code credential_source}) and where to send it to: the subject token is sent to
   * {@code token_url} and the resulting access token to {@code service_account_impersonation_url}. When the
   * configuration is supplied by a user, these two endpoints must be the Google endpoints documented at
   * https://cloud.google.com/docs/authentication/client-libraries#validate_other_credential_configurations,
   * so that tokens are only ever sent to Google.
   *
   * The content is parsed with the same parser as {@link GoogleCredentials#fromStream(InputStream)} so that both
   * see identical content. Content that does not parse fails here with the library's own error. Configurations of
   * any other type are not validated and are handled by the library as before.
   *
   * @param credentialBytes the raw content of the credential configuration
   * @throws IOException if the content cannot be parsed, or is of type 'external_account' and is not allowed
   */
  private static void validateExternalAccountCredentials(byte[] credentialBytes) throws IOException {
    GenericJson json = new JsonObjectParser(GsonFactory.getDefaultInstance())
      .parseAndClose(new ByteArrayInputStream(credentialBytes), StandardCharsets.UTF_8, GenericJson.class);
    if (json == null || !EXTERNAL_ACCOUNT_TYPE.equals(json.get("type"))) {
      return;
    }

    String tokenUrl = getStringField(json, "token_url");
    if (tokenUrl == null || !STS_TOKEN_URL_PATTERN.matcher(tokenUrl).matches()) {
      throw new IOException("Invalid external account credentials: 'token_url' must be "
                              + "https://sts.googleapis.com/v1/token or a Google locational or mTLS variant of it.");
    }
    String impersonationUrl = getStringField(json, "service_account_impersonation_url");
    if (impersonationUrl != null && !IAM_IMPERSONATION_URL_PATTERN.matcher(impersonationUrl).matches()) {
      throw new IOException("Invalid external account credentials: 'service_account_impersonation_url' must be "
                              + "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/"
                              + "<service account email>:generateAccessToken or the Google mTLS variant of it.");
    }
  }

  /**
   * Returns the value of the given field as a string, or null if the field is absent or null.
   *
   * @throws IOException if the field is present but not a string
   */
  @Nullable
  private static String getStringField(Map<String, Object> json, String field) throws IOException {
    Object value = json.get(field);
    if (value == null || Data.isNull(value)) {
      return null;
    }
    if (!(value instanceof String)) {
      throw new IOException(String.format("Invalid external account credentials: '%s' must be a string.", field));
    }
    return (String) value;
  }

  /**
   * Open an InputStream to read the service account, whether it is the raw account contents or a path to a
   * local file.
   *
   * @param serviceAccount either a path to the service account file or the raw contents of the service account
   * @param isFile whether the service account if a file path or not
   * @return InputStream from which to read the service account
   * @throws IOException if there was an error reading from the service account file
   */
  public static InputStream openServiceAccount(String serviceAccount, boolean isFile) throws FileNotFoundException {
    if (isFile) {
      return new FileInputStream(serviceAccount);
    }
    return new ByteArrayInputStream(serviceAccount.getBytes(StandardCharsets.UTF_8));
  }


  /**
   * @param serviceAccount file path or Json content
   * @param serviceAccountType type of service account can be filePath or json
   *
   * @return {@link Map} properties genereated based on input params
   */
  public static Map<String, String> generateGCSAuthProperties(@Nullable String serviceAccount,
                                                              String serviceAccountType) {
    return generateAuthProperties(serviceAccount, serviceAccountType, CredentialFactory.DEFAULT_SCOPES, GCS_PREFIX);
  }

  /**
   * Generate auth related properties to set in the Hadoop configuration.
   *
   * @param serviceAccount file path or Json content
   * @param serviceAccountType type of service account can be filePath or json
   *
   * @return {@link Map} properties genereated based on input params
   */
  public static Map<String, String> generateBigQueryAuthProperties(@Nullable String serviceAccount,
                                                                   String serviceAccountType) {
    List<String> scopes = new ArrayList<>(CredentialFactory.DEFAULT_SCOPES);
    scopes.addAll(BIGQUERY_SCOPES);
    return generateAuthProperties(serviceAccount, serviceAccountType, scopes, GCS_PREFIX, BQ_PREFIX);
  }

  /**
   * Generate auth related properties to set in the Hadoop configuration.
   *
   * @param serviceAccount file path or Json content
   * @param serviceAccountType type of service account can be filePath or json
   * @param prefixes prefixes for the AccessTokenProvider class
   *
   * @return {@link Map} properties generated based on input params
   */
  private static Map<String, String> generateAuthProperties(@Nullable String serviceAccount,
                                                            String serviceAccountType, Collection<String> scopes,
                                                            String... prefixes) {
    Map<String, String> properties = new HashMap<>();
    properties.put(SERVICE_ACCOUNT_TYPE, serviceAccountType);
    if (serviceAccount != null) {
      properties.put(SERVICE_ACCOUNT, serviceAccount);
    }
    if (!scopes.isEmpty()) {
      properties.put(SERVICE_ACCOUNT_SCOPES, GSON.toJson(scopes));
    }

    // use a custom AccessTokenProvider that uses the newer
    // AccessTokenProviderClassFromConfigFactory will by default look for
    //   google.cloud.auth.access.token.provider.impl
    // but can be configured to also look for the conf with other prefixes like
    //   fs.gs.auth.access.token.provider.impl
    //   mapred.bq.auth.access.token.provider.impl
    // for use by GCS and BQ.
    for (String prefix : prefixes) {
      properties.put(
          prefix + HadoopCredentialConfiguration.ACCESS_TOKEN_PROVIDER_IMPL_SUFFIX.getKey(),
          ServiceAccountAccessTokenProvider.class.getName());
    }
    return properties;
  }

  /**
   * Loads credentials based on configuration properties set in the conf. This assumes that the properties from
   * {@link #generateAuthProperties(String, String, Collection, String...)} were placed in the configuration.
   */
  public static GoogleCredentials loadCredentialsFromConf(Configuration conf) throws IOException {
    String serviceAccountType = conf.get(SERVICE_ACCOUNT_TYPE);
    String serviceAccount = conf.get(SERVICE_ACCOUNT);
    String scopesStr = conf.get(SERVICE_ACCOUNT_SCOPES);
    List<String> scopes = scopesStr == null ? null : GSON.fromJson(scopesStr, SCOPES_TYPE);

    GoogleCredentials credentials;
    if (serviceAccount == null) {
      credentials = GoogleCredentials.getApplicationDefault().createScoped();
    } else {
      boolean isFile = SERVICE_ACCOUNT_TYPE_FILE_PATH.equals(serviceAccountType);
      credentials = loadServiceAccountCredentials(serviceAccount, isFile);
    }

    if (scopes != null && scopes.size() > 0) {
      return credentials.createScoped(scopes);
    }
    return credentials;
  }

  public static Map<String, String> getFileSystemProperties(GCPConnectorConfig config, String path,
                                                            Map<String, String> properties) {
    return getFileSystemProperties(config.getProject(), config.getServiceAccount(), config.getServiceAccountType(),
                                   path, properties);
  }

  private static Map<String, String> getFileSystemProperties(String project, String serviceAccount,
                                                             String serviceAccountType, String path,
                                                             Map<String, String> properties) {
    // The given properties can contain user-supplied entries. Reserved keys and null keys/values are rejected by
    // validateFileSystemProperties() at validation time; dropping them here as well guarantees they never reach
    // the Hadoop configuration, even for values that were resolved from macros after validation.
    properties = removeReservedFileSystemProperties(properties);
    try {
      properties.putAll(generateGCSAuthProperties(serviceAccount, serviceAccountType));
    } catch (Exception ignored) {

    }
    properties.put("fs.gs.impl", GoogleHadoopFileSystem.class.getName());
    properties.put("fs.AbstractFileSystem.gs.impl", GoogleHadoopFS.class.getName());
    properties.put(FS_GS_PROJECT_ID, project);
    properties.put("fs.gs.system.bucket", GCSPath.from(path).getBucket());
    properties.put("fs.gs.path.encoding", "uri-path");
    properties.put("fs.gs.working.dir", GCSPath.ROOT_DIR);
    properties.put("fs.gs.impl.disable.cache", "true");
    return properties;
  }

  /**
   * Returns whether the given Hadoop configuration key is reserved and must not be set by users through the
   * 'fileSystemProperties' plugin property.
   *
   * @param key the Hadoop configuration key
   * @return true if the key is reserved
   */
  public static boolean isReservedFileSystemProperty(@Nullable String key) {
    if (key == null) {
      return false;
    }
    String trimmedKey = key.trim();
    if (RESERVED_FS_PROPERTY_KEYS.contains(trimmedKey)) {
      return true;
    }
    for (String prefix : RESERVED_FS_PROPERTY_PREFIXES) {
      if (trimmedKey.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Parses user-supplied file system properties JSON into an unmodifiable map. Returns an empty map when the input
   * is {@code null}, empty, whitespace-only, or the JSON {@code null} literal. Number and boolean values are
   * converted to strings. A JSON {@code null} value stays in the map as a {@code null} value, so callers validate or
   * filter the result before use.
   *
   * @param fileSystemProperties JSON object string of file system properties, may be {@code null}
   * @return an unmodifiable map of parsed file system properties, never {@code null}, may hold {@code null} values
   * @throws IllegalArgumentException if the input is malformed JSON, is not a JSON object, repeats a key, or has an
   *         object or array as a property value
   */
  public static Map<String, String> parseFileSystemProperties(@Nullable String fileSystemProperties) {
    if (fileSystemProperties == null) {
      return Collections.emptyMap();
    }
    String trimmed = fileSystemProperties.trim();
    if (trimmed.isEmpty() || trimmed.equals("null")) {
      return Collections.emptyMap();
    }
    if (!trimmed.startsWith("{")) {
      throw new IllegalArgumentException("Unable to parse filesystem properties: expected a JSON object.");
    }
    try {
      return Collections.unmodifiableMap(GSON.fromJson(trimmed, MAP_STRING_STRING_TYPE));
    } catch (JsonParseException e) {
      throw new IllegalArgumentException("Unable to parse filesystem properties: " + e.getMessage(), e);
    }
  }

  /**
   * Parses and validates user-supplied file system properties JSON, recording any JSON syntax, non-object JSON,
   * reserved key, or {@code null} key/value errors to the given collector.
   *
   * @param fileSystemProperties JSON object string of file system properties, may be {@code null}
   * @param configProperty the name of the plugin property the file system properties were read from
   * @param collector the failure collector to report validation errors to
   */
  public static void parseAndValidateFileSystemProperties(@Nullable String fileSystemProperties,
                                                          String configProperty,
                                                          FailureCollector collector) {
    Map<String, String> properties;
    try {
      properties = parseFileSystemProperties(fileSystemProperties);
    } catch (IllegalArgumentException e) {
      collector.addFailure("File system properties must be a valid json.", null)
        .withConfigProperty(configProperty).withStacktrace(e.getStackTrace());
      return;
    }
    validateFileSystemProperties(properties, configProperty, collector);
  }

  /**
   * Validates that user-supplied file system properties do not set any reserved Hadoop configuration key or contain
   * {@code null} keys or {@code null} values. One failure is added to the collector for every offending entry found,
   * so that all invalid entries are reported at once.
   *
   * @param properties the user-supplied file system properties, may be {@code null}
   * @param configProperty the name of the plugin property the file system properties were read from
   * @param collector the failure collector to report invalid entries to
   */
  public static void validateFileSystemProperties(@Nullable Map<String, String> properties, String configProperty,
                                                  FailureCollector collector) {
    if (properties == null) {
      return;
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (key == null) {
        collector.addFailure(
          "File system property key cannot be null.",
          "Remove the null key from the file system properties.").withConfigProperty(configProperty);
      } else if (isReservedFileSystemProperty(key)) {
        collector.addFailure(
          String.format("File system property '%s' is reserved and cannot be overridden.", key),
          "Remove it from the file system properties.").withConfigProperty(configProperty);
      } else if (entry.getValue() == null) {
        collector.addFailure(
          String.format("File system property '%s' cannot have a null value.", key),
          "Provide a non-null string value or remove the property.").withConfigProperty(configProperty);
      }
    }
  }

  /**
   * Returns a copy of the given user-supplied file system properties without reserved keys, {@code null} keys, or
   * {@code null} values. Offending entries are rejected at validation time; dropping them where the properties are
   * copied into the Hadoop configuration as well guarantees that values resolved from macros after validation cannot
   * reach the connector or Hadoop configuration either.
   *
   * @param properties user-supplied file system properties, may be {@code null}
   * @return a new mutable map containing only entries with non-{@code null}, non-reserved keys and non-{@code null}
   *         values
   */
  public static Map<String, String> removeReservedFileSystemProperties(@Nullable Map<String, String> properties) {
    Map<String, String> filtered = new HashMap<>();
    if (properties == null) {
      return filtered;
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      if (entry.getKey() != null && entry.getValue() != null && !isReservedFileSystemProperty(entry.getKey())) {
        filtered.put(entry.getKey(), entry.getValue());
      }
    }
    return filtered;
  }

  /**
   * Lazy holder so {@link StreamReadConstraints} is only resolved when configured, preventing
   * {@link LinkageError} during {@link GCPUtils} class loading on classpaths with Jackson &lt; 2.15.2.
   */
  private static final class JacksonStreamReadConstraintsConfigurer {
    private static void configure() {
      synchronized (STREAM_READ_CONSTRAINTS_LOCK) {
        StreamReadConstraints current = StreamReadConstraints.defaults();
        if (current.getMaxStringLength() < BIGQUERY_MAX_JSON_STRING_LENGTH) {
          StreamReadConstraints.overrideDefaultStreamReadConstraints(
            current.rebuild().maxStringLength(BIGQUERY_MAX_JSON_STRING_LENGTH).build());
        }
      }
    }
  }

  /**
   * Ensures Jackson's default {@link StreamReadConstraints} permits BigQuery REST JSON string
   * values up to {@link #BIGQUERY_MAX_JSON_STRING_LENGTH} characters. Because Jackson is bundled
   * inside the plugin artifact, this raises the limit for every Jackson parser in the
   * {@code google-cloud} plugin classloader (not only BigQuery). This workaround can be removed
   * once {@code google-cloud-bigquery} is upgraded to 2.x (which uses {@code GsonFactory}).
   */
  public static void ensureBigQueryStreamReadConstraints() {
    try {
      JacksonStreamReadConstraintsConfigurer.configure();
    } catch (LinkageError e) {
      LOG.warn("Unable to raise Jackson StreamReadConstraints maxStringLength; " +
                 "an incompatible Jackson version may be on the classpath.", e);
    }
  }

  public static BigQuery getBigQuery(String project, @Nullable Credentials credentials, @Nullable Integer readTimeout) {
    ensureBigQueryStreamReadConstraints();
    BigQueryOptions.Builder bigqueryBuilder = BigQueryOptions.newBuilder().setProjectId(project);
    if (credentials != null) {
      Set<String> scopes = new HashSet<>(BIGQUERY_SCOPES);

      if (credentials instanceof ServiceAccountCredentials) {
        scopes.addAll(((ServiceAccountCredentials) credentials).getScopes());
      } else if (credentials instanceof ExternalAccountCredentials) {
        Collection<String> currentScopes = ((ExternalAccountCredentials) credentials).getScopes();
        if (currentScopes != null) {
          scopes.addAll(currentScopes);
        }
      }

      if (credentials instanceof GoogleCredentials) {
        credentials = ((GoogleCredentials) credentials).createScoped(scopes);
      }
      bigqueryBuilder.setCredentials(credentials);
    }

    if (readTimeout != null) {
      LOG.debug("Setting read timeout to {} seconds.", readTimeout);
      bigqueryBuilder.setTransportOptions(HttpTransportOptions.newBuilder()
          .setReadTimeout(readTimeout * MILLISECONDS_MULTIPLIER).build());
    }

    return bigqueryBuilder.build().getService();
  }

  public static Storage getStorage(String project, @Nullable Credentials credentials) {
    StorageOptions.Builder builder = StorageOptions.newBuilder().setProjectId(project);
    if (credentials != null) {
      builder.setCredentials(credentials);
    }

    // Add retry settings with up to a 15 minute total timeout
    builder.setRetrySettings(RetrySettings.newBuilder()
                               .setInitialRetryDelay(Duration.ofSeconds(1))
                               .setMaxRetryDelay(Duration.ofSeconds(30))
                               .setRetryDelayMultiplier(1.5)
                               .setInitialRpcTimeout(Duration.ofSeconds(50))
                               .setMaxRpcTimeout(Duration.ofSeconds(50))
                               .setMaxAttempts(60)
                               .setTotalTimeout(Duration.ofMinutes(15))
                               .build());

    return builder.build().getService();
  }

  public static void createBucket(Storage storage, String bucket, @Nullable String location,
                                  @Nullable CryptoKeyName cmekKeyName) throws StorageException {
    BucketInfo.Builder builder = BucketInfo.newBuilder(bucket);
    if (location != null) {
      builder.setLocation(location);
    }
    if (cmekKeyName != null) {
      builder.setDefaultKmsKeyName(cmekKeyName.toString());
    }
    // Add label to indicate bucket is created by cdap
    builder.setLabels(
        new ImmutableMap.Builder<String, String>().put("created_by", "cdap").build());
    storage.create(builder.build());
  }

  /**
   * Formats a string as a component of a Fully-Qualified Name (FQN).
   *
   * @param component The string component to format.
   * @return The formatted string component, enclosed in backticks if special characters are
   * present.
   */
  public static String formatAsFQNComponent(String component) {
    Pattern pattern = Pattern.compile(FQN_RESERVED_CHARACTERS_PATTERN);

    if (pattern.matcher(component).matches()) {
      return String.format("`%s`", component);
    } else {
      return component;
    }
  }
}
