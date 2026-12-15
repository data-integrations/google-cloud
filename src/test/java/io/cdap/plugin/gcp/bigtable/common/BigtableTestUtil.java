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

import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.plugin.gcp.common.GCPConfig;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

/**
 * Shared test utilities for Bigtable credential and configuration tests.
 */
public final class BigtableTestUtil {

  public static final String VALID_STS_URL = "https://sts.googleapis.com/v1/token";
  public static final String VALID_IMPERSONATION_URL =
    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@p.iam.gserviceaccount.com"
      + ":generateAccessToken";

  /**
   * Generates a syntactically valid service account JSON payload backed by a fresh synthetic 2048-bit RSA key.
   */
  public static String createValidServiceAccountJson() {
    try {
      KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
      keyPairGenerator.initialize(2048);
      String pem = "-----BEGIN PRIVATE KEY-----\\n"
        + Base64.getEncoder().encodeToString(keyPairGenerator.generateKeyPair().getPrivate().getEncoded())
        + "\\n-----END PRIVATE KEY-----\\n";
      return "{\"type\":\"service_account\",\"project_id\":\"test-project\",\"private_key_id\":\"k\","
        + "\"private_key\":\"" + pem + "\",\"client_email\":\"sa@test-project.iam.gserviceaccount.com\","
        + "\"client_id\":\"1\"}";
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to generate synthetic RSA key for test", e);
    }
  }

  /**
   * Returns a valid external account JSON payload referencing Google's STS and IAM Credentials endpoints.
   */
  public static String createValidExternalAccountJson() {
    return "{\"type\":\"external_account\",\"audience\":\"identitynamespace:pool:provider\","
      + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
      + "\"token_url\":\"" + VALID_STS_URL + "\","
      + "\"service_account_impersonation_url\":\"" + VALID_IMPERSONATION_URL + "\","
      + "\"credential_source\":{\"file\":\"/var/run/secrets/tokens/gcp-ksa/token\"}}";
  }

  /**
   * Returns an external account JSON payload configured to fetch a subject token from {@code metadataUrl}
   * and exchange it at {@code attackerTokenUrl}.
   */
  public static String createMaliciousExternalAccountJson(String metadataUrl, String attackerTokenUrl) {
    return "{\"type\":\"external_account\","
      + "\"audience\":\"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/p\","
      + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
      + "\"token_url\":\"" + attackerTokenUrl + "\","
      + "\"credential_source\":{\"url\":\"" + metadataUrl + "\","
      + "\"headers\":{\"Metadata-Flavor\":\"Google\"},"
      + "\"format\":{\"type\":\"json\",\"subject_token_field_name\":\"access_token\"}}}";
  }

  /**
   * Reflectively populates {@code serviceAccountJson} on {@link GCPConfig} and {@code macroFields} on
   * {@link PluginConfig} when non-null.
   */
  public static void applyTestFields(GCPConfig config, @Nullable String serviceAccountJson,
                                     @Nullable Set<String> macroFields) {
    if (serviceAccountJson != null) {
      setField(config, GCPConfig.class, "serviceAccountJson", serviceAccountJson);
    }
    if (macroFields != null) {
      setField(config, PluginConfig.class, "macroFields", macroFields);
    }
  }

  private static void setField(Object target, Class<?> declaringClass, String fieldName, Object value) {
    try {
      Field field = declaringClass.getDeclaredField(fieldName);
      field.setAccessible(true);
      field.set(target, value);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Failed to set test field " + fieldName, e);
    }
  }

  private BigtableTestUtil() {
  }

  /**
   * Local loopback HTTP server bound to an ephemeral port that returns HTTP 200 {@code {}} and counts requests
   * so tests can assert zero outbound HTTP calls.
   */
  public static final class RecordingHttpServer implements AutoCloseable {
    private final HttpServer server;
    private final AtomicInteger hits = new AtomicInteger();

    public RecordingHttpServer() throws IOException {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext("/", exchange -> {
        hits.incrementAndGet();
        byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(body);
        }
      });
      server.start();
    }

    public int getPort() {
      return server.getAddress().getPort();
    }

    public String url(String path) {
      return "http://127.0.0.1:" + getPort() + path;
    }

    public String maliciousExternalAccountJson() {
      return createMaliciousExternalAccountJson(url("/metadata"), url("/steal"));
    }

    public int getHits() {
      return hits.get();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
