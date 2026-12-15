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

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.google.api.client.json.GenericJson;
import com.google.api.client.json.jackson2.JacksonFactory;
import com.google.cloud.NoCredentials;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Unit tests for {@link GCPUtils#ensureBigQueryStreamReadConstraints()}.
 */
public class BigQueryStreamReadConstraintsTest {

  private static String buildLargeJsonRow(int valueLength) {
    char[] chars = new char[valueLength];
    Arrays.fill(chars, 'a');
    return "{\"v\":\"" + new String(chars) + "\"}";
  }

  @Test
  public void testDefaultLimitFailsOver20MBAndHelperAllows25MB() throws Exception {
    StreamReadConstraints original = StreamReadConstraints.defaults();
    try {
      // Reset to Jackson's standard 20 MB default to reproduce the regression cleanly.
      StreamReadConstraints.overrideDefaultStreamReadConstraints(
        StreamReadConstraints.builder().build());

      int payloadLen = 25 * 1024 * 1024;
      String largeJson = buildLargeJsonRow(payloadLen);

      Assert.assertThrows(StreamConstraintsException.class, () ->
        new JacksonFactory().createJsonParser(largeJson).parse(GenericJson.class));

      GCPUtils.ensureBigQueryStreamReadConstraints();

      GenericJson parsed = new JacksonFactory().createJsonParser(largeJson).parse(GenericJson.class);
      String value = (String) parsed.get("v");
      Assert.assertNotNull(value);
      Assert.assertEquals(payloadLen, value.length());
    } finally {
      StreamReadConstraints.overrideDefaultStreamReadConstraints(original);
    }
  }

  @Test
  public void testHelperDoesNotLowerHigherExistingLimit() {
    StreamReadConstraints original = StreamReadConstraints.defaults();
    try {
      int higherLimit = GCPUtils.BIGQUERY_MAX_JSON_STRING_LENGTH + 50_000_000;
      StreamReadConstraints.overrideDefaultStreamReadConstraints(
        StreamReadConstraints.builder().maxStringLength(higherLimit).build());

      GCPUtils.ensureBigQueryStreamReadConstraints();

      Assert.assertEquals(higherLimit, StreamReadConstraints.defaults().getMaxStringLength());
    } finally {
      StreamReadConstraints.overrideDefaultStreamReadConstraints(original);
    }
  }

  @Test
  public void testGetBigQueryRaisesMaxStringLengthAndPreservesOtherConstraints() {
    StreamReadConstraints original = StreamReadConstraints.defaults();
    try {
      StreamReadConstraints baseline = StreamReadConstraints.builder().build();
      StreamReadConstraints.overrideDefaultStreamReadConstraints(baseline);

      Assert.assertNotNull(GCPUtils.getBigQuery("test-project", NoCredentials.getInstance(), null));

      StreamReadConstraints updated = StreamReadConstraints.defaults();
      Assert.assertEquals(GCPUtils.BIGQUERY_MAX_JSON_STRING_LENGTH, updated.getMaxStringLength());
      Assert.assertEquals(baseline.getMaxNestingDepth(), updated.getMaxNestingDepth());
      Assert.assertEquals(baseline.getMaxNumberLength(), updated.getMaxNumberLength());
    } finally {
      StreamReadConstraints.overrideDefaultStreamReadConstraints(original);
    }
  }
}
