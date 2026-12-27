/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.client.solrj.response.json;

import static org.hamcrest.Matchers.instanceOf;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.NodeRolesResponse;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.solrj.request.NodeRolesApi;
import org.apache.solr.client.solrj.request.json.JacksonContentWriter;
import org.apache.solr.common.util.NamedList;
import org.junit.Test;

/** Unit tests for {@link JacksonDataBindResponseParser} */
public class JacksonDataBindResponseParserTest extends SolrTestCase {

  @Test
  public void testSuccessfulResponseHasNoErrorKey() throws IOException {
    final var parser = new JacksonDataBindResponseParser<>(SolrJerseyResponse.class);
    final var json = "{\"responseHeader\":{\"status\":0,\"QTime\":5}}";

    final NamedList<Object> result = parser.processResponse(toStream(json), null);

    assertNotNull(result.get("response"));
    assertThat(result.get("response"), instanceOf(SolrJerseyResponse.class));
    assertNull("No 'error' key expected on success", result.get("error"));
  }

  @Test
  public void testErrorResponseSurfacesErrorAtTopLevel() throws IOException {
    final var parser = new JacksonDataBindResponseParser<>(SolrJerseyResponse.class);
    final var json =
        "{"
            + "\"responseHeader\":{\"status\":400,\"QTime\":3},"
            + "\"error\":{"
            + "  \"code\":400,"
            + "  \"errorClass\":\"org.apache.solr.common.SolrException\","
            + "  \"msg\":\"Bad collection name\""
            + "}"
            + "}";

    final NamedList<Object> result = parser.processResponse(toStream(json), null);

    // The deserialized POJO is present under "response"
    assertNotNull(result.get("response"));
    assertThat(result.get("response"), instanceOf(SolrJerseyResponse.class));
    final var responsePojo = (SolrJerseyResponse) result.get("response");

    // Error is present in the deserialized POJO
    assertNotNull("Error should be populated in the POJO", responsePojo.error);

    // Error is also present on NL for clients to detect
    assertNotNull(result.get("error"));
    assertThat(result.get("error"), instanceOf(Map.class));
    @SuppressWarnings("unchecked")
    final var topLevelError = (Map<String, Object>) result.get("error");
    assertEquals(400, topLevelError.get("code"));
    assertEquals("org.apache.solr.common.SolrException", topLevelError.get("errorClass"));
    assertEquals("Bad collection name", topLevelError.get("msg"));
  }

  @Test
  public void testErrorResponseIncludesMetadataAtTopLevel() throws IOException {
    final var parser = new JacksonDataBindResponseParser<>(SolrJerseyResponse.class);
    final var json =
        """
        {
            "responseHeader":{
                "status":500,
                "QTime":1
            },
            "error": {
                "code":500,
                "errorClass": "org.apache.solr.common.SolrException",
                "msg": "Internal error",
                "metadata":{
                    "error-class": "org.apache.solr.common.SolrException",
                    "root-error-class": "java.lang.IllegalStateException"
                }
            }
        }""";

    final NamedList<Object> result = parser.processResponse(toStream(json), null);

    @SuppressWarnings("unchecked")
    final var topLevelError = (Map<String, Object>) result.get("error");
    assertNotNull(topLevelError);

    @SuppressWarnings("unchecked")
    final var metadata = (Map<String, Object>) topLevelError.get("metadata");
    assertNotNull("Metadata must be present for RemoteSolrException to extract it", metadata);
    assertEquals("org.apache.solr.common.SolrException", metadata.get("error-class"));
    assertEquals("java.lang.IllegalStateException", metadata.get("root-error-class"));
  }

  @Test
  public void testNonJerseyResponseTypeIsUnaffected() throws IOException {
    // A parser bound to a plain POJO (i.e. not SolrJerseyResponse) must not add an "error" key
    final var parser = new JacksonDataBindResponseParser<>(PlainPojo.class);
    final var json = "{\"value\":\"hello\"}";

    final NamedList<Object> result = parser.processResponse(toStream(json), null);

    assertNotNull(result.get("response"));
    assertThat(result.get("response"), instanceOf(PlainPojo.class));
    assertNull("Error extraction only occurs for SolrJerseyResponse types", result.get("error"));
  }

  @Test
  public void testNodeRolesFromOlderServers() throws IOException {
    final var parser = new NodeRolesApi.ListNodeRoles().getResponseParser();
    final String json =
        """
        {"node-roles":{"data":{"on":["n1","n2"],"off":[]},"future-role":%s}}
        """;
    final var mapper = JacksonContentWriter.DEFAULT_MAPPER;
    final var expected = mapper.readTree(String.format(Locale.ROOT, json, "{}")).get("node-roles");
    final var data = Map.of("on", List.of("n1", "n2"), "off", List.of());
    for (String emptyRole : List.of("[]", "{}")) {
      final String input = String.format(Locale.ROOT, json, emptyRole);
      final var result = parser.processResponse(toStream(input), null);
      final var response = (NodeRolesResponse) result.get("response");
      assertEquals(Map.of("data", data, "future-role", Map.of()), response.nodeRoles);
      assertEquals(expected, mapper.valueToTree(response).get("node-roles"));
    }
  }

  @Test
  public void testNodeRolesRejectMalformedAssignments() {
    final var parser = new NodeRolesApi.ListNodeRoles().getResponseParser();
    for (String roles :
        List.of("[]", "null", "{\"data\":null}", "{\"data\":[\"n1\"]}", "{\"data\":{\"on\":{}}}")) {
      final String json = "{\"node-roles\":" + roles + "}";
      expectThrows(IOException.class, () -> parser.processResponse(toStream(json), null));
    }
  }

  // Minimal POJO for the non-SolrJerseyResponse test above
  public static class PlainPojo {
    public String value;
  }

  private static ByteArrayInputStream toStream(String json) {
    return new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8));
  }
}
