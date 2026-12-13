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

package org.apache.solr.handler;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CollectionsApi;
import org.apache.solr.client.solrj.request.GenericV2SolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.InputStreamResponseParser;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.client.solrj.response.V2Response;
import org.apache.solr.client.solrj.response.XMLResponseParser;
import org.apache.solr.client.solrj.response.json.JsonMapResponseParser;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.SolrCore;
import org.apache.solr.embedded.JettySolrRunner;
import org.eclipse.jetty.client.HttpClient;
import org.junit.BeforeClass;
import org.junit.Test;

public class V2ApiIntegrationTest extends SolrCloudTestCase {
  private static final String COLL_NAME = "collection1";

  @BeforeClass
  public static void createCluster() throws Exception {
    System.setProperty("managed.schema.mutable", "true");
    configureCluster(2)
        .addConfig(
            "conf1", TEST_PATH().resolve("configsets").resolve("cloud-managed").resolve("conf"))
        .configure();
    CollectionAdminRequest.createCollection(COLL_NAME, "conf1", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLL_NAME, 1, 2);
  }

  @Test
  public void testWelcomeMessage() throws Exception {
    V2Response res = new V2Request.Builder("").build().process(cluster.getSolrClient());
    assertEquals(0, res.getStatus());

    res = new V2Request.Builder("/_introspect").build().process(cluster.getSolrClient());
    assertEquals(0, res.getStatus());
  }

  private RemoteSolrException testException(
      ResponseParser responseParser, int expectedCode, String path, String payload) {
    V2Request v2Request =
        new V2Request.Builder(path)
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(payload)
            .build();
    v2Request.setResponseParser(responseParser);
    RemoteSolrException ex =
        expectThrows(RemoteSolrException.class, () -> v2Request.process(cluster.getSolrClient()));
    assertEquals(expectedCode, ex.code());
    return ex;
  }

  @Test
  public void testException() {
    String notFoundPath = "/c/" + COLL_NAME + "/abccdef";
    String payload = "{\"target\": \"someTarget\"}";
    String badRequestPath = "/collections/" + COLL_NAME + "/migrate";
    testException(new XMLResponseParser(), 404, notFoundPath, payload);
    testException(new JsonMapResponseParser(), 404, notFoundPath, payload);
    testException(new JavaBinResponseParser(), 404, notFoundPath, payload);
    testException(new XMLResponseParser(), 400, badRequestPath, payload);
    testException(new JavaBinResponseParser(), 400, badRequestPath, payload);
    testException(new JsonMapResponseParser(), 400, badRequestPath, payload);
  }

  @Test
  public void testUnparseableRequestBody() {
    // A JSON body whose values cannot be converted to the request-body field types (here a
    // string where an integer is required) is a client error and must be answered with a 400,
    // not a 500.
    String unparseablePayload = "{\"name\": \"unparseable-body\", \"replicationFactor\": \"abc\"}";
    for (ResponseParser parser :
        List.of(
            new XMLResponseParser(), new JavaBinResponseParser(), new JsonMapResponseParser())) {
      final var exception = testException(parser, 400, "/collections", unparseablePayload);
      assertThat(exception.getMessage(), containsString("Invalid request body:"));
      assertThat(exception.getMessage(), containsString("abc"));
    }
  }

  @Test
  public void testMalformedJsonRequestBody() {
    for (ResponseParser parser :
        List.of(
            new XMLResponseParser(), new JavaBinResponseParser(), new JsonMapResponseParser())) {
      final var exception = testException(parser, 400, "/collections", "{\"name\":");
      assertThat(exception.getMessage(), containsString("Invalid request body:"));
    }
  }

  @Test
  public void testIntrospect() throws Exception {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("command", "XXXX");
    params.set("method", "POST");
    Map<?, ?> result =
        resAsMap(
            cluster.getSolrClient(),
            new V2Request.Builder("/c/" + COLL_NAME + "/_introspect").withParams(params).build());
    assertEquals(
        "Command not found!", Utils.getObjectByPath(result, false, "/spec[0]/commands/XXXX"));
  }

  @Test
  public void testInvalidWTParamReturnsError() throws Exception {
    V2Request request = new V2Request.Builder("/c/" + COLL_NAME + "/get/_introspect").build();
    // Using an invalid wt parameter should return a 400 error
    request.setResponseParser(new InputStreamResponseParser("bleh"));
    NamedList<Object> res = cluster.getSolrClient().request(request);
    String respString = InputStreamResponseParser.consumeResponseToString(res);

    // Should get a 400 Bad Request error for unknown writer type
    assertTrue(
        "Expected error message about unknown writer type",
        respString.contains("Unknown response writer type"));
    assertTrue("Expected 400 error code", respString.contains("400"));
  }

  @Test
  public void testWTParam() throws Exception {
    // When no response parser is set, the default JSON writer should be used
    V2Request request = new V2Request.Builder("/c/" + COLL_NAME + "/get/_introspect").build();
    request.setResponseParser(null);
    Map<?, ?> resp = resAsMap(cluster.getSolrClient(), request);
    String respString = resp.toString();

    assertFalse(respString.contains("400"));
    assertFalse(
        respString.contains(
            "<p>Problem accessing /solr/____v2/c/collection1/get/_introspect. Reason:"));
    assertEquals("/c/collection1/get", Utils.getObjectByPath(resp, true, "/spec[0]/url/paths[0]"));
    assertEquals(respString, 0, Utils.getObjectByPath(resp, true, "/responseHeader/status"));
  }

  @Test
  public void testObeysWtParameterWhenProvided() throws Exception {
    final HttpClient httpClient = getRawClient();
    final String url = getListCollectionsUrl();

    final var response = httpClient.GET(url + "?wt=xml");

    assertEquals(200, response.getStatus());
    assertEquals("application/xml", response.getHeaders().get("Content-type"));
  }

  @Test
  public void testObeysAcceptHeaderWhenWtParamNotProvided() throws Exception {
    final HttpClient httpClient = getRawClient();
    final String url = getListCollectionsUrl();

    final var response =
        httpClient.newRequest(url).headers(h -> h.add("Accept", "application/xml")).send();

    assertEquals(200, response.getStatus());
    assertEquals("application/xml", response.getHeaders().get("Content-type"));
  }

  @Test
  public void testRespondsWithJsonWhenWtAndAcceptAreMissing() throws Exception {
    final HttpClient httpClient = getRawClient();
    final String url = getListCollectionsUrl();

    final var response = httpClient.GET(url);

    assertEquals(200, response.getStatus());
    assertEquals("application/json", response.getHeaders().get("Content-type"));
  }

  @Test
  public void testSolrJRequestsResponseFormatViaAcceptHeader() throws Exception {
    final var request = new GenericV2SolrRequest(SolrRequest.METHOD.GET, "/collections");
    request.setResponseParser(new XMLResponseParser());

    final NamedList<Object> response = cluster.getSolrClient().request(request);

    assertEquals(0, response._get(List.of("responseHeader", "status"), null));
    assertTrue(((List<?>) response.get("collections")).contains(COLL_NAME));
  }

  @Test
  public void testSolrJJavabinClientCanParseV2Errors() {
    final var request =
        new GenericV2SolrRequest(SolrRequest.METHOD.DELETE, "/collections/coll-does-not-exist");
    request.setResponseParser(new JavaBinResponseParser());

    final var ex =
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
    assertRSECodeAndMessage(ex, 400, "Could not find collection", "coll-does-not-exist");
    // A JSON error body also carries the message above, but only inside a mime-type mismatch.
    assertThat(ex.getMessage(), not(containsString("Expected mime type")));
  }

  @Test
  public void testErrorResponseHonorsAcceptPreference() throws Exception {
    final String url =
        cluster.getJettySolrRunner(0).getBaseURLV2() + "/collections/coll-does-not-exist";
    final Map<String, String> expectedByAccept =
        Map.of(
            "application/json, application/xml;q=0.5", "application/json",
            "application/xml, application/json;q=0.5", "application/xml",
            "*/*, application/xml;q=0.5", "application/json",
            "text/html", "application/json");
    for (var entry : expectedByAccept.entrySet()) {
      final var response =
          getRawClient()
              .newRequest(url)
              .method("DELETE")
              .headers(h -> h.add("Accept", entry.getKey()))
              .send();

      assertEquals(400, response.getStatus());
      assertEquals(entry.getKey(), entry.getValue(), response.getMediaType());
    }
  }

  @Test
  public void testReloadHonorsAcceptOnNonHostingNode() throws Exception {
    final String collection = "reload_one_replica";
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 1)
        .process(cluster.getSolrClient());
    try {
      cluster.waitForActiveCollection(collection, 1, 1);
      final Replica replica =
          getCollectionState(collection).getSlice("shard1").getReplicas().iterator().next();
      final JettySolrRunner hostingNode =
          cluster.getJettySolrRunners().stream()
              .filter(jetty -> jetty.getNodeName().equals(replica.getNodeName()))
              .findFirst()
              .orElseThrow();
      final JettySolrRunner nonHostingNode =
          cluster.getJettySolrRunners().stream()
              .filter(jetty -> !jetty.getNodeName().equals(replica.getNodeName()))
              .findFirst()
              .orElseThrow();

      for (JettySolrRunner target : List.of(hostingNode, nonHostingNode)) {
        try (SolrCore before = hostingNode.getCoreContainer().getCore(replica.getCoreName());
            var client = new HttpJettySolrClient.Builder(target.getBaseUrl().toString()).build()) {
          assertNotNull(before);
          final V2Request request =
              new V2Request.Builder("/collections/" + collection + "/reload")
                  .withMethod(SolrRequest.METHOD.POST)
                  .withPayload("{}")
                  .build();
          request.setResponseParser(new JavaBinResponseParser());

          final V2Response response = request.process(client);
          assertEquals("Reload through " + target.getNodeName(), 0, response.getStatus());
          try (SolrCore after = hostingNode.getCoreContainer().getCore(replica.getCoreName())) {
            assertNotNull(after);
            assertNotSame("Reload must replace the hosted core", before, after);
          }
        }
      }
    } finally {
      CollectionAdminRequest.deleteCollection(collection).process(cluster.getSolrClient());
    }
  }

  private HttpClient getRawClient() {
    return cluster.getRandomJetty(random()).getSolrClient().getHttpClient();
  }

  private String getListCollectionsUrl() {
    final var v2BaseUrl = cluster.getJettySolrRunner(0).getBaseURLV2().toString();
    return v2BaseUrl + "/collections";
  }

  @Test
  public void testSingleWarning() throws Exception {
    NamedList<?> resp =
        cluster
            .getSolrClient()
            .request(new V2Request.Builder("/c/" + COLL_NAME + "/_introspect").build());
    List<?> warnings = resp.getAll("WARNING");
    assertEquals(1, warnings.size());
  }

  @Test
  public void testSetPropertyValidationOfCluster() throws IOException, SolrServerException {
    NamedList<?> resp =
        cluster
            .getSolrClient()
            .request(
                new V2Request.Builder("/cluster/properties/maxCoresPerNode")
                    .withMethod(SolrRequest.METHOD.PUT)
                    .withPayload("{\"value\": \"42\"}")
                    .build());
    assertTrue(resp.toString().contains("status=0"));
    resp =
        cluster
            .getSolrClient()
            .request(
                new V2Request.Builder("/cluster/properties/maxCoresPerNode")
                    .withMethod(SolrRequest.METHOD.DELETE)
                    .build());
    assertTrue(resp.toString().contains("status=0"));
  }

  @Test
  public void testCollectionsApi() throws Exception {
    CloudSolrClient client = cluster.getSolrClient();
    V2Request req1 = new V2Request.Builder("/c/" + COLL_NAME + "/get/_introspect").build();
    assertEquals(COLL_NAME, req1.getCollection());
    Map<?, ?> result = resAsMap(client, req1);
    assertEquals(
        "/c/collection1/get", Utils.getObjectByPath(result, true, "/spec[0]/url/paths[0]"));
    result =
        resAsMap(
            client,
            new V2Request.Builder("/collections/" + COLL_NAME + "/get/_introspect").build());
    assertEquals(
        "/collections/collection1/get",
        Utils.getObjectByPath(result, true, "/spec[0]/url/paths[0]"));
    String tempDir = createTempDir().toString();
    Map<String, Object> backupParams = new HashMap<>();
    backupParams.put("location", tempDir);
    cluster
        .getJettySolrRunners()
        .forEach(j -> j.getCoreContainer().getAllowPaths().add(Path.of(tempDir)));
    client.request(
        new V2Request.Builder("/collections/" + COLL_NAME + "/backups/backup_test/versions")
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(Utils.toJSONString(backupParams))
            .build());
  }

  @Test
  public void testSelect() throws Exception {
    CloudSolrClient cloudClient = cluster.getSolrClient();
    final V2Response v2Response =
        new V2Request.Builder("/c/" + COLL_NAME + "/select")
            .withMethod(SolrRequest.METHOD.GET)
            .withParams(params("q", "-*:*"))
            .build()
            .process(cloudClient);
    assertEquals(0, ((SolrDocumentList) v2Response.getResponse().get("response")).getNumFound());
  }

  @Test
  public void testV2ApiErrorHandling() throws Exception {
    final var deleteRequest = new CollectionsApi.DeleteCollection("collection-does-not-exist");

    // Test with "Http" client
    final String baseUrl = cluster.getJettySolrRunner(0).getBaseUrl().toString();
    try (var httpClient = new HttpJettySolrClient.Builder(baseUrl).build()) {
      final var ex =
          expectThrows(RemoteSolrException.class, () -> deleteRequest.process(httpClient));
      assertRSECodeAndMessage(ex, 400, "Could not find collection", "collection-does-not-exist");
    }

    // Test with "Cloud" client
    final var ex =
        expectThrows(
            RemoteSolrException.class, () -> deleteRequest.process(cluster.getSolrClient()));
    assertRSECodeAndMessage(ex, 400, "Could not find collection", "collection-does-not-exist");

    // Test with the less desirable Generic option to make sure exception is equivalent.
    final var genericDeleteRequest =
        new GenericV2SolrRequest(SolrRequest.METHOD.DELETE, "/collections/coll-does-not-exist");
    final var ex2 =
        expectThrows(
            RemoteSolrException.class, () -> genericDeleteRequest.process(cluster.getSolrClient()));
    assertRSECodeAndMessage(ex2, 400, "Could not find collection", "coll-does-not-exist");
  }

  private void assertRSECodeAndMessage(
      RemoteSolrException rse, int expectedCode, String... expectedMessagePieces) {
    assertEquals(expectedCode, rse.code());
    if (expectedMessagePieces != null) {
      for (String expectedMessageSubStr : expectedMessagePieces) {
        assertThat(rse.getMessage(), containsString(expectedMessageSubStr));
      }
    }
  }

  private Map<?, ?> resAsMap(CloudSolrClient client, V2Request request)
      throws SolrServerException, IOException {
    NamedList<Object> rsp = client.request(request);
    return rsp.asMap(100);
  }
}
