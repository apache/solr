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
package org.apache.solr.handler.admin.api;

import static org.apache.solr.client.api.util.Constants.JAVABIN_CONTENT_TYPE_V2;
import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.IndexType;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.DocumentsApi;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests the v2 real-time get APIs ({@link RealTimeGetAPI}) via the generated SolrJ client. */
public class RealTimeGetAPITest extends SolrTestCase {

  private static final String CORE = "rtg";
  private static final String DATE = "2024-01-02T03:04:05Z";
  private static final byte[] BINARY = "binary value".getBytes(StandardCharsets.UTF_8);
  private static final String JSON = "{\"color\":\"red\",\"sizes\":[1,2]}";
  private static final Map<String, Object> PARSED_JSON =
      Map.of("color", "red", "sizes", List.of(1, 2));
  private static final Map<String, Object> GEO_JSON =
      Map.of("type", "Point", "coordinates", List.of(-71, 42));

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    // The test adds a field via the Schema API, so use a writable copy of the configset
    final Path configSet = createTempDir("configSet");
    PathUtils.copyDirectory(ExternalPaths.DEFAULT_CONFIGSET, configSet);
    EnvUtils.setProperty(ALLOW_PATHS_SYSPROP, configSet.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    solrTestRule.newCollection(CORE).withConfigSet(configSet).create();

    final SolrClient client = solrTestRule.getSolrClient(CORE);
    new SchemaRequest.AddField(Map.of("name", "data_bin", "type", "binary", "stored", true))
        .process(client);

    final var typed = new SolrInputDocument();
    typed.setField("id", "typed");
    typed.setField("name_s", "typed document");
    typed.setField("count_i", 42);
    typed.setField("flag_b", true);
    typed.setField("published_dt", Date.from(Instant.parse(DATE)));
    typed.setField("data_bin", BINARY);
    typed.setField("tags_ss", List.of("a", "b"));
    client.add(typed);

    final var other = new SolrInputDocument();
    other.setField("id", "other");
    other.setField("name_s", "other document");
    client.add(other);

    final var json = new SolrInputDocument();
    json.setField("id", "json");
    json.setField("meta_s", JSON);
    client.add(json);

    final var notJson = new SolrInputDocument();
    notJson.setField("id", "notJson");
    notJson.setField("meta_s", "not json");
    client.add(notJson);

    final var kid = new SolrInputDocument();
    kid.setField("id", "kid");
    kid.setField("name_s", "child document");
    final var parent = new SolrInputDocument();
    parent.setField("id", "parent");
    parent.setField("loc_srpt", "42.0,-71.0");
    parent.setField("kids", List.of(kid));
    client.add(parent);
    client.commit();
  }

  @Test
  public void testGetDocument() throws Exception {
    final var response =
        new DocumentsApi.GetDocument(IndexType.CORE, CORE, "other").process(client());

    assertEquals(0, response.responseHeader.status);
    assertEquals("other", response.document.get("id"));
    assertEquals("other document", response.document.get("name_s"));
  }

  @Test
  public void testGetDocumentConvertsFieldTypes() throws Exception {
    final var doc =
        new DocumentsApi.GetDocument(IndexType.CORE, CORE, "typed").process(client()).document;

    assertEquals(42, ((Number) doc.get("count_i")).intValue());
    assertEquals(Boolean.TRUE, doc.get("flag_b"));
    assertEquals(DATE, doc.get("published_dt"));
    assertEquals(Base64.getEncoder().encodeToString(BINARY), doc.get("data_bin"));
    assertEquals(List.of("a", "b"), doc.get("tags_ss"));
  }

  @Test
  public void testGetDocumentWithFieldList() throws Exception {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "typed");
    request.setFl("id,count_i");

    assertEquals(Map.of("id", "typed", "count_i", 42), request.process(client()).document);
  }

  @Test
  public void testGetDocumentWithJsonTransformer() throws Exception {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "json");
    request.setFl("id,meta_s:[json]");

    assertEquals(PARSED_JSON, request.process(client()).document.get("meta_s"));
  }

  @Test
  public void testGetDocumentWithoutJsonTransformerReturnsString() throws Exception {
    final var doc =
        new DocumentsApi.GetDocument(IndexType.CORE, CORE, "json").process(client()).document;

    assertEquals(JSON, doc.get("meta_s"));
  }

  @Test
  public void testJsonTransformerOnInvalidJsonReturnsString() throws Exception {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "notJson");
    request.setFl("id,meta_s:[json]");

    assertEquals("not json", request.process(client()).document.get("meta_s"));
  }

  @Test
  public void testListDocumentsWithJsonTransformer() throws Exception {
    final var request =
        new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of("json", "other"));
    request.setFl("id,meta_s:[json]");
    final var documents = request.process(client()).documents;

    assertEquals(Map.of("id", "json", "meta_s", PARSED_JSON), documents.get(0));
    assertEquals(Map.of("id", "other"), documents.get(1));
  }

  @Test
  public void testGetDocumentWithGeoTransformer() throws Exception {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "parent");
    request.setFl("id,loc_srpt:[geo f=loc_srpt]");

    assertEquals(GEO_JSON, request.process(client()).document.get("loc_srpt"));
  }

  @Test
  public void testTransformersWithoutWtParam() throws Exception {
    // The generated client always sends wt=json; raw transformers must also apply without it
    assertEquals(PARSED_JSON, getWithoutWt("json", "fl=id,meta_s:[json]").get("meta_s"));
    assertEquals(
        GEO_JSON, getWithoutWt("parent", "fl=id,loc_srpt:[geo f=loc_srpt]").get("loc_srpt"));
  }

  @Test
  public void testGetDocumentWithSubquery() throws Exception {
    final Map<?, ?> sub =
        (Map<?, ?>) getWithoutWt("parent", "fl=id,sub:[subquery]&sub.q=id:kid").get("sub");

    assertEquals(1, ((Number) sub.get("numFound")).intValue());
    assertEquals(0, ((Number) sub.get("start")).intValue());
    assertEquals(Boolean.TRUE, sub.get("numFoundExact"));
    final List<?> docs = (List<?>) sub.get("docs");
    assertEquals(1, docs.size());
    assertEquals("kid", ((Map<?, ?>) docs.get(0)).get("id"));
  }

  @Test
  public void testGetDocumentWithChildTransformer() throws Exception {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "parent");
    request.setFl("*,[child]");
    final var kid = (Map<?, ?>) request.process(client()).document.get("kids");

    // a single labeled child is returned as an object, as in v1
    assertEquals("kid", kid.get("id"));
    assertEquals("child document", kid.get("name_s"));
  }

  @Test
  public void testGetMissingDocumentReturns404() {
    final var request = new DocumentsApi.GetDocument(IndexType.CORE, CORE, "missing");

    final var ex = expectThrows(RemoteSolrException.class, () -> request.process(client()));
    assertEquals(404, ex.code());
    assertTrue(ex.getMessage(), ex.getMessage().contains("missing"));
  }

  @Test
  public void testGetUncommittedDocument() throws Exception {
    final var doc = new SolrInputDocument();
    doc.setField("id", "uncommitted");
    doc.setField("published_dt", Date.from(Instant.parse(DATE)));
    solrTestRule.getSolrClient(CORE).add(doc);

    final var response =
        new DocumentsApi.GetDocument(IndexType.CORE, CORE, "uncommitted").process(client());
    assertEquals("uncommitted", response.document.get("id"));
    assertEquals(DATE, response.document.get("published_dt"));
  }

  @Test
  public void testListDocumentsOmitsMissingIds() throws Exception {
    final var request =
        new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of("typed", "missing", "other"));
    final var response = request.process(client());

    assertEquals(0, response.responseHeader.status);
    assertEquals(2, response.numFound);
    assertEquals(List.of("typed", "other"), ids(response.documents));
  }

  @Test
  public void testListDocumentsAcceptsCommaSeparatedIds() throws Exception {
    final var request =
        new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of("typed,other"));

    assertEquals(List.of("typed", "other"), ids(request.process(client()).documents));
  }

  @Test
  public void testListDocumentsWithFilterQuery() throws Exception {
    final var request =
        new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of("typed", "other"));
    request.setFq(List.of("flag_b:true"));
    final var response = request.process(client());

    assertEquals(1, response.numFound);
    assertEquals(List.of("typed"), ids(response.documents));
  }

  @Test
  public void testListDocumentsWithNoMatchesReturnsEmptyList() throws Exception {
    final var request = new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of("missing"));
    final var response = request.process(client());

    assertEquals(0, response.numFound);
    assertEquals(List.of(), response.documents);
  }

  @Test
  public void testListDocumentsRequiresIds() {
    final var request = new DocumentsApi.ListDocuments(IndexType.CORE, CORE, List.of());

    final var ex = expectThrows(RemoteSolrException.class, () -> request.process(client()));
    assertEquals(400, ex.code());
    assertTrue(ex.getMessage(), ex.getMessage().contains("ids"));
  }

  @Test
  public void testAcceptHeaderSelectsResponseFormat() throws Exception {
    final HttpResponse<String> xml = get("/documents/json?fl=id,meta_s:[json]", "application/xml");
    assertEquals(xml.body(), 200, xml.statusCode());
    assertTrue(
        xml.headers().firstValue("Content-Type").orElse(""),
        xml.headers().firstValue("Content-Type").orElse("").startsWith("application/xml"));
    assertTrue(xml.body(), xml.body().contains("<str name=\"id\">json</str>"));

    final HttpResponse<String> json = get("/documents/json", "application/json");
    assertTrue(
        json.headers().firstValue("Content-Type").orElse(""),
        json.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
  }

  @Test
  public void testJavabinResponseFormat() throws Exception {
    final NamedList<?> response = getJavabin("/documents/typed");
    final SolrDocument doc = (SolrDocument) response.get("document");

    assertEquals("typed", doc.getFieldValue("id"));
    assertEquals(42, ((Number) doc.getFieldValue("count_i")).intValue());
    assertEquals(Instant.parse(DATE), ((Date) doc.getFieldValue("published_dt")).toInstant());
    assertArrayEquals(BINARY, (byte[]) doc.getFieldValue("data_bin"));
    assertEquals(List.of("a", "b"), doc.getFieldValue("tags_ss"));

    final NamedList<?> list = getJavabin("/documents?ids=typed,other,missing");
    assertEquals(2L, ((Number) list.get("numFound")).longValue());
    final List<?> docs = (List<?>) list.get("documents");
    assertEquals(
        List.of("typed", "other"),
        docs.stream().map(d -> ((SolrDocument) d).getFieldValue("id")).toList());
  }

  @Test
  public void testAppliesParamSets() throws Exception {
    // useParams is applied with the handler's configured defaults, appends and invariants
    final URI configUri =
        URI.create(solrTestRule.getJetty().getBaseUrl() + "/" + CORE + "/config/params");
    final HttpResponse<String> created =
        send(
            HttpRequest.newBuilder(configUri)
                .header("Content-Type", "application/json")
                .POST(
                    HttpRequest.BodyPublishers.ofString(
                        "{\"set\":{\"hideOther\":{\"fq\":\"-id:other\"}}}"))
                .build());
    assertEquals(created.body(), 200, created.statusCode());

    assertEquals(200, get("/documents/other", "application/json").statusCode());
    assertEquals(404, get("/documents/other?useParams=hideOther", "application/json").statusCode());
  }

  @Test
  public void testListDocumentsIgnoresIdParam() throws Exception {
    final HttpResponse<String> response = get("/documents?ids=typed&id=other", "application/json");
    assertEquals(response.body(), 200, response.statusCode());
    final Map<?, ?> body = new ObjectMapper().readValue(response.body(), Map.class);
    assertEquals(1, ((Number) body.get("numFound")).intValue());
    assertEquals("typed", ((Map<?, ?>) ((List<?>) body.get("documents")).get(0)).get("id"));
  }

  @Test
  public void testRejectsInternalRtgParams() throws Exception {
    final HttpResponse<String> response =
        get("/documents/typed?getInputDocument=typed", "application/json");
    assertEquals(response.body(), 400, response.statusCode());
    assertTrue(response.body(), response.body().contains("getInputDocument"));
  }

  /** Fetches a document via plain HTTP, without the {@code wt} param the generated client adds. */
  private static Map<?, ?> getWithoutWt(String id, String query) throws Exception {
    final HttpResponse<String> response = get("/documents/" + id + "?" + query, "*/*");
    assertEquals(response.body(), 200, response.statusCode());
    return (Map<?, ?>)
        ((Map<?, ?>) new ObjectMapper().readValue(response.body(), Map.class)).get("document");
  }

  /** Sends a v2 GET for {@code path} under the core, with the given {@code Accept} header. */
  private static HttpResponse<String> get(String path, String accept) throws Exception {
    final URI uri =
        URI.create(
            solrTestRule.getJetty().getBaseURLV2()
                + "/cores/"
                + CORE
                + path.replace("[", "%5B").replace("]", "%5D").replace(" ", "%20"));
    return send(HttpRequest.newBuilder(uri).header("Accept", accept).build());
  }

  /** Sends a v2 GET for {@code path} under the core, and decodes the javabin response. */
  private static NamedList<?> getJavabin(String path) throws Exception {
    final URI uri = URI.create(solrTestRule.getJetty().getBaseURLV2() + "/cores/" + CORE + path);
    final HttpRequest request =
        HttpRequest.newBuilder(uri).header("Accept", JAVABIN_CONTENT_TYPE_V2).build();
    final HttpResponse<byte[]> response;
    try (HttpClient http = HttpClient.newHttpClient()) {
      response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }
    assertEquals(200, response.statusCode());
    assertTrue(
        response.headers().firstValue("Content-Type").orElse(""),
        response
            .headers()
            .firstValue("Content-Type")
            .orElse("")
            .startsWith(JAVABIN_CONTENT_TYPE_V2));
    try (JavaBinCodec codec = new JavaBinCodec()) {
      return (NamedList<?>) codec.unmarshal(new ByteArrayInputStream(response.body()));
    }
  }

  private static HttpResponse<String> send(HttpRequest request) throws Exception {
    try (HttpClient http = HttpClient.newHttpClient()) {
      return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
  }

  private static SolrClient client() {
    return solrTestRule.getSolrClient(null);
  }

  private static List<Object> ids(List<Map<String, Object>> documents) {
    return documents.stream().map(doc -> doc.get("id")).collect(Collectors.toList());
  }
}
