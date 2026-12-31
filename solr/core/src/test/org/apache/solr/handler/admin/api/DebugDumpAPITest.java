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

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.IndexType;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.DebugApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.client.solrj.response.XMLResponseParser;
import org.apache.solr.client.solrj.response.json.JsonMapResponseParser;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.PluginInfo;
import org.apache.solr.handler.DumpRequestHandler;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Exercises the debug dump route and handler registration. */
public class DebugDumpAPITest extends SolrTestCase {
  private static final String CORE_NAME = "debugDumpCore";
  private static final String DISABLED_CORE_NAME = "debugDumpDisabledCore";
  private static final String V2_ONLY_CORE_NAME = "debugDumpV2OnlyCore";
  private static final String LAZY_CORE_NAME = "debugDumpLazyCore";
  private static final String EXACT_CORE_NAME = "debugDumpExactCore";
  private static final String SLASH_CORE_NAME = "debugDumpSlashCore";

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    Path configs = createTempDir("debugDumpConfig");
    EnvUtils.setProperty(ALLOW_PATHS_SYSPROP, configs.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    createCore(configs, CORE_NAME, "");
    String configuredHandler =
        """
        <requestHandler name="/debug/dump" class="solr.DumpRequestHandler">
          <lst name="defaults"><str name="source">configured</str></lst>
        </requestHandler>
        """;
    createCore(configs, EXACT_CORE_NAME, configuredHandler);
    createCore(configs, SLASH_CORE_NAME, configuredHandler.replace("/debug/dump", "/debug/dump/"));
    createCore(
        configs,
        DISABLED_CORE_NAME,
        """
        <requestHandler name="/debug/dump" class="solr.NoOpRequestHandler"/>
        <requestHandler name="/another-dump" class="solr.DumpRequestHandler" registerPath="/solr,/v2"/>
        """);
    createCore(
        configs,
        V2_ONLY_CORE_NAME,
        """
        <requestHandler name="/debug/dump" class="solr.DumpRequestHandler" registerPath="/v2">
          <lst name="defaults">
            <arr name="source"><str>configured</str><str>default</str></arr>
          </lst>
          <lst name="appends"><str name="probe">appended</str></lst>
          <lst name="invariants"><str name="fixed">invariant</str></lst>
        </requestHandler>
        """);
    createCore(
        configs,
        LAZY_CORE_NAME,
        """
        <requestHandler name="/debug/dump" class="solr.DumpRequestHandler" registerPath="/v2" startup="lazy"/>
        <requestHandler name="/lazy-dump" class="solr.DumpRequestHandler" registerPath="/v2" startup="lazy"/>
        """);
  }

  private static void createCore(Path configs, String name, String handlers) throws Exception {
    Path configSet = configs.resolve(name);
    PathUtils.copyDirectory(ExternalPaths.DEFAULT_CONFIGSET, configSet);
    if (CORE_NAME.equals(name)) {
      Files.writeString(
          configSet.resolve("params.json"),
          """
          {"params":{"_DEBUG_DUMP":{"fromParamSet":"implicit"}}}
          """);
    }
    if (!handlers.isEmpty()) {
      Path solrConfig = configSet.resolve("solrconfig.xml");
      String xml = Files.readString(solrConfig);
      assertTrue(xml.contains("</config>"));
      Files.writeString(solrConfig, xml.replace("</config>", handlers + "</config>"));
    }
    solrTestRule.newCollection(name).withConfigSet(configSet).create();
  }

  @Test
  public void testGetEchoesQueryParameters() throws Exception {
    var params = new ModifiableSolrParams();
    params.add("probe", "one", "two");
    params.set("includeDefaults", true);
    var request =
        new V2Request.Builder("/cores/" + CORE_NAME + "/debug").withParams(params).GET().build();
    request.setResponseParser(new JsonMapResponseParser());
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
    assertEquals(List.of("one", "two"), ((Map<?, ?>) response.get("params")).get("probe"));
    assertEquals("explicit", ((Map<?, ?>) response.get("defaults")).get("echoParams"));
    assertNotNull(response.get("context"));
  }

  @Test
  public void testV2IgnoresV1IncludeParameterNames() throws Exception {
    var params = new ModifiableSolrParams().set("getdefaults", true).set("initArgs", true);
    var request =
        new V2Request.Builder("/cores/" + CORE_NAME + "/debug").withParams(params).GET().build();
    request.setResponseParser(new JsonMapResponseParser());
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
    assertNull(response.get("defaults"));
    assertNull(response.get("initArgs"));
  }

  @Test
  public void testJerseyPathTemplateValues() throws Exception {
    var params = new ModifiableSolrParams();
    params.add("urlTemplateValues", "indexType", "indexName", "collection");
    var request =
        new V2Request.Builder("/cores/" + CORE_NAME + "/debug").withParams(params).GET().build();
    request.setResponseParser(new JsonMapResponseParser());
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
    var values = (Map<?, ?>) response.get("urlTemplateValues");
    assertEquals("cores", values.get("indexType"));
    assertEquals(CORE_NAME, values.get("indexName"));
    assertEquals(CORE_NAME, values.get("collection"));
  }

  @Test
  public void testRequestedParameterKeepsAllValuesUnderOneKey() throws Exception {
    for (var parser :
        List.of(
            new JsonMapResponseParser(), new XMLResponseParser(), new JavaBinResponseParser())) {
      var params = new ModifiableSolrParams();
      params.add("probe", "one", "two");
      params.add("param", "probe", "probe", "source");
      params.set("fixed", "ignored");
      params.set("includeDefaults", true);
      params.set("includeInitArgs", true);
      var request =
          new V2Request.Builder("/cores/" + V2_ONLY_CORE_NAME + "/debug")
              .withParams(params)
              .withResponseParser(parser)
              .GET()
              .build();
      var response = request.process(solrTestRule.getSolrClient(V2_ONLY_CORE_NAME)).getResponse();
      var defaults = response.get("defaults");
      Object dumped = response.get("params");
      if (!(parser instanceof JsonMapResponseParser)) {
        assertEquals(List.of("configured", "default"), ((NamedList<?>) defaults).get("source"));
        assertEquals(defaults, ((NamedList<?>) response.get("initArgs")).get("defaults"));
        var named = (NamedList<?>) dumped;
        assertEquals(1, named.getAll("probe").size());
        assertEquals(1, named.getAll("source").size());
        assertEquals(List.of("one", "two", "appended"), named.get("probe"));
        assertEquals(List.of("configured", "default"), named.get("source"));
        assertEquals("invariant", named.get("fixed"));
      } else {
        assertEquals(List.of("configured", "default"), ((Map<?, ?>) defaults).get("source"));
        assertEquals(defaults, ((Map<?, ?>) response.get("initArgs")).get("defaults"));
        var map = (Map<?, ?>) dumped;
        assertEquals(List.of("one", "two", "appended"), map.get("probe"));
        assertEquals(List.of("configured", "default"), map.get("source"));
        assertEquals("invariant", map.get("fixed"));
      }
    }
  }

  @Test
  public void testGeneratedSolrJRequestReturnsDumpFields() throws Exception {
    var request = new DebugApi.DumpRequest(IndexType.CORE, CORE_NAME);
    request.setIncludeInitArgs(true);
    request.setIncludeDefaults(true);
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME));
    assertEquals("implicit", response.params.get("fromParamSet"));
    assertEquals("explicit", ((Map<?, ?>) response.defaults).get("echoParams"));
    assertTrue(response.initArgs instanceof Map);
    assertEquals("/debug", response.context.get("path"));
    assertEquals("GET", response.context.get("httpMethod"));
    for (var value : response.context.values()) {
      assertTrue(
          String.valueOf(value),
          value instanceof String || value instanceof Number || value instanceof Boolean);
    }
    assertNull(response.streams);
    assertNull(response.urlTemplateValues);
  }

  @Test
  public void testGeneratedSolrJBodyRequests() throws Exception {
    String payload = "debug body";
    byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
    var client = solrTestRule.getSolrClient(CORE_NAME);
    var post =
        new DebugApi.DumpRequestWithBody(
            IndexType.CORE, CORE_NAME, new ByteArrayInputStream(bytes));
    var postResponse = post.process(client);
    assertEquals(1, postResponse.streams.size());
    var stream = postResponse.streams.getFirst();
    assertEquals(payload, stream.stream);
  }

  @Test
  public void testPostEchoesRequestBody() throws Exception {
    String payload = "{\"message\":\"debug body\"}";
    for (var parser :
        List.of(
            new JsonMapResponseParser(), new XMLResponseParser(), new JavaBinResponseParser())) {
      var request =
          new V2Request.Builder("/cores/" + CORE_NAME + "/debug")
              .withMethod(SolrRequest.METHOD.POST)
              .withPayload(payload)
              .withResponseParser(parser)
              .build();
      var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
      var streams = (List<?>) response.get("streams");
      assertEquals(1, streams.size());
      var stream = streams.getFirst();
      if (stream instanceof NamedList<?> named) {
        assertEquals(payload, named.get("stream"));
      } else {
        assertEquals(payload, ((Map<?, ?>) stream).get("stream"));
      }
    }
  }

  @Test
  public void testPutIsNotSupported() {
    var request =
        new V2Request.Builder("/cores/" + CORE_NAME + "/debug")
            .withMethod(SolrRequest.METHOD.PUT)
            .withPayload("{\"message\":\"debug body\"}")
            .build();
    RemoteSolrException error =
        expectThrows(
            RemoteSolrException.class,
            () -> request.process(solrTestRule.getSolrClient(CORE_NAME)));
    assertEquals(405, error.code());
  }

  @Test
  public void testPostFormParameters() throws Exception {
    var response = postBody("application/x-www-form-urlencoded", "field=alpha&field=beta");
    assertEquals(List.of("alpha", "beta"), ((Map<?, ?>) response.get("params")).get("field"));
    assertNull(response.get("streams"));
  }

  @Test
  public void testPostMultipartFieldAndFile() throws Exception {
    String multipart =
        "--bodyprobe\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nalpha\r\n"
            + "--bodyprobe\r\nContent-Disposition: form-data; name=\"upload\"; filename=\"probe.txt\"\r\n"
            + "Content-Type: text/plain\r\n\r\nfile-body\r\n--bodyprobe--\r\n";
    var response = postBody("multipart/form-data; boundary=bodyprobe", multipart);
    assertEquals("alpha", ((Map<?, ?>) response.get("params")).get("field"));
    var streams = (List<?>) response.get("streams");
    assertEquals(1, streams.size());
    var stream = (Map<?, ?>) streams.getFirst();
    assertEquals("upload", stream.get("name"));
    assertEquals("probe.txt", stream.get("sourceInfo"));
    assertEquals(9L, ((Number) stream.get("size")).longValue());
    assertEquals("text/plain", stream.get("contentType"));
    assertEquals("file-body", stream.get("stream"));
  }

  private static Map<?, ?> postBody(String contentType, String body) throws Exception {
    var uri = URI.create(solrTestRule.getJetty().getBaseURLV2() + "/cores/" + CORE_NAME + "/debug");
    var request =
        HttpRequest.newBuilder(uri)
            .header("Content-Type", contentType)
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    try (var client = HttpClient.newHttpClient()) {
      var response = client.send(request, HttpResponse.BodyHandlers.ofString());
      assertEquals(response.body(), 200, response.statusCode());
      return new ObjectMapper().readValue(response.body(), Map.class);
    }
  }

  @Test
  public void testTrailingSlashDoesNotExposeDisplacedHandler() throws Exception {
    // Only the configured handler name differs. Both v1 requests use the canonical path.
    for (String core : List.of(EXACT_CORE_NAME, SLASH_CORE_NAME)) {
      var request = new GenericSolrRequest(SolrRequest.METHOD.GET, "/" + core + "/debug/dump");
      request.setResponseParser(new JsonMapResponseParser());
      var v1 = request.process(solrTestRule.getAdminClient()).getResponse();
      assertEquals(core, "configured", ((Map<?, ?>) v1.get("params")).get("source"));
    }

    var exact = new DebugApi.DumpRequest(IndexType.CORE, EXACT_CORE_NAME);
    var response = exact.process(solrTestRule.getSolrClient(EXACT_CORE_NAME));
    assertEquals("configured", response.params.get("source"));

    var slash = new DebugApi.DumpRequest(IndexType.CORE, SLASH_CORE_NAME);
    try {
      var unexpected = slash.process(solrTestRule.getSolrClient(SLASH_CORE_NAME));
      fail("Displaced handler answered v2 with source=" + unexpected.params.get("source"));
    } catch (RemoteSolrException e) {
      assertEquals(404, e.code());
    }
  }

  @Test
  public void testDisabledHandlerIsNotReenabledByAnotherInstance() {
    assertMissingDebugRoute(DISABLED_CORE_NAME);
  }

  private static void assertMissingDebugRoute(String core) {
    assertMissingV2Route(core, "/debug");
  }

  private static void assertMissingV2Route(String core, String path) {
    var request = new V2Request.Builder("/cores/" + core + path).GET().build();
    RemoteSolrException error =
        expectThrows(
            RemoteSolrException.class, () -> request.process(solrTestRule.getSolrClient(core)));
    assertEquals(404, error.code());
  }

  @Test
  public void testV2OnlyHandlerSupportsJerseyRoute() throws Exception {
    for (SolrRequest.METHOD method : List.of(SolrRequest.METHOD.GET, SolrRequest.METHOD.POST)) {
      var builder =
          new V2Request.Builder("/cores/" + V2_ONLY_CORE_NAME + "/debug").withMethod(method);
      if (method != SolrRequest.METHOD.GET) builder.withPayload("{\"test\":true}");
      var request = builder.build();
      request.setResponseParser(new JsonMapResponseParser());
      var response = request.process(solrTestRule.getSolrClient(V2_ONLY_CORE_NAME)).getResponse();
      assertNotNull(response.get("params"));
      if (method != SolrRequest.METHOD.GET) assertNotNull(response.get("streams"));
    }
  }

  @Test
  public void testCustomHandlerKeepsItsLegacyV2Path() throws Exception {
    var request =
        new V2Request.Builder("/cores/" + DISABLED_CORE_NAME + "/another-dump").GET().build();
    assertNotNull(
        request
            .process(solrTestRule.getSolrClient(DISABLED_CORE_NAME))
            .getResponse()
            .get("params"));
  }

  @Test
  public void testOtherHandlerNamesDoNotRegisterTheFixedRoute() {
    var handler = new DumpRequestHandler();
    handler.setPluginInfo(
        new PluginInfo(
            "requestHandler", Map.of("name", "/other", "class", "solr.DumpRequestHandler")));
    assertFalse(handler.registerV2());
    assertTrue(handler.getJerseyResources().isEmpty());
  }

  @Test
  public void testSubclassDoesNotInheritFixedRoute() {
    var handler = new DumpRequestHandler() {};
    handler.setPluginInfo(
        new PluginInfo(
            "requestHandler",
            Map.of("name", "/debug/dump", "class", handler.getClass().getName())));
    assertFalse(handler.registerV2());
    assertTrue(handler.getJerseyResources().isEmpty());
  }

  @Test
  public void testExplicitV2RegistrationDoesNotExposeMultiSegmentLegacyPath() {
    // The legacy handler-name substitution treats "/debug/dump" as one trie segment.
    assertMissingV2Route(V2_ONLY_CORE_NAME, "/debug/dump");
  }

  @Test
  public void testLazyDefaultHandlerDoesNotRegisterDebugRoutes() {
    assertMissingDebugRoute(LAZY_CORE_NAME);
    assertMissingV2Route(LAZY_CORE_NAME, "/debug/dump");
  }

  @Test
  public void testLazyCustomHandlerRetainsLegacyV2Path() throws Exception {
    assertNotNull(legacyDump(LAZY_CORE_NAME, "/lazy-dump"));
    assertNotNull(legacyDump(LAZY_CORE_NAME, "/lazy-dump"));
    assertMissingDebugRoute(LAZY_CORE_NAME);
  }

  private static Map<?, ?> legacyDump(String core, String path) throws Exception {
    var request =
        new V2Request.Builder("/cores/" + core + path)
            .withResponseParser(new JsonMapResponseParser())
            .GET()
            .build();
    return (Map<?, ?>)
        request.process(solrTestRule.getSolrClient(core)).getResponse().get("params");
  }
}
