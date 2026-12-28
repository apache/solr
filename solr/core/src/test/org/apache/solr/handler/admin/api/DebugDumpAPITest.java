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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.json.JsonMapResponseParser;
import org.apache.solr.common.params.ModifiableSolrParams;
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

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    Path configs = createTempDir("debugDumpConfig");
    Path configSet = configs.resolve("enabled");
    Path disabledConfigSet = configs.resolve("disabled");
    System.setProperty(ALLOW_PATHS_SYSPROP, configs.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    PathUtils.copyDirectory(ExternalPaths.DEFAULT_CONFIGSET, configSet);
    PathUtils.copyDirectory(ExternalPaths.DEFAULT_CONFIGSET, disabledConfigSet);
    Path solrConfig = disabledConfigSet.resolve("solrconfig.xml");
    String xml = Files.readString(solrConfig);
    assertTrue(xml.contains("</config>"));
    Files.writeString(
        solrConfig,
        xml.replace(
            "</config>",
            "<requestHandler name=\"/debug/dump\" class=\"solr.NoOpRequestHandler\"/>"
                + "<requestHandler name=\"/another-dump\" class=\"solr.DumpRequestHandler\""
                + " registerPath=\"/solr,/v2\"/></config>"));
    solrTestRule.newCollection(CORE_NAME).withConfigSet(configSet).create();
    solrTestRule.newCollection(DISABLED_CORE_NAME).withConfigSet(disabledConfigSet).create();
  }

  @Test
  public void testGetEchoesQueryParameters() throws Exception {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.add("probe", "one", "two");
    var request =
        new V2Request.Builder("/cores/" + CORE_NAME + "/debug/dump")
            .withParams(params)
            .GET()
            .build();
    request.setResponseParser(new JsonMapResponseParser());
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
    assertTrue(response.get("params") instanceof Map);
    assertEquals(List.of("one", "two"), ((Map<?, ?>) response.get("params")).get("probe"));
    assertNotNull(response.get("context"));
  }

  @Test
  public void testPostAndPutEchoRequestBody() throws Exception {
    String payload = "{\"message\":\"debug body\"}";
    for (SolrRequest.METHOD method : List.of(SolrRequest.METHOD.POST, SolrRequest.METHOD.PUT)) {
      var request =
          new V2Request.Builder("/cores/" + CORE_NAME + "/debug/dump")
              .withMethod(method)
              .withPayload(payload)
              .build();
      request.setResponseParser(new JsonMapResponseParser());
      var response = request.process(solrTestRule.getSolrClient(CORE_NAME)).getResponse();
      assertTrue(response.get("streams") instanceof List);
      var streams = (List<?>) response.get("streams");
      assertEquals(1, streams.size());
      assertTrue(streams.getFirst() instanceof Map);
      assertEquals(payload, ((Map<?, ?>) streams.getFirst()).get("stream"));
    }
  }

  @Test
  public void testDisabledHandlerIsNotReenabledByAnotherInstance() {
    var request =
        new V2Request.Builder("/cores/" + DISABLED_CORE_NAME + "/debug/dump").GET().build();
    RemoteSolrException error =
        expectThrows(
            RemoteSolrException.class,
            () -> request.process(solrTestRule.getSolrClient(DISABLED_CORE_NAME)));
    assertEquals(404, error.code());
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
  public void testExplicitV2RegistrationRetainsLegacyApi() {
    var handler = new DumpRequestHandler();
    handler.setPluginInfo(
        new PluginInfo(
            "requestHandler",
            Map.of(
                "name", "/debug/dump",
                "class", "solr.DumpRequestHandler",
                "registerPath", "/solr,/v2")));
    assertFalse(handler.getApis().isEmpty());
  }
}
