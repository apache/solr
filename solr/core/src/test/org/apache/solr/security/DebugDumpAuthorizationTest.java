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
package org.apache.solr.security;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.api.endpoint.DebugDumpApi;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.json.JsonMapResponseParser;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.Utils;
import org.apache.solr.handler.DumpRequestHandler;
import org.apache.solr.handler.admin.api.DebugDump;
import org.apache.solr.jersey.PermissionName;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks debug dump access with predefined and path-specific permissions. */
public class DebugDumpAuthorizationTest extends SolrCloudTestCase {
  private static final String COLLECTION = "debugDumpAuth";
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    Map<String, Object> security =
        Map.of(
            "authentication",
            Map.of(
                "blockUnknown",
                true,
                "class",
                "solr.BasicAuthPlugin",
                "credentials",
                Map.of("admin", hash, "monitor", hash)),
            "authorization",
            Map.of(
                "class", "solr.RuleBasedAuthorizationPlugin",
                "permissions",
                    List.of(
                        Map.of("name", "core-admin-read", "role", "monitor"),
                        Map.of(
                            "name",
                            "dump-init-args",
                            "collection",
                            COLLECTION,
                            "path",
                            "/debug",
                            "params",
                            Map.of("initArgs", "true"),
                            "role",
                            "operator"),
                        Map.of("name", "all", "role", "admin")),
                "user-role", Map.of("admin", "admin", "monitor", "monitor")));
    configureCluster(2)
        .addConfig("conf", configset("cloud-minimal"))
        .withSecurityJson(Utils.toJSONString(security))
        .configure();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
        .setCreateNodeSet(cluster.getJettySolrRunner(0).getNodeName())
        .setBasicAuthCredentials("admin", PASSWORD)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 1);
  }

  private static String coreName() {
    return cluster.getJettySolrRunner(0).getCoreContainer().getAllCoreNames().stream()
        .filter(name -> name.startsWith(COLLECTION + "_"))
        .findFirst()
        .orElseThrow();
  }

  @Test
  public void testResourcePermissionsMatchLegacyHandler() throws Exception {
    // A catch-all rule can reject a request before Jersey looks up the method's permission.
    var expected = new DumpRequestHandler().getPermissionName(null);
    for (var endpoint : DebugDumpApi.class.getDeclaredMethods()) {
      var method = DebugDump.class.getMethod(endpoint.getName(), endpoint.getParameterTypes());
      var permission = method.getAnnotation(PermissionName.class);
      assertNotNull(method.getName(), permission);
      assertEquals(method.getName(), expected, permission.value());
    }
  }

  private static V2Request requestFor(String path, SolrRequest.METHOD method, String user) {
    var builder = new V2Request.Builder(path).withMethod(method);
    if (method != SolrRequest.METHOD.GET) builder.withPayload("{}");
    var request = builder.build();
    request.setBasicAuthCredentials(user, PASSWORD);
    return request;
  }

  private static void assertAccess(SolrClient client, String path, SolrRequest.METHOD method)
      throws Exception {
    var response = requestFor(path, method, "admin").process(client).getResponse();
    assertNotNull(response.get("params"));
    if (method != SolrRequest.METHOD.GET) assertNotNull(response.get("streams"));
    RemoteSolrException denied =
        expectThrows(
            RemoteSolrException.class, () -> requestFor(path, method, "monitor").process(client));
    assertEquals(403, denied.code());
  }

  @Test
  public void testCoreAccessWithAllRule() throws Exception {
    var client = cluster.getJettySolrRunner(0).getSolrClient();
    String core = coreName();
    for (var method :
        List.of(SolrRequest.METHOD.GET, SolrRequest.METHOD.POST, SolrRequest.METHOD.PUT)) {
      assertAccess(client, "/cores/" + core + "/debug", method);
    }

    var legacy = new GenericSolrRequest(SolrRequest.METHOD.GET, "/" + core + "/debug/dump");
    legacy.setBasicAuthCredentials("admin", PASSWORD);
    assertNotNull(legacy.process(client).getResponse().get("params"));
    legacy.setBasicAuthCredentials("monitor", PASSWORD);
    assertEquals(403, expectThrows(RemoteSolrException.class, () -> legacy.process(client)).code());
  }

  @Test
  public void testCollectionAccessOnHostingAndForwardingNodes() throws Exception {
    String path = "/collections/" + COLLECTION + "/debug";
    assertAccess(cluster.getJettySolrRunner(0).getSolrClient(), path, SolrRequest.METHOD.GET);
    var forwarder = cluster.getJettySolrRunner(1);
    assertTrue(forwarder.getCoreContainer().getAllCoreNames().isEmpty());
    assertAccess(forwarder.getSolrClient(), path, SolrRequest.METHOD.GET);
  }

  @Test
  public void testCollectionPathTemplateValuesOnHostingAndForwardingNodes() throws Exception {
    var params = new ModifiableSolrParams();
    params.add("urlTemplateValues", "indexType", "indexName", "collection");
    for (int node : List.of(0, 1)) {
      var request =
          new V2Request.Builder("/collections/" + COLLECTION + "/debug")
              .withParams(params)
              .GET()
              .build();
      request.setBasicAuthCredentials("admin", PASSWORD);
      request.setResponseParser(new JsonMapResponseParser());
      var response =
          request.process(cluster.getJettySolrRunner(node).getSolrClient()).getResponse();
      var values = (Map<?, ?>) response.get("urlTemplateValues");
      assertTrue(List.of("collections", "c").contains(values.get("indexType")));
      assertEquals(COLLECTION, values.get("indexName"));
      assertEquals(COLLECTION, values.get("collection"));
    }
  }

  @Test
  public void testCustomRuleRestrictsInitArgsOnDebugPath() throws Exception {
    var client = cluster.getJettySolrRunner(0).getSolrClient();
    String path = "/collections/" + COLLECTION + "/debug";
    var params = new ModifiableSolrParams().set("initArgs", "true");
    var request = new V2Request.Builder(path).withParams(params).GET().build();
    request.setBasicAuthCredentials("admin", PASSWORD);
    assertEquals(
        403, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertNotNull(
        requestFor(path, SolrRequest.METHOD.GET, "admin")
            .process(client)
            .getResponse()
            .get("params"));
  }
}
