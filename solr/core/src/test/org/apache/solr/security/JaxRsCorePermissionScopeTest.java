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

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.eclipse.jetty.client.ContentResponse;
import org.eclipse.jetty.http.HttpHeader;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests the collection scope of core-level Jersey permissions. */
public class JaxRsCorePermissionScopeTest extends SolrCloudTestCase {
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    var authentication =
        Map.of(
            "class",
            "solr.BasicAuthPlugin",
            "blockUnknown",
            true,
            "credentials",
            Map.of(
                "admin", hash,
                "reader", hash,
                "wide", hash,
                "default", hash,
                "denied", hash));
    var authorization =
        Map.of(
            "class",
            "solr.RuleBasedAuthorizationPlugin",
            "permissions",
            List.of(
                Map.of(
                    "name",
                    "restricted-replication",
                    "collection",
                    "locked",
                    "path",
                    "/replication",
                    "role",
                    "admin"),
                Map.of("name", "core-admin-read", "collection", "allowed", "role", "reader"),
                Map.of("name", "core-admin-read", "collection", "*", "role", "wide"),
                Map.of("name", "core-admin-read", "role", "default"),
                Map.of("name", "all", "role", "admin")),
            "user-role",
            Map.of(
                "admin",
                List.of("admin", "reader", "wide", "default"),
                "reader",
                "reader",
                "wide",
                "wide",
                "default",
                "default",
                "denied",
                "denied"));
    configureCluster(1)
        .addConfig("scope", configset("cache-control"))
        .withSecurityJson(
            Utils.toJSONString(
                Map.of("authentication", authentication, "authorization", authorization)))
        .configure();
    for (String name : List.of("allowed", "other", "locked")) {
      var create = CollectionAdminRequest.createCollection(name, "scope", 1, 1);
      create.setBasicAuthCredentials("admin", PASSWORD);
      create.process(cluster.getSolrClient());
      cluster.waitForActiveCollection(name, 1, 1);
    }
  }

  private ContentResponse request(String path, String user) throws Exception {
    String credentials =
        Base64.getEncoder()
            .encodeToString((user + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
    var jetty = cluster.getJettySolrRunner(0);
    String url = jetty.getBaseUrl().toURI().resolve(path + "?wt=json").toString();
    var request = jetty.getSolrClient().getHttpClient().newRequest(url);
    request.headers(headers -> headers.put(HttpHeader.AUTHORIZATION, "Basic " + credentials));
    return request.send();
  }

  private String replicationPath(String collection) {
    String core = getCollectionState(collection).getSlice("shard1").getLeader().getCoreName();
    return "/api/cores/" + core + "/replication";
  }

  @Test
  public void testNamedCollectionGrant() throws Exception {
    assertEquals(200, request(replicationPath("allowed"), "reader").getStatus());
  }

  @Test
  public void testNamedGrantDoesNotCoverOtherCollection() throws Exception {
    assertEquals(403, request(replicationPath("other"), "reader").getStatus());
  }

  @Test
  public void testNamedGrantDoesNotOverrideRestrictedPath() throws Exception {
    assertEquals(403, request(replicationPath("locked"), "reader").getStatus());
  }

  @Test
  public void testUnprivilegedUserDenied() throws Exception {
    assertEquals(403, request(replicationPath("allowed"), "denied").getStatus());
  }

  @Test
  public void testWildcardGrant() throws Exception {
    assertEquals(200, request(replicationPath("other"), "wide").getStatus());
  }

  @Test
  public void testWildcardGrantDoesNotOverrideRestrictedPath() throws Exception {
    assertEquals(403, request(replicationPath("locked"), "wide").getStatus());
  }

  @Test
  public void testAdministratorCanReadRestrictedPath() throws Exception {
    assertEquals(200, request(replicationPath("locked"), "admin").getStatus());
  }

  @Test
  public void testDefaultAdminScopeGrantCoversCollectionAgnosticApi() throws Exception {
    assertEquals(200, request("/api/cores", "default").getStatus());
  }
}
