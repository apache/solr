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
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks debug dump access with predefined permissions. */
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
                        Map.of("name", "all", "role", "admin")),
                "user-role", Map.of("admin", "admin", "monitor", "monitor")));
    configureCluster(1)
        .addConfig("conf", configset("cloud-minimal"))
        .withSecurityJson(Utils.toJSONString(security))
        .configure();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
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

  private static V2Request requestFor(String user) {
    var request = new V2Request.Builder("/cores/" + coreName() + "/debug").GET().build();
    request.setBasicAuthCredentials(user, PASSWORD);
    return request;
  }

  private static GenericSolrRequest legacyRequestFor(String user) {
    var request = new GenericSolrRequest(SolrRequest.METHOD.GET, "/" + coreName() + "/debug/dump");
    request.setBasicAuthCredentials(user, PASSWORD);
    return request;
  }

  private static V2Request collectionRequestFor(String user) {
    var request = new V2Request.Builder("/collections/" + COLLECTION + "/debug").GET().build();
    request.setBasicAuthCredentials(user, PASSWORD);
    return request;
  }

  @Test
  public void testAllPermissionRequired() throws Exception {
    assertEquals(
        0, requestFor("admin").process(cluster.getJettySolrRunner(0).getSolrClient()).getStatus());
    assertNotNull(
        legacyRequestFor("admin")
            .process(cluster.getJettySolrRunner(0).getSolrClient())
            .getResponse()
            .get("params"));
    RemoteSolrException denied =
        expectThrows(
            RemoteSolrException.class,
            () -> requestFor("monitor").process(cluster.getJettySolrRunner(0).getSolrClient()));
    assertEquals(403, denied.code());
    RemoteSolrException legacyDenied =
        expectThrows(
            RemoteSolrException.class,
            () ->
                legacyRequestFor("monitor").process(cluster.getJettySolrRunner(0).getSolrClient()));
    assertEquals(403, legacyDenied.code());
  }

  @Test
  public void testCollectionPathUsesSamePermission() throws Exception {
    assertEquals(
        0,
        collectionRequestFor("admin")
            .process(cluster.getJettySolrRunner(0).getSolrClient())
            .getStatus());
    RemoteSolrException denied =
        expectThrows(
            RemoteSolrException.class,
            () ->
                collectionRequestFor("monitor")
                    .process(cluster.getJettySolrRunner(0).getSolrClient()));
    assertEquals(403, denied.code());
  }
}
