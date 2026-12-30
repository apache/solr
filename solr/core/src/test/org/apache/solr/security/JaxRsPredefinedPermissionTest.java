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
import org.apache.solr.client.solrj.request.LoggingApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.junit.BeforeClass;
import org.junit.Test;

public class JaxRsPredefinedPermissionTest extends SolrCloudTestCase {
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    Map<String, Object> security =
        Map.of(
            "formatVersion",
            2,
            "authentication",
            Map.of(
                "class",
                "solr.MultiAuthPlugin",
                "schemes",
                List.of(
                    Map.of(
                        "scheme",
                        "basic",
                        "class",
                        "solr.BasicAuthPlugin",
                        "blockUnknown",
                        true,
                        "realm",
                        "solr",
                        "credentials",
                        Map.of(
                            "admin", hash, "monitor", hash, "reader", hash, "collreader", hash)))),
            "authorization",
            Map.of(
                "class",
                "solr.MultiAuthRuleBasedAuthorizationPlugin",
                "schemes",
                List.of(
                    Map.of(
                        "scheme",
                        "basic",
                        "class",
                        "solr.RuleBasedAuthorizationPlugin",
                        "user-role",
                        Map.of(
                            "admin",
                            "admin",
                            "monitor",
                            "monitor",
                            "reader",
                            "reader",
                            "collreader",
                            "collreader"))),
                "permissions",
                List.of(
                    Map.of("name", "config-read", "role", "monitor"),
                    Map.of("name", "collection-admin-read", "role", "collreader"),
                    Map.of("name", "all", "role", "admin"))));
    configureCluster(1).withSecurityJson(Utils.toJSONString(security)).configure();
  }

  private static void listLoggers(String user) throws Exception {
    LoggingApi.ListAllLoggersAndLevels req = new LoggingApi.ListAllLoggersAndLevels();
    req.setBasicAuthCredentials(user, PASSWORD);
    req.process(cluster.getJettySolrRunner(0).getSolrClient());
  }

  @Test
  public void testPredefinedPermissionAllowedDespiteAllRule() throws Exception {
    listLoggers("monitor");
  }

  @Test
  public void testUserWithoutPermissionForbidden() {
    RemoteSolrException e = expectThrows(RemoteSolrException.class, () -> listLoggers("reader"));
    assertEquals(403, e.code());
  }

  @Test
  public void testNodeRoleReadPermissions() throws Exception {
    String node = cluster.getJettySolrRunner(0).getNodeName();
    for (String path :
        List.of(
            "/cluster/node-roles",
            "/cluster/node-roles/supported",
            "/cluster/node-roles/role/data",
            "/cluster/node-roles/role/data/on",
            "/cluster/node-roles/node/" + node)) {
      final var forbidden = new V2Request.Builder(path).GET().build();
      forbidden.setBasicAuthCredentials("reader", PASSWORD);
      assertEquals(
          path,
          403,
          expectThrows(
                  RemoteSolrException.class,
                  () -> forbidden.process(cluster.getJettySolrRunner(0).getSolrClient()))
              .code());
      final var allowed = new V2Request.Builder(path).GET().build();
      allowed.setBasicAuthCredentials("collreader", PASSWORD);
      assertNotNull(path, allowed.process(cluster.getJettySolrRunner(0).getSolrClient()));
    }
  }
}
