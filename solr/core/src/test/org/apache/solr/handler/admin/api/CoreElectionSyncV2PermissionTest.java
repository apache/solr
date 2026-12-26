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

import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks the authorization boundary of the migrated node/core mutations. */
public class CoreElectionSyncV2PermissionTest extends SolrCloudTestCase {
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
                    Map.of("reader", hash, "editor", hash, "admin", hash)),
            "authorization",
                Map.of(
                    "class",
                    "solr.RuleBasedAuthorizationPlugin",
                    "permissions",
                    List.of(
                        Map.of("name", "core-admin-read", "role", "reader"),
                        Map.of("name", "core-admin-edit", "role", "editor"),
                        Map.of("name", "all", "role", "admin")),
                    "user-role",
                    Map.of("reader", "reader", "editor", "editor", "admin", "admin")));
    configureCluster(1).withSecurityJson(Utils.toJSONString(security)).configure();
  }

  @Test
  public void testEditPermissionRequired() {
    for (String[] example :
        new String[][] {
          {"/cores/missingCore/request-sync-shard", "{}", "404"},
          {"/cores/missingCore/rejoin-leader-election", "{}", "404"}
        }) {
      assertEquals(example[0], 403, execute(example, "reader").code());
      // Editor gets through authorization to the resource's own missing-input/core validation.
      assertEquals(example[0], Integer.parseInt(example[2]), execute(example, "editor").code());
    }
  }

  private static RemoteSolrException execute(String[] example, String user) {
    final var request =
        new V2Request.Builder(example[0])
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(example[1])
            .build();
    request.setBasicAuthCredentials(user, PASSWORD);
    return expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
  }
}
