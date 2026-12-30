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
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks that the v2 core buffer, recovery and election APIs need core-admin-edit. */
public class CoreV2PermissionTest extends SolrCloudTestCase {
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    String security =
        """
        {
          "formatVersion": 2,
          "authentication": {
            "class": "solr.MultiAuthPlugin",
            "schemes": [
              {
                "scheme": "basic",
                "class": "solr.BasicAuthPlugin",
                "blockUnknown": true,
                "realm": "solr",
                "credentials": {"reader": "HASH", "editor": "HASH", "admin": "HASH"}
              }
            ]
          },
          "authorization": {
            "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
            "schemes": [
              {
                "scheme": "basic",
                "class": "solr.RuleBasedAuthorizationPlugin",
                "user-role": {"reader": "reader", "editor": "editor", "admin": "admin"}
              }
            ],
            "permissions": [
              {"name": "core-admin-read", "role": "reader"},
              {"name": "core-admin-edit", "role": "editor"},
              {"name": "all", "role": "admin"}
            ]
          }
        }"""
            .replace("HASH", hash);
    configureCluster(1).withSecurityJson(security).configure();
  }

  @Test
  public void testEditPermissionRequired() {
    for (String user : new String[] {"reader", "editor"}) {
      // Editors pass authorization and reach the API's own missing-core check.
      final int expected = "reader".equals(user) ? 403 : 404;
      final SolrRequest<?> buffer = new CoresApi.RequestBufferUpdates("missingCore");
      final SolrRequest<?> apply = new CoresApi.RequestApplyCoreUpdates("missingCore");
      final SolrRequest<?> sync = new CoresApi.RequestSyncShard("missingCore");
      final SolrRequest<?> rejoin = new CoresApi.RejoinLeaderElection("missingCore");
      final SolrRequest<?> recover = new CoresApi.RequestCoreRecovery("missingCore");
      final var prepare = new CoresApi.PrepareCoreRecovery("missingCore");
      prepare.setCoreNodeName("core_node1");
      prepare.setState("active");
      for (SolrRequest<?> request : List.of(buffer, apply, sync, rejoin, recover, prepare)) {
        request.setBasicAuthCredentials(user, PASSWORD);
        final var error =
            expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
        assertEquals(user + " " + request.getPath(), expected, error.code());
      }
    }
  }
}
