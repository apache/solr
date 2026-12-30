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

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.cloud.SolrCloudAuthTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class BasicAuthOnSingleNodeTest extends SolrCloudAuthTestCase {

  private static final String COLLECTION = "authCollection";

  @Before
  public void setupCluster() throws Exception {
    configureCluster(1)
        .addConfig("conf", configset("cloud-minimal"))
        .withSecurityJson(STD_CONF)
        .configure();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 4, 1)
        .setBasicAuthCredentials("solr", "SolrRocks")
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 4, 4);
  }

  @Override
  @After
  public void tearDown() throws Exception {
    cluster.shutdown();
    super.tearDown();
  }

  @Test
  public void basicTest() throws Exception {
    try (SolrClient client =
        new HttpJettySolrClient.Builder(cluster.getJettySolrRunner(0).getBaseUrl().toString())
            .build()) {

      // SOLR-13510, this will be failed if the listener (handling inject credential in header) is
      // called in another thread since SolrRequestInfo will return null in that case.
      for (int i = 0; i < 30; i++) {
        assertNotNull(
            new QueryRequest(params("q", "*:*"))
                .setBasicAuthCredentials("solr", "SolrRocks")
                .process(client, COLLECTION));
      }
    }
  }

  @Test
  public void testDeleteSecurityJsonZnode() throws Exception {
    try (SolrClient client =
        new HttpJettySolrClient.Builder(cluster.getJettySolrRunner(0).getBaseUrl().toString())
            .build()) {
      try {
        new QueryRequest(params("q", "*:*")).process(client, COLLECTION);
        fail("Should throw exception due to authentication needed");
      } catch (Exception e) {
        /* Ignore */
      }

      // Deleting security.json will disable security - before SOLR-9679 it would instead cause an
      // exception
      cluster.getZkClient().delete("/security.json", -1);

      int count = 0;
      boolean done = false;
      // Assert that security is turned off. This is async, so we retry up to 5s before failing the
      // test
      while (!done) {
        try {
          Thread.sleep(500);
          count += 1;
          new QueryRequest(params("q", "*:*")).process(client, COLLECTION);
          done = true;
        } catch (Exception e) {
          if (count >= 10) {
            fail("Failed 10 times to query without credentials after removing security.json");
          }
        }
      }
    }
  }

  protected static final String STD_CONF =
      """
      {
        "formatVersion": 2,
        "authentication": {
          "class": "solr.MultiAuthPlugin",
          "schemes": [{
            "scheme": "basic",
            "class": "solr.BasicAuthPlugin",
            "blockUnknown": true,
            "realm": "solr",
            "credentials": {"solr": "JeRyxP8A3dVWhFgFbf/Eg2RXmuoU8BE5gbNQyxmGAJQ= 6zkmjMjkMKyJX6/f0VarEWQujju5BzxZXub6WOrEKCw="}
          }]
        },
        "authorization": {
          "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
          "schemes": [{
            "scheme": "basic",
            "class": "solr.RuleBasedAuthorizationPlugin",
            "user-role": {"solr": "admin"}
          }],
          "permissions": [
            {"name": "security-edit", "role": "admin"},
            {"name": "collection-admin-edit", "role": "admin"},
            {"name": "core-admin-edit", "role": "admin"}
          ]
        }
      }
      """;
}
