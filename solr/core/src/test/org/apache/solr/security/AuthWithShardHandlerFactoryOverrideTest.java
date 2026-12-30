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
import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.cloud.SolrCloudAuthTestCase;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Similar to BasicAuthOnSingleNodeTest, but using a different configset, to test SOLR-14569 */
public class AuthWithShardHandlerFactoryOverrideTest extends SolrCloudAuthTestCase {

  private static final String COLLECTION = "authCollection";
  private static final String ALIAS = "alias";

  private static final String SECURITY_CONF =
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
          "permissions": [{"name": "all", "role": "admin"}]
        }
      }
      """;

  @Before
  public void setupCluster() throws Exception {
    configureCluster(1)
        .addConfig("conf", configset("cloud-minimal_override-shardHandler"))
        .withSecurityJson(SECURITY_CONF)
        .configure();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 4, 1)
        .setBasicAuthCredentials("solr", "SolrRocks")
        .process(cluster.getSolrClient());

    CollectionAdminRequest.createAlias(ALIAS, COLLECTION)
        .setBasicAuthCredentials("solr", "SolrRocks")
        .process(cluster.getSolrClient());

    cluster.waitForActiveCollection(COLLECTION, 4, 4);

    JettySolrRunner jetty = cluster.getJettySolrRunner(0);
    jetty.stop();
    cluster.waitForJettyToStop(jetty);
    jetty.start();
    cluster.waitForAllNodes(30);
    cluster.waitForActiveCollection(COLLECTION, 4, 4);
  }

  @Override
  @After
  public void tearDown() throws Exception {
    cluster.shutdown();
    super.tearDown();
  }

  @Test
  public void collectionTest() throws Exception {
    try (SolrClient client =
        new HttpJettySolrClient.Builder(cluster.getJettySolrRunner(0).getBaseUrl().toString())
            .build()) {

      for (int i = 0; i < 30; i++) {
        SolrResponse response =
            new QueryRequest(params("q", "*:*"))
                .setBasicAuthCredentials("solr", "SolrRocks")
                .process(client, COLLECTION);
        // likely to be non-null, even if an error occurred
        assertNotNull(response);
        assertNotNull(response.getResponse());
        // now we know we have results
        assertNotNull(response.getResponse().get("response"));
      }
    }
  }

  @Test
  public void aliasTest() throws Exception {
    try (SolrClient client =
        new HttpJettySolrClient.Builder(cluster.getJettySolrRunner(0).getBaseUrl().toString())
            .build()) {

      for (int i = 0; i < 30; i++) {
        SolrResponse response =
            new QueryRequest(params("q", "*:*"))
                .setBasicAuthCredentials("solr", "SolrRocks")
                .process(client, ALIAS);
        // likely to be non-null, even if an error occurred
        assertNotNull(response);
        assertNotNull(response.getResponse());
        // now we know we have results
        assertNotNull(response.getResponse().get("response"));
      }
    }
  }
}
