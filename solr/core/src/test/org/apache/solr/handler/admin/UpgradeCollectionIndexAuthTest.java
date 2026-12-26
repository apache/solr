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
package org.apache.solr.handler.admin;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.util.SecurityJson;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests the Collections API UPGRADEINDEX action with authentication enabled: the requests between
 * nodes and the re-adds forwarded to the shard leader come from background threads, not from the
 * user's request.
 */
public class UpgradeCollectionIndexAuthTest extends UpgradeIndexCloudTestCase {
  private static final String COLLECTION = "upgrade_with_auth";
  private static final int NUM_DOCS = 20;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2)
        .addConfig("conf", configset("cloud-minimal-inplace-updates"))
        .withSecurityJson(SecurityJson.SIMPLE)
        .configure();
  }

  @Test
  public void testUpgradeWithBasicAuth() throws Exception {
    withAuth(CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 2))
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 2);
    UpdateRequest update = withAuth(new UpdateRequest());
    for (int i = 0; i < NUM_DOCS; i++) {
      update.add("id", Integer.toString(i));
    }
    update.commit(cluster.getSolrClient(), COLLECTION);
    // Old only on the follower, so that its re-adds have to go to the leader's node.
    Replica leader = cluster.getZkStateReader().getLeaderRetry(COLLECTION, "shard1");
    for (Replica replica : getCollectionState(COLLECTION).getSlice("shard1").getReplicas()) {
      if (!replica.getName().equals(leader.getName())) {
        markSegmentsAsPreviousMajor(List.of(replica));
      }
    }

    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("action", CollectionParams.CollectionAction.UPGRADEINDEX.toString());
    params.set("name", COLLECTION);
    assertEquals(
        Map.of("shard1", "upgraded"),
        cluster
            .getSolrClient()
            .request(
                withAuth(
                    new GenericSolrRequest(
                        SolrRequest.METHOD.GET,
                        "/admin/collections",
                        SolrRequest.SolrRequestType.ADMIN,
                        params)))
            .get("shards"));
  }

  private static <T extends SolrRequest<?>> T withAuth(T request) {
    request.setBasicAuthCredentials(SecurityJson.USER, SecurityJson.PASS);
    return request;
  }
}
