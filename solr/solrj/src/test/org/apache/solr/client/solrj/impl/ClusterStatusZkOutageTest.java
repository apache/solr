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
package org.apache.solr.client.solrj.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.ListCollectionsResponse;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest.METHOD;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CollectionsApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests that a node still answers CLUSTERSTATUS from its last known cluster state while ZooKeeper
 * is down, so that a {@link CloudSolrClient} created during the outage (e.g. in a new pod) can
 * still route requests.
 */
public class ClusterStatusZkOutageTest extends SolrCloudTestCase {

  private static final String COLLECTION = "zkOutageClusterStatus";
  private static int numDocs;
  private static JettySolrRunner hostingNode;
  private static JettySolrRunner otherNode;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2)
        .addConfig("conf", getFile("solrj/solr/configsets/streaming/conf"))
        .configure();
    hostingNode = cluster.getJettySolrRunner(0);
    otherNode = cluster.getJettySolrRunner(1);

    // Only one node hosts the collection, so the other node doesn't watch its state
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
        .setCreateNodeSet(hostingNode.getNodeName())
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 1);

    numDocs = atLeast(10);
    List<SolrInputDocument> docs = new ArrayList<>(numDocs);
    for (int i = 0; i < numDocs; i++) {
      docs.add(new SolrInputDocument("id", Integer.toString(i)));
    }
    cluster.getSolrClient().add(COLLECTION, docs);
    cluster.getSolrClient().commit(COLLECTION);
  }

  @Test
  public void testNewClientWorksWhileZkIsDown() throws Exception {
    // The other node only knows the collection's state once something asked it for it
    NamedList<Object> connected = clusterStatus(otherNode.getSolrClient(), COLLECTION);
    assertEquals(Boolean.TRUE, zkConnected(connected));
    assertNotNull(collectionStatus(connected));
    ListCollectionsResponse connectedV2 = listCollectionsDetailed(otherNode.getSolrClient());
    assertEquals(Boolean.TRUE, connectedV2.responseHeader.zkConnected);
    assertNotNull(connectedV2.collectionsDetail.get(COLLECTION));

    // ZooKeeper stays down for the rest of the suite, as there is only this one test.
    cluster.getZkServer().shutdown();
    for (JettySolrRunner node : List.of(hostingNode, otherNode)) {
      new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "node did not notice ZooKeeper is down",
              () -> !node.getCoreContainer().getZkController().getZkClient().isConnected());
    }

    NamedList<Object> cached = clusterStatus(otherNode.getSolrClient(), COLLECTION);
    assertEquals(Boolean.FALSE, zkConnected(cached));
    assertNotNull("Expected the last known collection state", collectionStatus(cached));
    assertEquals(
        Set.of(hostingNode.getNodeName(), otherNode.getNodeName()),
        Set.copyOf((List<?>) cached._get(List.of("cluster", "live_nodes"), null)));

    ListCollectionsResponse cachedV2 = listCollectionsDetailed(otherNode.getSolrClient());
    assertEquals(Boolean.FALSE, cachedV2.responseHeader.zkConnected);
    assertNotNull(
        "Expected the last known collection state", cachedV2.collectionsDetail.get(COLLECTION));

    // A client created now has no state of its own, so it relies on the node's cached state
    try (CloudSolrClient client =
        new CloudSolrClient.Builder(List.of(otherNode.getBaseUrl().toString())).build()) {
      assertEquals(
          numDocs, client.query(COLLECTION, new SolrQuery("*:*")).getResults().getNumFound());
    }
  }

  private static NamedList<Object> clusterStatus(SolrClient client, String collection)
      throws Exception {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("action", "CLUSTERSTATUS");
    params.set("collection", collection);
    return client.request(new GenericSolrRequest(METHOD.GET, "/admin/collections", params));
  }

  private static Object zkConnected(NamedList<Object> response) {
    return response._get(List.of("responseHeader", "zkConnected"), null);
  }

  /** The v2 equivalent of the collection part of CLUSTERSTATUS. */
  private static ListCollectionsResponse listCollectionsDetailed(SolrClient client)
      throws Exception {
    var request = new CollectionsApi.ListCollections();
    request.setDetailed(true);
    request.setCollection(COLLECTION);
    return request.process(client);
  }

  private static Object collectionStatus(NamedList<Object> response) {
    return response._get(List.of("cluster", "collections", COLLECTION), null);
  }
}
