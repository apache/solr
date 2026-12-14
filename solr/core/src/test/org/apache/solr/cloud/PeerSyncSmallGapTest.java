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

package org.apache.solr.cloud;

import java.util.ArrayList;
import java.util.List;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.core.SolrCore;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.SolrMetricTestUtils;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A replica that misses a few updates (fewer than 20% of {@code numRecordsToKeep}) must recover
 * with PeerSync and not with a full index copy, also when the leader's update log window holds no
 * COMMIT record.
 */
public class PeerSyncSmallGapTest extends SolrCloudTestCase {

  private static final String CONFIG = "config";
  // default of UpdateLog.numRecordsToKeep
  private static final int NUM_RECORDS_TO_KEEP = 100;
  private static final int GAP = 10;

  private String collection;

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("metricsEnabled", "true");
    System.setProperty("solr.directoryFactory", "solr.StandardDirectoryFactory");
    configureCluster(2)
        .addConfig(
            CONFIG, TEST_PATH().resolve("configsets").resolve("cloud-minimal").resolve("conf"))
        .configure();
  }

  @After
  public void deleteCollection() throws Exception {
    if (collection != null) {
      CollectionAdminRequest.deleteCollection(collection).process(cluster.getSolrClient());
    }
  }

  @Test
  public void testSmallGapRecoversWithPeerSync() throws Exception {
    // the last updates in the leader's update log are all adds: no COMMIT record
    JettySolrRunner replicaNode = createCollectionAndIndex("smallGap", false);
    String indexDir = indexDir(replicaNode);
    recoverWithGap(replicaNode);
    assertRecoveredWithPeerSync(replicaNode, indexDir);
  }

  @Test
  public void testSmallGapWithCommitInWindowRecoversWithPeerSync() throws Exception {
    // a COMMIT record shortens the version list of the leader, which makes PeerSync succeed
    JettySolrRunner replicaNode = createCollectionAndIndex("smallGapCommit", true);
    String indexDir = indexDir(replicaNode);
    recoverWithGap(replicaNode);
    assertRecoveredWithPeerSync(replicaNode, indexDir);
  }

  private JettySolrRunner createCollectionAndIndex(String name, boolean commitBeforeStop)
      throws Exception {
    collection = name;
    CollectionAdminRequest.createCollection(collection, CONFIG, 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);

    int numDocs = 3 * NUM_RECORDS_TO_KEEP;
    for (int i = 0; i < numDocs; i += 50) {
      addDocs(i, 50);
    }
    if (commitBeforeStop) {
      cluster.getSolrClient().commit(collection);
    }

    DocCollection docCollection = getCollectionState(collection);
    Replica leader = docCollection.getSlice("shard1").getLeader();
    Replica replica =
        docCollection.getSlice("shard1").getReplicas().stream()
            .filter(r -> !r.getName().equals(leader.getName()))
            .findFirst()
            .orElseThrow();
    for (JettySolrRunner jetty : cluster.getJettySolrRunners()) {
      if (jetty.getNodeName().equals(replica.getNodeName())) {
        return jetty;
      }
    }
    throw new IllegalStateException("No node for " + replica);
  }

  private void addDocs(int firstId, int count) throws Exception {
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = firstId; i < firstId + count; i++) {
      docs.add(sdoc("id", String.valueOf(i)));
    }
    new UpdateRequest().add(docs).process(cluster.getSolrClient(), collection);
  }

  private void recoverWithGap(JettySolrRunner replicaNode) throws Exception {
    replicaNode.stop();
    cluster.waitForJettyToStop(replicaNode);
    addDocs(10_000, GAP);
    replicaNode.start();
    cluster.waitForActiveCollection(collection, 1, 2);
  }

  private String coreName(JettySolrRunner node) {
    return node.getCoreContainer().getAllCoreNames().stream()
        .filter(n -> n.contains(collection))
        .findFirst()
        .orElseThrow();
  }

  private String indexDir(JettySolrRunner node) throws Exception {
    try (SolrCore core = node.getCoreContainer().getCore(coreName(node))) {
      return core.getIndexDir();
    }
  }

  private void assertRecoveredWithPeerSync(JettySolrRunner replicaNode, String indexDirBefore)
      throws Exception {
    // a full index copy replaces the index directory
    assertEquals("recovery fell back to a full index copy", indexDirBefore, indexDir(replicaNode));
    try (SolrCore core = replicaNode.getCoreContainer().getCore(coreName(replicaNode))) {
      var labels =
          SolrMetricTestUtils.newCloudLabelsBuilder(core).label("category", "REPLICATION").build();
      var syncTime =
          SolrMetricTestUtils.getHistogramDatapoint(
              core, "solr_core_sync_with_leader_time_milliseconds", labels);
      assertNotNull("recovery did not start PeerSync with the leader", syncTime);
      assertTrue(syncTime.hasCount());
      assertNull(
          "PeerSync with the leader failed, recovery fell back to a full index copy",
          SolrMetricTestUtils.getCounterDatapoint(
              core, "solr_core_sync_with_leader_sync_errors", labels));
    }
  }
}
