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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.Diagnostics;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.TimeOut;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * ADDREPLICA to a shard with no leader leaves the new core in {@code ZkController.register},
 * waiting for a leader, long after the client request times out. A DELETEREPLICA for that replica
 * must not run until the core create ends, and must then remove the core.
 */
public class DeleteReplicaDuringLeaderlessAddReplicaTest extends SolrCloudTestCase {

  private static final int SOCKET_TIMEOUT_MS = 15_000;
  // production default; the test solr.xml uses 10s, which lets the new replica take over
  private static final int LEADER_VOTE_WAIT_MS = 180_000;
  private static final int STATE_TIMEOUT_SEC = 6 * SOCKET_TIMEOUT_MS / 1000;
  private static final int COMPLETION_TIMEOUT_SEC = 3 * SOCKET_TIMEOUT_MS / 1000;

  private static ExecutorService executor;

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("socketTimeout", String.valueOf(SOCKET_TIMEOUT_MS));
    System.setProperty("leaderVoteWait", String.valueOf(LEADER_VOTE_WAIT_MS));
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
    executor = ExecutorUtil.newMDCAwareCachedThreadPool("collectionApi");
  }

  @AfterClass
  public static void shutdownExecutor() {
    ExecutorUtil.shutdownAndAwaitTermination(executor);
  }

  @Test
  public void testDeleteReplicaWhileAddReplicaWaitsForLeader() throws Exception {
    String collection = getSaferTestName();
    JettySolrRunner nodeA = cluster.getJettySolrRunner(0);
    JettySolrRunner nodeB = cluster.getJettySolrRunner(1);

    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .setCreateNodeSet(nodeA.getNodeName())
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);

    // raises the leader's shard term, so a new replica can't take over leadership
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    cluster.getSolrClient().add(collection, doc);
    cluster.getSolrClient().commit(collection);

    cluster.stopJettySolrRunner(nodeA);
    cluster.waitForJettyToStop(nodeA);

    // sync requests, which time out on the client after socketTimeout
    executor.submit(
        () ->
            CollectionAdminRequest.addReplicaToShard(collection, "shard1")
                .setNode(nodeB.getNodeName())
                .process(cluster.getSolrClient()));
    waitForState(
        "Replica never added on node B",
        collection,
        STATE_TIMEOUT_SEC,
        TimeUnit.SECONDS,
        c -> c != null && c.getReplicasOnNode(nodeB.getNodeName()).size() == 1);
    Replica added =
        getCollectionState(collection).getReplicasOnNode(nodeB.getNodeName()).getFirst();

    executor.submit(
        () ->
            CollectionAdminRequest.deleteReplica(collection, "shard1", added.getName())
                .process(cluster.getSolrClient()));
    expectThrows(
        TimeoutException.class,
        "DELETEREPLICA removed the replica while its core create was still running",
        () ->
            new TimeOut(STATE_TIMEOUT_SEC, TimeUnit.SECONDS, TimeSource.NANO_TIME)
                .waitFor(
                    "Replica still present",
                    () -> getCollectionState(collection).getReplica(added.getName()) == null));

    cluster.startJettySolrRunner(nodeA);
    cluster.waitForActiveCollection(collection, 1, 1);
    waitForState(
        "Replica never removed by DELETEREPLICA",
        collection,
        STATE_TIMEOUT_SEC,
        TimeUnit.SECONDS,
        c -> c != null && c.getReplica(added.getName()) == null);

    try {
      new TimeOut(COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "Core " + added.getCoreName() + " still listed on node B",
              () -> !coreListed(nodeB, added.getCoreName()));
    } catch (TimeoutException e) {
      Diagnostics.logThreadDumps("Core create hung, thread dump:");
      fail(
          "Core "
              + added.getCoreName()
              + " still listed by CoreAdmin STATUS on node B after "
              + COMPLETION_TIMEOUT_SEC
              + "s");
    }
  }

  private static boolean coreListed(JettySolrRunner node, String coreName) {
    try {
      return CoreAdminRequest.getStatus(null, node.getSolrClient())
          .getCoreStatus()
          .containsKey(coreName);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
