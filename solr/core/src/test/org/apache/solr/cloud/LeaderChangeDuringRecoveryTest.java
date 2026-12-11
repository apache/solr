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

import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TestInjection;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A replica that is already recovering at the current term must not have its recovery cancelled and
 * restarted when a new leader is elected.
 */
public class LeaderChangeDuringRecoveryTest extends SolrCloudTestCase {
  private static final String COLLECTION = "leader_change_during_recovery";
  private static final String SHARD = "shard1";
  private static final int NUM_DOCS = 100;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(3).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @After
  public void cleanup() throws Exception {
    // Releases any paused PrepRecovery requests
    TestInjection.reset();
    if (cluster.getSolrClient().getClusterState().getCollectionOrNull(COLLECTION) != null) {
      CollectionAdminRequest.deleteCollection(COLLECTION).process(cluster.getSolrClient());
    }
  }

  @Test
  public void testLeaderChangeDoesNotRestartRecovery() throws Exception {
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 3)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 3);
    UpdateRequest up = new UpdateRequest();
    for (int i = 0; i < NUM_DOCS; i++) {
      up.add("id", "id-" + i);
    }
    up.commit(cluster.getSolrClient(), COLLECTION);

    Slice slice = getCollectionState(COLLECTION).getSlice(SHARD);
    Replica oldLeader = slice.getLeader();
    Replica recovering = slice.getReplicas(r -> !r.getName().equals(oldLeader.getName())).get(0);
    CoreContainer oldLeaderCc = cluster.getReplicaJetty(oldLeader).getCoreContainer();
    ZkShardTerms shardTerms = oldLeaderCc.getZkController().getShardTerms(COLLECTION, SHARD);

    try (LogListener pausedPrepRecovery =
            LogListener.info(TestInjection.class).substring("inject pause forever");
        LogListener stoppedRecovery =
            LogListener.warn(RecoveryStrategy.class)
                .substring("coreNodeName=[" + recovering.getName() + "]")) {

      // Put the replica behind the leader's term, so that it recovers. Hold that recovery at the
      // PrepRecovery request to the old leader.
      TestInjection.prepRecoveryOpPauseForever = "true:100";
      shardTerms.ensureTermsIsHigher(oldLeader.getName(), Set.of(recovering.getName()));
      TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
      timeOut.waitFor(
          "Recovery never reached PrepRecovery", () -> pausedPrepRecovery.getCount() > 0);
      timeOut.waitFor(
          "Replica never marked as recovering in shard terms",
          () -> {
            shardTerms.refreshTerms();
            return shardTerms.isRecovering(recovering.getName());
          });
      // Starting the recovery may have closed an earlier, finished recovery
      stoppedRecovery.clearQueue();

      // Elect a new leader while the replica is still recovering
      oldLeaderCc
          .getZkController()
          .giveupLeadership(oldLeaderCc.getCoreDescriptor(oldLeader.getCoreName()));
      waitForState(
          "Expected a new leader",
          COLLECTION,
          30,
          TimeUnit.SECONDS,
          c -> {
            Replica leader = c.getLeader(SHARD);
            return leader != null
                && !leader.getName().equals(oldLeader.getName())
                && !leader.getName().equals(recovering.getName())
                && leader.getState() == Replica.State.ACTIVE;
          });
      JettySolrRunner newLeaderJetty =
          cluster.getReplicaJetty(getCollectionState(COLLECTION).getLeader(SHARD));

      // Recovery requests are sent asynchronously after the new leader registers
      TimeOut quietPeriod = new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME);
      while (!quietPeriod.hasTimedOut()) {
        String stopped = stoppedRecovery.pollMessage();
        if (stopped != null) {
          fail(
              "The new leader ("
                  + newLeaderJetty.getNodeName()
                  + ") cancelled the in-progress recovery of "
                  + recovering.getName()
                  + ": "
                  + stopped);
        }
        Thread.sleep(100);
      }
      pausedPrepRecovery.clearQueue();
    }

    // Once released, the original recovery completes
    TestInjection.notifyPauseForeverDone();
    TestInjection.prepRecoveryOpPauseForever = null;
    cluster.waitForActiveCollection(COLLECTION, 60, TimeUnit.SECONDS, 1, 3);
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "Replica never finished recovering in shard terms",
        () -> {
          shardTerms.refreshTerms();
          return shardTerms.canBecomeLeader(recovering.getName());
        });
    assertEquals(
        NUM_DOCS,
        cluster
            .getSolrClient(getCollectionState(COLLECTION).getReplica(recovering.getName()))
            .query(new SolrQuery("*:*"))
            .getResults()
            .getNumFound());
  }
}
