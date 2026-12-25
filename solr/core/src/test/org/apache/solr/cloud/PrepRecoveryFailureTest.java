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

import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TestInjection;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A recovery whose PrepRecovery request is rejected, because its target is no longer the leader,
 * must retry against the new leader instead of recovering from the old one.
 */
public class PrepRecoveryFailureTest extends SolrCloudTestCase {
  private static final String COLLECTION = "prep_recovery_failure";
  private static final String SHARD = "shard1";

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
  public void testRecoveryRetriesAgainstNewLeader() throws Exception {
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 3)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 3);
    indexDocs(0, 100);

    Slice slice = getCollectionState(COLLECTION).getSlice(SHARD);
    Replica oldLeader = slice.getLeader();
    Replica recovering = slice.getReplicas(r -> !r.getName().equals(oldLeader.getName())).get(0);
    Replica newLeader =
        slice
            .getReplicas(
                r ->
                    !r.getName().equals(oldLeader.getName())
                        && !r.getName().equals(recovering.getName()))
            .get(0);

    // Make the leader change deterministic, so the recovering replica is never the candidate
    CollectionAdminRequest.addReplicaProperty(
            COLLECTION, SHARD, newLeader.getName(), "preferredLeader", "true")
        .process(cluster.getSolrClient());
    waitForState(
        "preferredLeader property not set",
        COLLECTION,
        c -> c.getReplica(newLeader.getName()).getBool("property.preferredleader", false));

    try (LogListener pausedPrepRecovery =
            LogListener.info(TestInjection.class).substring("inject pause forever");
        LogListener recoveredFromOldLeader =
            LogListener.info(RecoveryStrategy.class)
                .regex(
                    "(PeerSync from|replicate from core) \\[.*"
                        + Pattern.quote(oldLeader.getCoreName())
                        + "[/\\]]");
        LogListener recoverySucceeded =
            LogListener.info(RecoveryStrategy.class)
                .substring("Finished recovery process, successful=[true]")) {

      // Start a recovery on a replica that is already at the current term, and hold it at the
      // PrepRecovery request to the old leader
      TestInjection.prepRecoveryOpPauseForever = "true:100";
      CoreAdminRequest.RequestRecovery requestRecovery = new CoreAdminRequest.RequestRecovery();
      requestRecovery.setCoreName(recovering.getCoreName());
      requestRecovery.process(cluster.getReplicaJetty(recovering).getSolrClient());
      new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor("Recovery never reached PrepRecovery", () -> pausedPrepRecovery.getCount() > 0);

      // Move leadership away while the PrepRecovery request is pending
      CollectionAdminRequest.rebalanceLeaders(COLLECTION).process(cluster.getSolrClient());
      waitForState(
          "Expected the preferred leader to become leader",
          COLLECTION,
          30,
          TimeUnit.SECONDS,
          c -> {
            Replica leader = c.getLeader(SHARD);
            return leader != null
                && leader.getName().equals(newLeader.getName())
                && leader.getState() == Replica.State.ACTIVE;
          });
      indexDocs(100, 200);

      // The old leader now rejects the PrepRecovery request
      TestInjection.prepRecoveryOpPauseForever = null;
      TestInjection.notifyPauseForeverDone();
      new TimeOut(60, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor("Recovery never succeeded", () -> recoverySucceeded.getCount() > 0);
      assertNull(
          "Recovered from a replica that was no longer the leader",
          recoveredFromOldLeader.pollMessage());

      pausedPrepRecovery.clearQueue();
      recoverySucceeded.clearQueue();
    }

    cluster.waitForActiveCollection(COLLECTION, 30, TimeUnit.SECONDS, 1, 3);
    assertEquals(
        200,
        cluster
            .getSolrClient(getCollectionState(COLLECTION).getReplica(recovering.getName()))
            .query(new SolrQuery("*:*"))
            .getResults()
            .getNumFound());
  }

  private void indexDocs(int from, int to) throws Exception {
    UpdateRequest up = new UpdateRequest();
    for (int i = from; i < to; i++) {
      up.add("id", "id-" + i);
    }
    up.commit(cluster.getSolrClient(), COLLECTION);
  }
}
