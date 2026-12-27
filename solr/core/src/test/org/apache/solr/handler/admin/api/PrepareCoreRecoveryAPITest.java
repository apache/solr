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

import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.Test;

public class PrepareCoreRecoveryAPITest extends CoreRecoveryApiTestBase {
  @Test
  public void testMissingCore() throws Exception {
    final var client = cluster.getJettySolrRunners().getFirst().getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery("missingCore");
    prepare.setCoreNodeName("core_node1");
    prepare.setState("recovering");
    final var error = expectThrows(RemoteSolrException.class, () -> prepare.process(client));
    assertEquals(404, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("core not found"));
    final String id = "missing-prep-" + random().nextLong();
    prepare.setAsync(id);
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> prepare.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
  }

  @Test
  public void testLeadershipGuardAndReplicaIdentity() throws Exception {
    final String collection = "v2RecoveryLeadership";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var shard = getCollectionState(collection).getSlice("shard1");
    final var leader = shard.getLeader();
    final var follower = shard.getReplicas(r -> !r.getName().equals(leader.getName())).getFirst();
    final var client = cluster.getReplicaJetty(follower).getSolrClient();

    // Without the guard a follower can observe a replica in its own shard.
    final var prepare = new CoresApi.PrepareCoreRecovery(follower.getCoreName());
    prepare.setCoreNodeName(follower.getName());
    prepare.setState("active");
    assertNotNull(prepare.process(client));
    prepare.setOnlyIfLeader(true);
    final var error = expectThrows(RemoteSolrException.class, () -> prepare.process(client));
    assertEquals(409, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("not the leader"));
    final String id = "follower-" + random().nextLong();
    prepare.setAsync(id);
    assertEquals(
        409, expectThrows(RemoteSolrException.class, () -> prepare.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);

    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params(
                "action",
                "PREPRECOVERY",
                "core",
                follower.getCoreName(),
                "coreNodeName",
                follower.getName(),
                "nodeName",
                follower.getNodeName(),
                "state",
                "active",
                "onlyIfLeader",
                "true"));
    final var legacyError = expectThrows(RemoteSolrException.class, () -> legacy.process(client));
    assertEquals(400, legacyError.code());
    assertTrue(
        legacyError.getMessage(), legacyError.getMessage().contains("We are not the leader"));

    // The leader can check the follower's liveness without a caller-supplied node.
    final var leaderClient = cluster.getReplicaJetty(leader).getSolrClient();
    final var observe = new CoresApi.PrepareCoreRecovery(leader.getCoreName());
    observe.setCoreNodeName(follower.getName());
    observe.setOnlyIfLeader(true);
    observe.setCheckLive(true);
    observe.setState("active");
    assertNotNull(observe.process(leaderClient));
    observe.setNodeName(follower.getNodeName());
    assertNotNull(observe.process(leaderClient));
  }

  @Test
  public void testActiveLeaderDoesNotWaitForItselfToRecover() throws Exception {
    final String collection = "v2RecoverySelf";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var leader = getCollectionState(collection).getSlice("shard1").getLeader();
    final var prepare = new CoresApi.PrepareCoreRecovery(leader.getCoreName());
    prepare.setCoreNodeName(leader.getName());
    prepare.setOnlyIfLeader(true);
    prepare.setOnlyIfLeaderActive(true);
    prepare.setState("recovering");
    assertNotNull(prepare.process(cluster.getReplicaJetty(leader).getSolrClient()));
    cluster.waitForActiveCollection(collection, 1, 1);
  }

  @Test
  public void testPrepareRecoveryRequiresValidStateAndReplica() throws Exception {
    final String collection = "v2RecoveryValidation";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final String path = "/cores/" + replica.getCoreName() + "/prep-recovery";
    for (String payload :
        new String[] {
          "{}",
          "{\"coreNodeName\":\"" + replica.getName() + "\"}",
          "{\"coreNodeName\":\"" + replica.getName() + "\",\"state\":\"invalid\"}",
          "{\"coreNodeName\":\" \",\"state\":\"active\"}",
          "{\"coreNodeName\":\"" + replica.getName() + "\",\"state\":\"active\",\"nodeName\":\"\"}"
        }) {
      final var error =
          expectThrows(RemoteSolrException.class, () -> request(path, payload).process(client));
      assertEquals(payload, 400, error.code());
    }
    final String id = "blank-replica-" + random().nextLong();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(" ");
    prepare.setState("active");
    prepare.setAsync(id);
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> prepare.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
  }

  @Test
  public void testPrepareRecoveryRejectsNodeThatDoesNotHostReplica() throws Exception {
    final String collection = "v2RecoveryWrongNode";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var replicaJetty = cluster.getReplicaJetty(replica);
    final String otherLiveNode = getOtherLiveNode(replicaJetty);
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setNodeName(otherLiveNode);
    prepare.setState("active");
    prepare.setCheckLive(true);
    final var error =
        expectThrows(
            RemoteSolrException.class, () -> prepare.process(replicaJetty.getSolrClient()));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("nodeName must identify"));

    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params(
                "action",
                "PREPRECOVERY",
                "core",
                replica.getCoreName(),
                "coreNodeName",
                replica.getName(),
                "nodeName",
                otherLiveNode,
                "state",
                "active",
                "checkLive",
                "true"));
    assertNotNull(legacy.process(replicaJetty.getSolrClient()));
  }

  @Test
  public void testAsyncPreparationReportsWrongNode() throws Exception {
    final String collection = "v2RecoveryAsyncWrongNode";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var jetty = cluster.getReplicaJetty(replica);
    final var client = jetty.getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setNodeName(getOtherLiveNode(jetty));
    prepare.setState("active");
    final String id = "wrong-node-" + random().nextLong();
    prepare.setAsync(id);

    // Replica identity is checked by the worker even when checkLive is omitted.
    assertEquals(id, prepare.process(client).requestId);
    waitForTask(client, id, "nodeName must identify");
  }

  private static String getOtherLiveNode(JettySolrRunner replicaJetty) {
    return cluster.getJettySolrRunners().stream()
        .filter(jetty -> !jetty.getNodeName().equals(replicaJetty.getNodeName()))
        .findFirst()
        .orElseThrow()
        .getNodeName();
  }

  @Test
  public void testPrepareRejectsEmptyAsyncId() throws Exception {
    final String collection = "v2PrepareEmptyAsync";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setState("active");
    prepare.setAsync("");
    assertEmptyAsyncIdRejected(cluster.getReplicaJetty(replica), prepare);
  }

  @Test
  public void testPreparationOnExistingCore() throws Exception {
    final String collection = "v2RecoverySuccess";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setState("active");
    prepare.setOnlyIfLeader(true);
    assertNotNull(prepare.process(client));
    prepare.setNodeName(replica.getNodeName());
    prepare.setCheckLive(true);
    assertNotNull(prepare.process(client));

    final String prepId = "prep-" + random().nextLong();
    prepare.setAsync(prepId);
    assertEquals(prepId, prepare.process(client).requestId);
    waitForTask(client, prepId);

    assertRemovedCommand(
        client,
        replica.getCoreName(),
        "prep-recovery",
        Map.of(
            "coreNodeName",
            replica.getName(),
            "nodeName",
            replica.getNodeName(),
            "state",
            "active"));
  }

  @Test
  public void testV1AsyncPreparation() throws Exception {
    final String collection = "legacyPreparation";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final String legacyPrepId = "legacy-prep-" + random().nextLong();
    final var legacyPrepare =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params(
                "action",
                "PREPRECOVERY",
                "core",
                replica.getCoreName(),
                "coreNodeName",
                replica.getName(),
                "nodeName",
                replica.getNodeName(),
                "state",
                "active",
                "async",
                legacyPrepId));
    legacyPrepare.process(client);
    waitForTask(client, legacyPrepId);
  }

  private static V2Request request(String path, String payload) {
    return new V2Request.Builder(path)
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload(payload)
        .build();
  }
}
