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

import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.assertRejectedSyncAndAsync;
import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.assertRemovedCommand;
import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.waitForTask;

import java.time.Duration;
import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for the v2 {@link PrepareCoreRecovery} API and its v1 PREPRECOVERY action. */
public class PrepareCoreRecoveryAPITest extends SolrCloudTestCase {
  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testMissingCore() throws Exception {
    final var client = cluster.getJettySolrRunners().getFirst().getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery("missingCore");
    prepare.setCoreNodeName("core_node1");
    prepare.setState("recovering");
    assertRejectedSyncAndAsync(client, prepare, prepare::setAsync, 404, "not found");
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
    assertRejectedSyncAndAsync(client, prepare, prepare::setAsync, 409, "not the leader");

    final var legacy =
        v1Prepare(
            "core",
            follower.getCoreName(),
            "coreNodeName",
            follower.getName(),
            "nodeName",
            follower.getNodeName(),
            "state",
            "active",
            "onlyIfLeader",
            "true");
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
  }

  @Test
  public void testActiveLeaderDoesNotWaitForItselfToRecover() throws Exception {
    final String collection = "v2RecoverySelf";
    final var leader = createLeader(collection);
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
    final var replica = createLeader(collection);
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final String path = "/cores/" + replica.getCoreName() + "/prep-recovery";
    for (String payload :
        new String[] {
          "{}",
          "{\"coreNodeName\":\"" + replica.getName() + "\"}",
          "{\"coreNodeName\":\"" + replica.getName() + "\",\"state\":\"invalid\"}"
        }) {
      final var error =
          expectThrows(RemoteSolrException.class, () -> request(path, payload).process(client));
      assertEquals(payload, 400, error.code());
    }
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(" ");
    prepare.setState("active");
    assertRejectedSyncAndAsync(
        client, prepare, prepare::setAsync, 400, "coreNodeName must not be blank");
  }

  /** v1 checks liveness of the caller-supplied node, even one that does not host the replica. */
  @Test
  public void testV1ChecksLivenessOfCallerNode() throws Exception {
    final String collection = "v2RecoveryWrongNode";
    final var replica = createLeader(collection);
    final var replicaJetty = cluster.getReplicaJetty(replica);
    final String otherLiveNode = getOtherLiveNode(replicaJetty);
    final var legacy =
        v1Prepare(
            "core",
            replica.getCoreName(),
            "coreNodeName",
            replica.getName(),
            "nodeName",
            otherLiveNode,
            "state",
            "active",
            "checkLive",
            "true");
    assertNotNull(legacy.process(replicaJetty.getSolrClient()));
  }

  @Test
  public void testV1MissingNodeNameSyncAndAsync() throws Exception {
    final var replica = createLeader("legacyMissingNode");
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var sync =
        v1Prepare(
            "core", replica.getCoreName(), "coreNodeName", replica.getName(), "state", "active");
    final var error = expectThrows(RemoteSolrException.class, () -> sync.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("nodeName must not be blank"));
    final var blank =
        v1Prepare(
            "core",
            replica.getCoreName(),
            "coreNodeName",
            replica.getName(),
            "nodeName",
            " ",
            "state",
            "active");
    assertEquals(400, expectThrows(RemoteSolrException.class, () -> blank.process(client)).code());

    final String id = "missing-node-" + random().nextLong();
    final var async =
        v1Prepare(
            "core",
            replica.getCoreName(),
            "coreNodeName",
            replica.getName(),
            "state",
            "active",
            "async",
            id);
    async.process(client);
    new TimeOut(Duration.ofSeconds(30), TimeSource.NANO_TIME)
        .waitFor(
            "Async request did not fail",
            () -> {
              try {
                final var status = new NodeApi.GetCommandStatus(id).process(client);
                if ("completed".equals(status.status)) fail("Missing nodeName was accepted");
                if (!"failed".equals(status.status)) return false;
                assertNotNull(status.response);
                assertTrue(
                    status.response.toString(),
                    status.response.toString().contains("nodeName must not be blank"));
                return true;
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
  }

  private static String getOtherLiveNode(JettySolrRunner replicaJetty) {
    return cluster.getJettySolrRunners().stream()
        .filter(jetty -> !jetty.getNodeName().equals(replicaJetty.getNodeName()))
        .findFirst()
        .orElseThrow()
        .getNodeName();
  }

  @Test
  public void testPreparationOnExistingCore() throws Exception {
    final String collection = "v2RecoverySuccess";
    final var replica = createLeader(collection);
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setState("active");
    prepare.setOnlyIfLeader(true);
    assertNotNull(prepare.process(client));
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
    final var replica = createLeader(collection);
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final String legacyPrepId = "legacy-prep-" + random().nextLong();
    final var legacyPrepare =
        v1Prepare(
            "core",
            replica.getCoreName(),
            "coreNodeName",
            replica.getName(),
            "nodeName",
            replica.getNodeName(),
            "state",
            "active",
            "async",
            legacyPrepId);
    legacyPrepare.process(client);
    waitForTask(client, legacyPrepId);
  }

  private static V2Request request(String path, String payload) {
    return new V2Request.Builder(path)
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload(payload)
        .build();
  }

  private static Replica createLeader(String collection) throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    return getCollectionState(collection).getSlice("shard1").getLeader();
  }

  private static GenericSolrRequest v1Prepare(String... params) {
    final var all = new String[params.length + 2];
    all[0] = "action";
    all[1] = "PREPRECOVERY";
    System.arraycopy(params, 0, all, 2, params.length);
    return new GenericSolrRequest(
        SolrRequest.METHOD.GET, "/admin/cores", SolrRequest.SolrRequestType.ADMIN, params(all));
  }
}
