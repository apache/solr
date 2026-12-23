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

import java.time.Duration;
import java.util.EnumSet;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Exercises the migrated core command routes. */
public class CoreElectionSyncV2IntegrationTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testRequestSyncShardRejectsMissingCore() {
    final var error =
        expectThrows(
            RemoteSolrException.class,
            () -> new CoresApi.RequestSyncShard("missingCore").process(cluster.getSolrClient()));
    assertEquals(404, error.code());
    assertTrue(error.getMessage().contains("not found"));
  }

  @Test
  public void testRequestSyncShardOnExistingCore() throws Exception {
    final String collection = "v2SyncCore";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    cluster.getSolrClient().add(collection, sdoc("id", "sync-doc"));
    cluster.getSolrClient().commit(collection);
    final var leader = getCollectionState(collection).getSlice("shard1").getLeader();
    final var nodeClient = cluster.getReplicaJetty(leader).getSolrClient();
    final String core = leader.getCoreName();
    assertNotNull(new CoresApi.RequestSyncShard(core).process(nodeClient));
    final String id = "sync-" + random().nextLong();
    final var async = new CoresApi.RequestSyncShard(core);
    async.setAsync(id);
    assertEquals(id, async.process(nodeClient).requestId);
    waitForTask(nodeClient, id);
  }

  private static void waitForTask(SolrClient nodeClient, String id) throws Exception {
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Task did not complete: " + id,
            () -> {
              try {
                final var status = new NodeApi.GetCommandStatus(id).process(nodeClient);
                assertNotEquals("failed", status.status);
                return "completed".equals(status.status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
  }

  @Test
  public void testAsyncMissingCoreRejectedBeforeSubmission() throws Exception {
    final String id = "missing-sync-" + random().nextLong();
    final var request = new CoresApi.RequestSyncShard("missingCore");
    final var nodeClient = cluster.getJettySolrRunner(0).getSolrClient();
    request.setAsync(id);
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(nodeClient));
    assertEquals(404, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("not found"));
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(nodeClient).status);
  }

  @Test
  public void testLegacyMissingCoreBehaviorRemains() throws Exception {
    final var v1 =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params("action", "REQUESTSYNCSHARD", "core", "missingCore"));
    final var header =
        (NamedList<?>) v1.process(cluster.getSolrClient()).getResponse().get("responseHeader");
    assertEquals(0, header.get("status"));
    final var oldCommand =
        expectThrows(
            RemoteSolrException.class,
            () ->
                request("/cores/missingCore", "{\"request-sync-shard\":{}}")
                    .process(cluster.getSolrClient()));
    assertEquals(400, oldCommand.code());
  }

  @Test
  public void testRejoinLeaderElectionIsRouted() throws Exception {
    for (String[] example :
        new String[][] {
          {"{}", "collection"},
          {"{\"collection\":\"coll\"}", "coreNodeName"},
          {"{\"collection\":\"coll\",\"coreNodeName\":\"node\"}", "core"}
        }) {
      final var error =
          expectThrows(
              RemoteSolrException.class,
              () ->
                  request("/node/rejoin-leader-election", example[0])
                      .process(cluster.getSolrClient()));
      assertEquals(400, error.code());
      assertTrue(error.getMessage(), error.getMessage().contains(example[1]));
    }
  }

  @Test
  public void testRejoinLeaderElectionWithValidFields() throws Exception {
    final String collection = "v2RejoinElection";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var zkClient = cluster.getZkClient();
    final String electionPath = ZkStateReader.getShardLeadersElectPath(collection, "shard1");
    final var before = zkClient.getChildren(electionPath, null);
    assertEquals(1, before.size());
    final String oldCommandBody =
        "{\"rejoin-leader-election\":{\"collection\":\""
            + collection
            + "\",\"coreNodeName\":\""
            + replica.getName()
            + "\",\"core\":\""
            + replica.getCoreName()
            + "\"}}";
    assertEquals(
        400,
        expectThrows(
                RemoteSolrException.class, () -> request("/node", oldCommandBody).process(client))
            .code());
    assertEquals(before, zkClient.getChildren(electionPath, null));
    final var request = new NodeApi.RejoinLeaderElection();
    request.setCollection(collection);
    request.setCoreNodeName(replica.getName());
    request.setCore(replica.getCoreName());
    request.setCollection("differentCollection");
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals(before, zkClient.getChildren(electionPath, null));
    request.setCollection(collection);
    assertNotNull(request.process(client));
    final var afterSync = zkClient.getChildren(electionPath, null);
    assertEquals(1, afterSync.size());
    assertNotEquals(before, afterSync);

    final String id = "rejoin-" + random().nextLong();
    request.setAsync(id);
    assertEquals(id, request.process(client).requestId);
    waitForTask(client, id);
    final var afterAsync = zkClient.getChildren(electionPath, null);
    assertEquals(1, afterAsync.size());
    assertNotEquals(afterSync, afterAsync);
    cluster.waitForActiveCollection(collection, 1, 1);
  }

  @Test
  public void testRejoinLeaderElectionRejectsPullReplica() throws Exception {
    final String collection = "v2RejoinPull";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1, 0, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var replica =
        getCollectionState(collection)
            .getSlice("shard1")
            .getReplicas(EnumSet.of(Replica.Type.PULL))
            .getFirst();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var zkClient = cluster.getZkClient();
    final String electionPath = ZkStateReader.getShardLeadersElectPath(collection, "shard1");
    final var before = zkClient.getChildren(electionPath, null);
    assertEquals(1, before.size());

    final var request = new NodeApi.RejoinLeaderElection();
    request.setCollection(collection);
    request.setCoreNodeName(replica.getName());
    request.setCore(replica.getCoreName());
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(
        error.getMessage(), error.getMessage().contains("does not participate in elections"));
    assertEquals(before, zkClient.getChildren(electionPath, null));

    final String id = "rejoin-pull-" + random().nextLong();
    request.setAsync(id);
    final var asyncError = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, asyncError.code());
    assertTrue(
        asyncError.getMessage(),
        asyncError.getMessage().contains("does not participate in elections"));
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
    assertEquals(before, zkClient.getChildren(electionPath, null));
  }

  private static V2Request request(String path, String payload) {
    return new V2Request.Builder(path)
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload(payload)
        .build();
  }
}
