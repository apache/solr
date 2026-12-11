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

import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.ReplicasApi;
import org.apache.solr.client.solrj.response.RequestStatusState;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.handler.admin.CollectionsHandler;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/** Exercises {@link MoveReplica} through the generated SolrJ client. */
public class MoveReplicaAPITest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @After
  public void deleteCollections() throws Exception {
    cluster.deleteAllCollections();
  }

  @Test
  public void testMoveReplica() throws Exception {
    final String collection = "v2MoveReplica";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final String targetNode = otherNode(replica);

    final var request = new ReplicasApi.MoveReplica(collection, "shard1", replica.getName());
    request.setTargetNode(targetNode);
    request.setInPlaceMove(false);
    request.setWaitForFinalState(true);
    final var response = request.process(cluster.getSolrClient());

    assertEquals(0, response.responseHeader.status);
    assertNull(response.failure);
    assertNotNull(response.success);
    assertTrue(response.success, response.success.contains(targetNode));
    waitForReplicaOnNode(collection, targetNode);
  }

  @Test
  public void testMoveReplicaAsyncThroughAlias() throws Exception {
    final String collection = "v2MoveReplicaAsync";
    final String alias = "v2MoveReplicaAlias";
    final String asyncId = "v2MoveReplicaAsyncId";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final String targetNode = otherNode(replica);
    CollectionAdminRequest.createAlias(alias, collection).process(cluster.getSolrClient());

    final var request = new ReplicasApi.MoveReplica(alias, "shard1", replica.getName());
    request.setTargetNode(targetNode);
    request.setFollowAliases(true);
    request.setAsync(asyncId);
    final var response = request.process(cluster.getSolrClient());

    assertEquals(asyncId, response.requestId);
    assertEquals(
        RequestStatusState.COMPLETED,
        CollectionAdminRequest.requestStatus(asyncId).waitFor(cluster.getSolrClient(), 120));
    waitForReplicaOnNode(collection, targetNode);
  }

  @Test
  public void testV1MovesReplicaByShardAndSourceNode() throws Exception {
    final String collection = "v1MoveReplicaByShardAndSource";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final String targetNode = otherNode(replica);
    final var request =
        new CollectionAdminRequest.MoveReplica(
            collection, "shard1", replica.getNodeName(), targetNode);
    request.setInPlaceMove(false);
    final var response = request.process(cluster.getSolrClient());

    assertEquals(0, response.getStatus());
    assertNotNull(response.getResponse().get("success"));
    waitForReplicaOnNode(collection, targetNode);
  }

  @Test
  public void testRequiresTargetNode() throws Exception {
    final String collection = "v2MoveReplicaMissingTarget";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final var request = new ReplicasApi.MoveReplica(collection, "shard1", replica.getName());

    final RemoteSolrException exception =
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
    assertEquals(400, exception.code());
    assertTrue(exception.getMessage(), exception.getMessage().contains("targetNode"));
  }

  @Test
  public void testRejectsReplicaFromAnotherShard() throws Exception {
    final String collection = "v2MoveReplicaWrongShard";
    final Replica replica = createCollectionAndGetReplica(collection, 2);
    final var request = new ReplicasApi.MoveReplica(collection, "shard2", replica.getName());
    request.setTargetNode(otherNode(replica));

    final RemoteSolrException exception =
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
    assertEquals(404, exception.code());
    assertTrue(exception.getMessage(), exception.getMessage().contains(replica.getName()));
    assertTrue(exception.getMessage(), exception.getMessage().contains("shard2"));
    waitForReplicaOnNode(collection, replica.getNodeName());
  }

  @Test
  public void testRejectsUnknownShard() throws Exception {
    final String collection = "v2MoveReplicaUnknownShard";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final var request = new ReplicasApi.MoveReplica(collection, "noSuchShard", replica.getName());
    request.setTargetNode(otherNode(replica));

    final RemoteSolrException exception =
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
    assertEquals(404, exception.code());
    assertTrue(exception.getMessage(), exception.getMessage().contains("noSuchShard"));
  }

  @Test
  public void testOverseerWaitOutlastsMoveTimeout() {
    final long defaultWait = CollectionsHandler.DEFAULT_COLLECTION_OP_TIMEOUT;
    assertEquals(defaultWait, MoveReplica.overseerWaitMillis(null));
    assertEquals(defaultWait + 1_000, MoveReplica.overseerWaitMillis(1));
    assertEquals(600_000 + defaultWait, MoveReplica.overseerWaitMillis(600));
  }

  @Test
  public void testV1MovesReplicaByNameWithoutShard() throws Exception {
    final String collection = "v1MoveReplicaByName";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final String targetNode = otherNode(replica);
    final var request =
        new CollectionAdminRequest.MoveReplica(collection, replica.getName(), targetNode);
    request.setInPlaceMove(false);
    final var response = request.process(cluster.getSolrClient());

    assertEquals(0, response.getStatus());
    assertNotNull(response.getResponse().get("success"));
    waitForReplicaOnNode(collection, targetNode);
  }

  @Test
  public void testV1KeepsLegacyErrors() throws Exception {
    final String collection = "v1MoveReplicaErrors";
    final Replica replica = createCollectionAndGetReplica(collection, 1);
    final String targetNode = otherNode(replica);

    assertV1Error(
        "Could not find collection : noSuchCollection",
        new CollectionAdminRequest.MoveReplica("noSuchCollection", replica.getName(), targetNode));
    assertV1Error(
        "Target node: notANode not in live nodes",
        new CollectionAdminRequest.MoveReplica(collection, replica.getName(), "notANode"));
    assertV1Error(
        "Collection: " + collection + " replica: noSuchReplica does not exist",
        new CollectionAdminRequest.MoveReplica(collection, "noSuchReplica", targetNode));
    assertV1Error(
        "Collection: "
            + collection
            + " node: "
            + targetNode
            + " does not have any replica belonging to shard: shard1",
        new CollectionAdminRequest.MoveReplica(collection, "shard1", targetNode, targetNode));
    waitForReplicaOnNode(collection, replica.getNodeName());
  }

  private static void assertV1Error(String expectedMessage, CollectionAdminRequest<?> request) {
    final RemoteSolrException exception =
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
    assertEquals(400, exception.code());
    assertTrue(exception.getMessage(), exception.getMessage().contains(expectedMessage));
  }

  private static Replica createCollectionAndGetReplica(String collection, int shards)
      throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", shards, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, shards, shards);
    return getCollectionState(collection).getSlice("shard1").iterator().next();
  }

  private static String otherNode(Replica replica) {
    return cluster.getJettySolrRunners().stream()
        .map(jetty -> jetty.getNodeName())
        .filter(node -> !node.equals(replica.getNodeName()))
        .findFirst()
        .orElseThrow();
  }

  private static void waitForReplicaOnNode(String collection, String targetNode) {
    waitForState(
        "Expected the only shard1 replica to be active on " + targetNode,
        collection,
        c ->
            c != null
                && c.getSlice("shard1").getReplicas().size() == 1
                && c.getSlice("shard1").getReplicas().stream()
                    .allMatch(
                        r ->
                            r.getNodeName().equals(targetNode)
                                && r.getState() == Replica.State.ACTIVE));
  }
}
