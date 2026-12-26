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
import org.apache.solr.client.solrj.request.ShardsApi;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for the v2 {@link RequestSyncShard} API. */
public class RequestSyncShardAPITest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @After
  public void deleteCollections() throws Exception {
    cluster.deleteAllCollections();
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
  public void testRequestSyncShardRepairsFollower() throws Exception {
    assertSyncRepairsGap(
        "v2SyncCore",
        (leader, nodeClient) ->
            assertNotNull(new CoresApi.RequestSyncShard(leader.getCoreName()).process(nodeClient)));
  }

  @Test
  public void testAsyncRequestSyncShardRepairsFollower() throws Exception {
    final String asyncId = "sync-" + random().nextLong();
    assertSyncRepairsGap(
        "v2AsyncSyncCore",
        (leader, nodeClient) -> {
          final var request = new CoresApi.RequestSyncShard(leader.getCoreName());
          request.setAsync(asyncId);
          assertEquals(asyncId, request.process(nodeClient).requestId);
          waitForTask(nodeClient, asyncId);
        });
  }

  /** Collection-level shard sync reaches this API through the v1 REQUESTSYNCSHARD action. */
  @Test
  public void testCollectionSyncShardRepairsFollower() throws Exception {
    final String collection = "collectionSyncShard";
    assertSyncRepairsGap(
        collection,
        (leader, nodeClient) ->
            assertNotNull(
                new ShardsApi.SyncShard(collection, "shard1").process(cluster.getSolrClient())));
  }

  private interface SyncTrigger {
    void sync(Replica leader, SolrClient leaderNodeClient) throws Exception;
  }

  private static void assertSyncRepairsGap(String collection, SyncTrigger trigger)
      throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var slice = getCollectionState(collection).getSlice("shard1");
    final var leader = slice.getLeader();
    final var follower = slice.getReplicas(r -> !r.isLeader()).getFirst();
    final var nodeClient = cluster.getReplicaJetty(leader).getSolrClient();

    // PeerSync needs overlapping version histories. Skip the follower only for the last add.
    cluster.getSolrClient().add(collection, sdoc("id", "shared"));
    cluster.getSolrClient().commit(collection);
    assertTrue(hasLocalDocument(follower, "shared"));
    final var update = new UpdateRequest();
    update.add(sdoc("id", "missing"));
    update.setParam("test.distrib.skip.servers", follower.getCoreUrl());
    update.process(nodeClient, leader.getCoreName());
    assertTrue(hasLocalDocument(leader, "missing"));
    assertFalse(hasLocalDocument(follower, "missing"));

    trigger.sync(leader, nodeClient);
    new TimeOut(Duration.ofSeconds(30), TimeSource.NANO_TIME)
        .waitFor(
            "Sync did not restore the missing document on " + follower.getCoreName(),
            () -> hasLocalDocument(follower, "missing"));
  }

  private static boolean hasLocalDocument(Replica replica, String id) {
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    try {
      return client.getById(replica.getCoreName(), id, params("distrib", "false")) != null;
    } catch (Exception e) {
      throw new AssertionError(e);
    }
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

  private static Replica createPullReplica(String collection) throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1, 0, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    return getCollectionState(collection)
        .getSlice("shard1")
        .getReplicas(EnumSet.of(Replica.Type.PULL))
        .getFirst();
  }

  @Test
  public void testRequestSyncShardRejectsFollower() throws Exception {
    final String collection = "v2SyncFollower";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var follower =
        getCollectionState(collection)
            .getSlice("shard1")
            .getReplicas(r -> !r.isLeader())
            .getFirst();
    final var client = cluster.getReplicaJetty(follower).getSolrClient();
    final var request = new CoresApi.RequestSyncShard(follower.getCoreName());
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(409, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("is not the leader"));

    final String id = "sync-follower-" + random().nextLong();
    request.setAsync(id);
    assertEquals(
        409, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
  }

  @Test
  public void testRequestSyncShardRejectsPullReplica() throws Exception {
    final var replica = createPullReplica("v2SyncPull");
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var request = new CoresApi.RequestSyncShard(replica.getCoreName());
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("has no update log"));
  }

  @Test
  public void testAsyncRequestSyncShardRejectsPullReplica() throws Exception {
    final var replica = createPullReplica("v2AsyncSyncPull");
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var request = new CoresApi.RequestSyncShard(replica.getCoreName());
    final String id = "sync-pull-" + random().nextLong();
    request.setAsync(id);
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("has no update log"));
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
  }

  private static V2Request request(String path, String payload) {
    return new V2Request.Builder(path)
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload(payload)
        .build();
  }
}
