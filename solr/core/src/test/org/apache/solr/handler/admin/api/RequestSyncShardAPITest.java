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
import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.waitForTask;

import java.time.Duration;
import java.util.EnumSet;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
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
  public void testRequestSyncShardRejectsMissingCore() throws Exception {
    final var request = new CoresApi.RequestSyncShard("missingCore");
    assertRejectedSyncAndAsync(
        cluster.getJettySolrRunner(0).getSolrClient(),
        request,
        request::setAsync,
        404,
        "not found");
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
                new V2Request.Builder("/cores/missingCore")
                    .withMethod(SolrRequest.METHOD.POST)
                    .withPayload("{\"request-sync-shard\":{}}")
                    .build()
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
    assertRejectedSyncAndAsync(
        cluster.getReplicaJetty(follower).getSolrClient(),
        request,
        request::setAsync,
        409,
        "is not the leader");
  }

  @Test
  public void testRequestSyncShardRejectsPullReplica() throws Exception {
    final var replica = createPullReplica("v2SyncPull");
    final var request = new CoresApi.RequestSyncShard(replica.getCoreName());
    assertRejectedSyncAndAsync(
        cluster.getReplicaJetty(replica).getSolrClient(),
        request,
        request::setAsync,
        400,
        "has no update log");
  }
}
