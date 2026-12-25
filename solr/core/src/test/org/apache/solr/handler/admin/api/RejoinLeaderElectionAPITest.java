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

import static org.apache.solr.common.cloud.ZkStateReader.COLLECTION_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.CORE_NAME_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.CORE_NODE_NAME_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.REJOIN_AT_HEAD_PROP;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.CoreDescriptor;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/** Tests for the v2 {@link RejoinLeaderElection} API. */
public class RejoinLeaderElectionAPITest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @After
  public void deleteCollections() throws Exception {
    cluster.deleteAllCollections();
  }

  @Test
  public void testRejoinAtHead() throws Exception {
    assumeWorkingMockito();
    assertEquals(Boolean.TRUE, captureRejoinParams(true).getBool(REJOIN_AT_HEAD_PROP));
    assertEquals(Boolean.FALSE, captureRejoinParams(false).getBool(REJOIN_AT_HEAD_PROP));

    // Leave the parameter absent so ZkController applies its default of false.
    final var defaults = captureRejoinParams(null);
    assertNull(defaults.get(REJOIN_AT_HEAD_PROP));
    // The collection and replica name come from the core.
    assertEquals("collection", defaults.get(COLLECTION_PROP));
    assertEquals("core_node1", defaults.get(CORE_NODE_NAME_PROP));
    assertEquals("core", defaults.get(CORE_NAME_PROP));
  }

  @Test
  public void testRejectsCoreNotInElection() throws Exception {
    assumeWorkingMockito();
    final var container = mockContainer();
    final var controller = container.getZkController();
    when(controller.isInShardLeaderElection("collection", "core_node1")).thenReturn(false);
    final var api = new RejoinLeaderElection(null, null, container, null);
    final var error =
        expectThrows(SolrException.class, () -> api.rejoinLeaderElection("core", null, null));
    assertEquals(409, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("not registered"));
    verify(controller, never()).rejoinShardLeaderElection(any());

    when(controller.isInShardLeaderElection("collection", "core_node1")).thenReturn(true);
    when(container.isLoaded("core")).thenReturn(false);
    assertEquals(
        409,
        expectThrows(SolrException.class, () -> api.rejoinLeaderElection("core", null, null))
            .code());
    verify(controller, never()).rejoinShardLeaderElection(any());
  }

  private static CoreContainer mockContainer() {
    final var container = mock(CoreContainer.class);
    final var controller = mock(ZkController.class);
    final var descriptor = mock(CoreDescriptor.class);
    final var cloud = mock(CloudDescriptor.class);
    when(container.isZooKeeperAware()).thenReturn(true);
    when(container.getZkController()).thenReturn(controller);
    when(container.getCoreDescriptor("core")).thenReturn(descriptor);
    when(container.isLoaded("core")).thenReturn(true);
    when(descriptor.getCloudDescriptor()).thenReturn(cloud);
    when(cloud.getCollectionName()).thenReturn("collection");
    when(cloud.getCoreNodeName()).thenReturn("core_node1");
    when(cloud.getReplicaType()).thenReturn(Replica.Type.NRT);
    when(controller.isInShardLeaderElection("collection", "core_node1")).thenReturn(true);
    return container;
  }

  private static SolrParams captureRejoinParams(Boolean rejoinAtHead) throws Exception {
    final var container = mockContainer();
    final var controller = container.getZkController();

    new RejoinLeaderElection(null, null, container, null)
        .rejoinLeaderElection("core", rejoinAtHead, null);
    final var params = ArgumentCaptor.forClass(SolrParams.class);
    verify(controller).rejoinShardLeaderElection(params.capture());
    return params.getValue();
  }

  @Test
  public void testRejoinLeaderElection() throws Exception {
    final String collection = "v2RejoinElection";
    final var replica = createLeader(collection);
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var before = electionNodes(collection);
    assertEquals(1, before.size());

    final var oldCommandBody =
        "{\"rejoin-leader-election\":{\"collection\":\""
            + collection
            + "\",\"coreNodeName\":\""
            + replica.getName()
            + "\",\"core\":\""
            + replica.getCoreName()
            + "\"}}";
    final var oldCommand =
        new V2Request.Builder("/node")
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(oldCommandBody)
            .build();
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> oldCommand.process(client)).code());
    assertEquals(before, electionNodes(collection));

    assertRejoinRejected(client, new CoresApi.RejoinLeaderElection("missingCore"), 404);
    assertEquals(before, electionNodes(collection));

    final var request = new CoresApi.RejoinLeaderElection(replica.getCoreName());
    assertNotNull(request.process(client));
    final var afterSync = electionNodes(collection);
    assertEquals(1, afterSync.size());
    assertNotEquals(before, afterSync);

    final String id = "rejoin-" + random().nextLong();
    request.setRejoinAtHead(true);
    request.setAsync(id);
    assertEquals(id, request.process(client).requestId);
    waitForTask(client, id);
    final var afterAsync = electionNodes(collection);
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
    final var before = electionNodes(collection);
    assertEquals(1, before.size());

    final var request = new CoresApi.RejoinLeaderElection(replica.getCoreName());
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(
        error.getMessage(), error.getMessage().contains("does not participate in elections"));
    assertRejoinRejected(client, request, 400);
    assertEquals(before, electionNodes(collection));
  }

  private static Replica createLeader(String collection) throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    return getCollectionState(collection).getSlice("shard1").getLeader();
  }

  private static List<String> electionNodes(String collection) throws Exception {
    return cluster
        .getZkClient()
        .getChildren(ZkStateReader.getShardLeadersElectPath(collection, "shard1"), null);
  }

  /** Asserts the request fails both synchronously and asynchronously, leaving no task behind. */
  private static void assertRejoinRejected(
      SolrClient client, CoresApi.RejoinLeaderElection request, int status) throws Exception {
    assertEquals(
        status, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    final String id = "invalid-rejoin-" + random().nextLong();
    request.setAsync(id);
    assertEquals(
        status, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);
    request.setAsync(null);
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
}
