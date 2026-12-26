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

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.PrepareCoreRecoveryRequestBody;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.cloud.ZkShardTerms;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.CollectionStatePredicate;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.DocRouter;
import org.apache.solr.common.cloud.PerReplicaStates;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.CoreDescriptor;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler.CoreAdminAsyncTracker;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for the prepare recovery API's handling of state-watcher results. */
public class PrepareCoreRecoveryWatcherTest extends SolrTestCase {
  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  private final CoreContainer container = mock(CoreContainer.class);
  private final SolrCore core = mock(SolrCore.class);
  private final CloudDescriptor cloud = mock(CloudDescriptor.class);
  private final ZkController controller = mock(ZkController.class);
  private final ZkStateReader reader = mock(ZkStateReader.class);
  private final PrepareCoreRecoveryRequestBody body = new PrepareCoreRecoveryRequestBody();

  @Before
  public void setupCore() {
    final var descriptor = mock(CoreDescriptor.class);
    when(container.isZooKeeperAware()).thenReturn(true);
    when(container.getCore("leader")).thenReturn(core);
    when(container.getZkController()).thenReturn(controller);
    when(core.getCoreDescriptor()).thenReturn(descriptor);
    when(descriptor.getCloudDescriptor()).thenReturn(cloud);
    when(cloud.getCollectionName()).thenReturn("books");
    when(cloud.getShardId()).thenReturn("shard1");
    when(controller.getZkStateReader()).thenReturn(reader);
    body.coreNodeName = "replica1";
    body.state = "active";
  }

  private static Replica replica(String id, String node, Replica.State state) {
    return new Replica(
        id,
        node,
        "books",
        "shard1",
        id.equals("receiver") ? "leader" : "peer",
        state,
        Replica.Type.NRT,
        Map.of(Replica.ReplicaStateProps.BASE_URL, "http://" + node + "/solr"));
  }

  private static DocCollection withActivePeer(Replica.State receiverState) {
    final var peer = replica("replica1", "actual-node", Replica.State.ACTIVE);
    final var replicas =
        receiverState == null
            ? Map.of(peer.getName(), peer)
            : Map.of(
                peer.getName(),
                peer,
                "receiver",
                replica("receiver", "receiving-node", receiverState));
    final var collection = mock(DocCollection.class);
    when(collection.getSlice("shard1"))
        .thenReturn(new Slice("shard1", replicas, Map.of(), "books"));
    return collection;
  }

  private static PerReplicaStates prs(
      int version, Replica.State peerState, Replica.State receiverState) {
    final var states = new ArrayList<String>();
    if (peerState != null) {
      states.add(new PerReplicaStates.State("replica1", peerState, false, version).asString);
    }
    if (receiverState != null) {
      states.add(new PerReplicaStates.State("receiver", receiverState, false, version).asString);
    }
    return new PerReplicaStates("/collections/books/state.json", version, states);
  }

  private static DocCollection prsCollection(PerReplicaStates states) {
    final var peer = replica("replica1", "actual-node", Replica.State.DOWN);
    final var receiver = replica("receiver", "receiving-node", Replica.State.DOWN);
    final var slice =
        new Slice(
            "shard1",
            Map.of(peer.getName(), peer, receiver.getName(), receiver),
            Map.of(),
            "books");
    return DocCollection.create(
        "books",
        Map.of("shard1", slice),
        Map.of(DocCollection.CollectionStateProps.PER_REPLICA_STATE, true),
        DocRouter.DEFAULT,
        1,
        Instant.EPOCH,
        () -> states);
  }

  @Test
  public void testPrsChangesDuringReadinessDecision() throws Exception {
    final var initial = prs(1, Replica.State.RECOVERING, Replica.State.DOWN);
    final var middle = prs(2, Replica.State.ACTIVE, Replica.State.DOWN);
    final var end = prs(3, Replica.State.ACTIVE, Replica.State.ACTIVE);
    final var joint = prs(4, Replica.State.RECOVERING, Replica.State.ACTIVE);
    final var collection = prsCollection(initial);
    final var armed = new AtomicBoolean();
    final var fired = new AtomicBoolean();
    final var terms = mock(ZkShardTerms.class);
    when(controller.getShardTerms("books", "shard1"))
        .thenAnswer(
            invocation -> {
              if (armed.compareAndSet(true, false)) {
                assertSame(initial, collection.getPerReplicaStates());
                collection.setPerReplicaStates(middle);
                assertEquals(Replica.State.ACTIVE, collection.getReplica("replica1").getState());
                assertEquals(Replica.State.DOWN, collection.getReplica("receiver").getState());
                collection.setPerReplicaStates(end);
                fired.set(true);
              }
              return terms;
            });
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    body.state = "recovering";
    body.onlyIfLeaderActive = true;
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              final var live = Set.of("actual-node", "receiving-node");
              assertFalse(predicate.matches(live, collection));
              armed.set(true);
              assertFalse(
                  "Mixed PRS snapshots must not match", predicate.matches(live, collection));
              assertTrue("The PRS change must occur during the callback", fired.get());
              assertSame(end, collection.getPerReplicaStates());
              assertFalse(predicate.matches(live, collection));
              collection.setPerReplicaStates(joint);
              assertTrue("A joint snapshot must match", predicate.matches(live, collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(
        new PrepareCoreRecovery(null, null, container, null)
            .prepareCoreRecovery("leader", null, body));
    assertTrue("The callback must complete", fired.get());
  }

  @Test
  public void testMissingPrsEntriesAndLocalRecovery() throws Exception {
    final var collection = prsCollection(prs(1, null, Replica.State.ACTIVE));
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    body.onlyIfLeaderActive = true;
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              final var live = Set.of("actual-node", "receiving-node");
              assertFalse("Missing peer state is DOWN", predicate.matches(live, collection));
              collection.setPerReplicaStates(prs(2, Replica.State.ACTIVE, null));
              assertFalse("Missing receiver state is DOWN", predicate.matches(live, collection));
              collection.setPerReplicaStates(prs(3, Replica.State.ACTIVE, Replica.State.ACTIVE));
              when(cloud.getLastPublished()).thenReturn(Replica.State.RECOVERING);
              assertFalse("Local recovery is ongoing", predicate.matches(live, collection));
              when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
              assertTrue(predicate.matches(live, collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(
        new PrepareCoreRecovery(null, null, container, null)
            .prepareCoreRecovery("leader", null, body));
  }

  @Test
  public void testPrsMissingPeerIsDown() throws Exception {
    final var collection = prsCollection(prs(1, null, Replica.State.ACTIVE));
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    body.state = "down";
    body.onlyIfLeaderActive = true;
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertTrue(predicate.matches(Set.of("actual-node", "receiving-node"), collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(
        new PrepareCoreRecovery(null, null, container, null)
            .prepareCoreRecovery("leader", null, body));
  }

  @Test
  public void testPrsFlagDisabledAndSameReceiver() throws Exception {
    final var collection = prsCollection(prs(1, Replica.State.ACTIVE, null));
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertTrue(predicate.matches(Set.of("actual-node"), collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    final var api = new PrepareCoreRecovery(null, null, container, null);
    assertNotNull(api.prepareCoreRecovery("leader", null, body));

    body.onlyIfLeaderActive = true;
    when(cloud.getCoreNodeName()).thenReturn("replica1");
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
  }

  private void observeReplica(Set<String> liveNodes) throws Exception {
    final var collection = withActivePeer(Replica.State.DOWN);
    // A single exception in the watcher predicate does not release waitForState's latch.
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              try {
                if (predicate.matches(liveNodes, collection)) return null;
              } catch (SolrException ignored) {
                throw new TimeoutException("watcher did not release the wait");
              }
              throw new TimeoutException("predicate did not match");
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
  }

  @Test
  public void testWaitForReceivingReplicaToBecomeActive() throws Exception {
    final var absent = withActivePeer(null);
    final var down = withActivePeer(Replica.State.DOWN);
    final var active = withActivePeer(Replica.State.ACTIVE);
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);

    // Without the flag, the active peer alone satisfies the request.
    final var api = new PrepareCoreRecovery(null, null, container, null);
    final var live = Set.of("actual-node", "receiving-node");
    observeReplica(live);
    assertNotNull(api.prepareCoreRecovery("leader", null, body));

    body.onlyIfLeaderActive = true;
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertFalse("Receiver is still down", predicate.matches(live, down));
              assertFalse("Receiver is absent", predicate.matches(live, absent));
              when(cloud.getLastPublished()).thenReturn(Replica.State.RECOVERING);
              assertFalse("Local recovery is ongoing", predicate.matches(live, active));
              when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
              assertTrue(predicate.matches(live, active));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));

    assertNotNull(api.prepareCoreRecovery("leader", null, body));
  }

  @Test
  public void testV1OnlyIfLeaderActiveKeepsLocalCheck() throws Exception {
    observeReplica(Set.of("actual-node"));
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    final var params =
        new ModifiableSolrParams()
            .set("core", "leader")
            .set("coreNodeName", "replica1")
            .set("nodeName", "actual-node")
            .set("state", "active")
            .set("onlyIfLeaderActive", true);
    final var api = new PrepareCoreRecovery(null, null, container, null);
    assertNotNull(api.prepareFromV1(params));
  }

  @Test
  public void testNodeMismatchDiscoveredByWatcherReturnsBadRequest() throws Exception {
    observeReplica(Set.of("actual-node"));
    body.nodeName = "different-node";
    final var error = prepareFailure();
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("nodeName must identify"));
  }

  @Test
  public void testLeadershipLostDuringWait() throws Exception {
    observeReplica(Set.of("actual-node"));
    body.onlyIfLeader = true;
    when(cloud.isLeader()).thenReturn(true, true, false);
    assertEquals(409, prepareFailure().code());
  }

  @Test
  public void testCoreRemovedDuringWait() throws Exception {
    observeReplica(Set.of("actual-node"));
    when(container.getCore("leader")).thenReturn(core, core, null);
    assertEquals(404, prepareFailure().code());
  }

  @Test
  public void testCheckLiveFalseUsesReplicaNode() throws Exception {
    observeReplica(Set.of("other-node"));
    body.checkLive = false;
    final var api = new PrepareCoreRecovery(null, null, container, null);
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
  }

  @Test
  public void testReaderCloseWithoutMatchReturnsUnavailable() throws Exception {
    closeReaderWithoutMatch();
    final var error = prepareFailure();
    assertEquals(503, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("State reader closed"));
  }

  @Test
  public void testReaderCloseWithoutMatchFailsAsyncTask() throws Exception {
    closeReaderWithoutMatch();
    assertAsyncFailure("State reader closed");
  }

  private void closeReaderWithoutMatch() throws Exception {
    final var collection = mock(DocCollection.class);
    // The replica is absent. ZkStateReader.close() releases the latch without a matching callback.
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertFalse(predicate.matches(Set.of(), collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
  }

  @Test
  public void testLeadershipLostBeforeAsyncExecution() throws Exception {
    body.onlyIfLeader = true;
    when(cloud.isLeader()).thenReturn(true, false);
    assertAsyncFailure("not the leader");
  }

  private void assertAsyncFailure(String message) throws Exception {
    final var tracker = new CoreAdminAsyncTracker();
    try {
      final var api = new PrepareCoreRecovery(null, null, container, tracker);
      assertEquals("queued", api.prepareCoreRecovery("leader", "queued", body).requestId);
    } finally {
      tracker.shutdown();
    }
    final var task = tracker.getAsyncRequestForStatus("queued");
    assertEquals("failed", task.getStatus());
    assertTrue(task.getRspObject(), task.getRspObject().contains(message));
  }

  private SolrException prepareFailure() {
    final var api = new PrepareCoreRecovery(null, null, container, null);
    return expectThrows(SolrException.class, () -> api.prepareCoreRecovery("leader", null, body));
  }
}
