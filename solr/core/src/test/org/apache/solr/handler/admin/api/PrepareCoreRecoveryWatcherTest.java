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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.apache.solr.request.SolrQueryRequest;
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
  private final PrepareCoreRecovery api = new PrepareCoreRecovery(null, null, container, null);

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

  private static DocCollection withActivePeer() {
    final var peer =
        new Replica(
            "replica1",
            "actual-node",
            "books",
            "shard1",
            "peer",
            Replica.State.ACTIVE,
            Replica.Type.NRT,
            Map.of(Replica.ReplicaStateProps.BASE_URL, "http://actual-node/solr"));
    final var collection = mock(DocCollection.class);
    when(collection.getSlice("shard1"))
        .thenReturn(new Slice("shard1", Map.of(peer.getName(), peer), Map.of(), "books"));
    return collection;
  }

  private static Replica replica(String name, String node, Replica.State state) {
    return new Replica(
        name,
        node,
        "books",
        "shard1",
        name,
        state,
        Replica.Type.NRT,
        Map.of(Replica.ReplicaStateProps.BASE_URL, "http://" + node + "/solr"));
  }

  private static DocCollection withReceiver(Replica.State state) {
    final var peer = replica("replica1", "actual-node", Replica.State.ACTIVE);
    final var receiver = replica("receiver", "receiving-node", state);
    final var collection = mock(DocCollection.class);
    when(collection.getSlice("shard1"))
        .thenReturn(
            new Slice("shard1", Map.of("replica1", peer, "receiver", receiver), Map.of(), "books"));
    return collection;
  }

  private static PerReplicaStates prs(int version, Replica.State peer, Replica.State receiver) {
    final var states = new ArrayList<String>();
    if (peer != null)
      states.add(new PerReplicaStates.State("replica1", peer, false, version).asString);
    if (receiver != null)
      states.add(new PerReplicaStates.State("receiver", receiver, false, version).asString);
    return new PerReplicaStates("/collections/books/state.json", version, states);
  }

  private static DocCollection prsCollection(PerReplicaStates states) {
    final var peer = replica("replica1", "actual-node", Replica.State.DOWN);
    final var receiver = replica("receiver", "receiving-node", Replica.State.DOWN);
    final var slice =
        new Slice("shard1", Map.of("replica1", peer, "receiver", receiver), Map.of(), "books");
    return DocCollection.create(
        "books",
        Map.of("shard1", slice),
        Map.of(DocCollection.CollectionStateProps.PER_REPLICA_STATE, true),
        DocRouter.DEFAULT,
        1,
        Instant.EPOCH,
        () -> states);
  }

  private SolrQueryRequest v1Request() {
    final var req = mock(SolrQueryRequest.class);
    final var params =
        new ModifiableSolrParams()
            .set("core", "leader")
            .set("coreNodeName", "replica1")
            .set("nodeName", "actual-node")
            .set("state", body.state);
    if (body.onlyIfLeaderActive != null) params.set("onlyIfLeaderActive", body.onlyIfLeaderActive);
    when(req.getParams()).thenReturn(params);
    return req;
  }

  private void observeReplica(Set<String> liveNodes) throws Exception {
    final var collection = withActivePeer();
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
  public void testOnlyIfLeaderActiveRequiresLocalAndVisibleState() throws Exception {
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    final var live = Set.of("actual-node");
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              when(cloud.getLastPublished()).thenReturn(Replica.State.RECOVERING);
              assertFalse(predicate.matches(live, withReceiver(Replica.State.ACTIVE)));
              when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
              assertFalse(predicate.matches(live, withActivePeer()));
              assertFalse(predicate.matches(live, withReceiver(Replica.State.DOWN)));
              assertTrue(predicate.matches(live, withReceiver(Replica.State.ACTIVE)));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));

    body.onlyIfLeaderActive = true;
    assertNotNull(api.prepareCoreRecovery("leader", null, body));

    PrepareCoreRecovery.invokeWithV1Params(container, v1Request());
  }

  @Test
  public void testPrsReadinessUsesOneSnapshotForBothApis() throws Exception {
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    body.state = "recovering";
    body.onlyIfLeaderActive = true;
    final var terms = mock(ZkShardTerms.class);
    final var initial = prs(1, Replica.State.RECOVERING, Replica.State.DOWN);
    final var changed = prs(2, Replica.State.ACTIVE, Replica.State.ACTIVE);
    final var ready = prs(3, Replica.State.RECOVERING, Replica.State.ACTIVE);
    final var collection = prsCollection(initial);
    final var armed = new AtomicBoolean();
    when(controller.getShardTerms("books", "shard1"))
        .thenAnswer(
            invocation -> {
              if (armed.compareAndSet(true, false)) collection.setPerReplicaStates(changed);
              return terms;
            });
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              final var live = Set.of("actual-node", "receiving-node");
              collection.setPerReplicaStates(prs(0, null, Replica.State.ACTIVE));
              assertFalse(predicate.matches(live, collection));
              collection.setPerReplicaStates(prs(1, Replica.State.RECOVERING, null));
              assertFalse(predicate.matches(live, collection));
              collection.setPerReplicaStates(initial);
              armed.set(true);
              assertFalse(
                  "A mixed PRS snapshot must not match", predicate.matches(live, collection));
              assertFalse("The snapshot must change during the predicate", armed.get());
              collection.setPerReplicaStates(ready);
              assertTrue(predicate.matches(live, collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
    PrepareCoreRecovery.invokeWithV1Params(container, v1Request());
  }

  @Test
  public void testMissingPrsPeerStateIsDownForBothApis() throws Exception {
    when(cloud.getCoreNodeName()).thenReturn("receiver");
    when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
    body.state = "down";
    body.onlyIfLeaderActive = true;
    final var collection = prsCollection(prs(1, null, Replica.State.ACTIVE));
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertTrue(predicate.matches(Set.of("actual-node"), collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
    PrepareCoreRecovery.invokeWithV1Params(container, v1Request());
  }

  @Test
  public void testWaitReleasedWithoutMatchFailsForBothApis() throws Exception {
    final var collection = withActivePeer();
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertFalse(predicate.matches(Set.of("actual-node"), collection));
              // A closing reader can release the wait without the predicate matching.
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));

    body.state = "down";
    assertEquals(503, prepareFailure().code());

    final var req = mock(SolrQueryRequest.class);
    when(req.getParams())
        .thenReturn(
            new ModifiableSolrParams()
                .set("core", "leader")
                .set("coreNodeName", "replica1")
                .set("nodeName", "actual-node")
                .set("state", "down"));
    final var error =
        expectThrows(
            SolrException.class, () -> PrepareCoreRecovery.invokeWithV1Params(container, req));
    assertEquals(503, error.code());
  }

  @Test
  public void testShutdownEndsWaitWithoutAnotherStateCallback() throws Exception {
    when(controller.getLeaderConflictResolveWait()).thenReturn(30000);
    for (boolean v1 : new boolean[] {false, true}) {
      final var shutdown = new AtomicBoolean();
      final var entered = new CountDownLatch(1);
      when(container.isShutDown()).thenAnswer(invocation -> shutdown.get());
      doAnswer(
              invocation -> {
                long wait = invocation.getArgument(1);
                assertTrue("Wait must be bounded", wait <= 1000);
                entered.countDown();
                Thread.sleep(wait);
                throw new TimeoutException("no state callback");
              })
          .when(reader)
          .waitForState(
              eq("books"),
              anyLong(),
              eq(TimeUnit.MILLISECONDS),
              any(CollectionStatePredicate.class));
      final var executor = Executors.newSingleThreadExecutor();
      try {
        final var future =
            executor.submit(
                () -> {
                  if (v1) {
                    return expectThrows(
                        SolrException.class,
                        () -> PrepareCoreRecovery.invokeWithV1Params(container, v1Request()));
                  }
                  return prepareFailure();
                });
        assertTrue("wait did not start", entered.await(5, TimeUnit.SECONDS));
        shutdown.set(true);
        assertEquals(503, future.get(5, TimeUnit.SECONDS).code());
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testShutdownCallbackFailsBothApis() throws Exception {
    final var shutdown = new AtomicBoolean();
    when(container.isShutDown()).thenAnswer(invocation -> shutdown.get());
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              shutdown.set(true);
              assertTrue(predicate.matches(Set.of(), null));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertEquals(503, prepareFailure().code());
    shutdown.set(false);
    assertEquals(
        503,
        expectThrows(
                SolrException.class,
                () -> PrepareCoreRecovery.invokeWithV1Params(container, v1Request()))
            .code());
  }

  @Test
  public void testPollingKeepsOverallTimeout() throws Exception {
    when(controller.getLeaderConflictResolveWait()).thenReturn(100);
    doAnswer(
            invocation -> {
              Thread.sleep((long) invocation.getArgument(1));
              throw new TimeoutException("no state callback");
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertEquals(500, prepareFailure().code());
  }

  @Test
  public void testPollingContinuesAfterAnInterval() throws Exception {
    when(controller.getLeaderConflictResolveWait()).thenReturn(30000);
    final var attempts = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (attempts.getAndIncrement() == 0) throw new TimeoutException("interval ended");
              CollectionStatePredicate predicate = invocation.getArgument(3);
              assertTrue(predicate.matches(Set.of("actual-node"), withActivePeer()));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
    assertEquals(2, attempts.get());
  }

  @Test
  public void testLeadershipLostDuringWait() throws Exception {
    observeReplica(Set.of("actual-node"));
    body.onlyIfLeader = true;
    when(cloud.isLeader()).thenReturn(true, false);
    assertEquals(409, prepareFailure().code());
  }

  @Test
  public void testCoreRemovedDuringWait() throws Exception {
    observeReplica(Set.of("actual-node"));
    when(container.getCore("leader")).thenReturn(core).thenReturn(null);
    assertEquals(404, prepareFailure().code());
  }

  @Test
  public void testCheckLiveFalseUsesReplicaNode() throws Exception {
    observeReplica(Set.of("other-node"));
    body.checkLive = false;
    assertNotNull(api.prepareCoreRecovery("leader", null, body));
  }

  @Test
  public void testLeadershipLostBeforeAsyncExecution() throws Exception {
    body.onlyIfLeader = true;
    when(cloud.isLeader()).thenReturn(true, false);
    final var tracker = new CoreAdminAsyncTracker();
    try {
      final var asyncApi = new PrepareCoreRecovery(null, null, container, tracker);
      assertEquals("queued", asyncApi.prepareCoreRecovery("leader", "queued", body).requestId);
    } finally {
      tracker.shutdown();
    }
    final var task = tracker.getAsyncRequestForStatus("queued");
    assertEquals("failed", task.getStatus());
    assertTrue(task.getRspObject(), task.getRspObject().contains("not the leader"));
  }

  private SolrException prepareFailure() {
    return expectThrows(SolrException.class, () -> api.prepareCoreRecovery("leader", null, body));
  }
}
