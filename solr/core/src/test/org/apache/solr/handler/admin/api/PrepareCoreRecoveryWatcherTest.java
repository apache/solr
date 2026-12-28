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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.PrepareCoreRecoveryRequestBody;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.CollectionStatePredicate;
import org.apache.solr.common.cloud.DocCollection;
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
  public void testOnlyIfLeaderActiveUsesLocalState() throws Exception {
    final var collection = withActivePeer();
    final var live = Set.of("actual-node");
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              when(cloud.getLastPublished()).thenReturn(Replica.State.RECOVERING);
              assertFalse(predicate.matches(live, collection));
              // The receiver is absent from the shard, but has locally published ACTIVE.
              when(cloud.getLastPublished()).thenReturn(Replica.State.ACTIVE);
              assertTrue(predicate.matches(live, collection));
              return null;
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));

    body.onlyIfLeaderActive = true;
    assertNotNull(api.prepareCoreRecovery("leader", null, body));

    final var req = mock(SolrQueryRequest.class);
    when(req.getParams())
        .thenReturn(
            new ModifiableSolrParams()
                .set("core", "leader")
                .set("coreNodeName", "replica1")
                .set("nodeName", "actual-node")
                .set("state", "active")
                .set("onlyIfLeaderActive", true));
    PrepareCoreRecovery.invokeWithV1Params(container, req);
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
