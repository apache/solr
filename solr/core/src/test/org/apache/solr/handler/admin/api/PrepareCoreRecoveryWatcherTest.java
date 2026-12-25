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
  private final ZkStateReader reader = mock(ZkStateReader.class);
  private final PrepareCoreRecoveryRequestBody body = new PrepareCoreRecoveryRequestBody();

  @Before
  public void setupCore() {
    final var descriptor = mock(CoreDescriptor.class);
    final var controller = mock(ZkController.class);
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

  private void observeReplica(Set<String> liveNodes) throws Exception {
    final var collection = mock(DocCollection.class);
    final var slice = mock(Slice.class);
    final var replica = mock(Replica.class);
    when(collection.getSlice("shard1")).thenReturn(slice);
    when(slice.getReplicasMap()).thenReturn(Map.of("replica1", replica));
    when(replica.getNodeName()).thenReturn("actual-node");
    when(replica.getState()).thenReturn(Replica.State.ACTIVE);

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
