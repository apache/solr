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
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for the prepare recovery API's handling of state-watcher results. */
public class PrepareCoreRecoveryAPITest extends SolrTestCase {
  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  @Test
  public void testNodeMismatchDiscoveredByWatcherReturnsBadRequest() throws Exception {
    final var container = mock(CoreContainer.class);
    final var core = mock(SolrCore.class);
    final var descriptor = mock(CoreDescriptor.class);
    final var cloud = mock(CloudDescriptor.class);
    final var controller = mock(ZkController.class);
    final var reader = mock(ZkStateReader.class);
    final var collection = mock(DocCollection.class);
    final var slice = mock(Slice.class);
    final var replica = mock(Replica.class);

    when(container.isZooKeeperAware()).thenReturn(true);
    when(container.getCore("leader")).thenReturn(core);
    when(container.getZkController()).thenReturn(controller);
    when(controller.getZkStateReader()).thenReturn(reader);
    when(core.getCoreDescriptor()).thenReturn(descriptor);
    when(descriptor.getCloudDescriptor()).thenReturn(cloud);
    when(cloud.getCollectionName()).thenReturn("books");
    when(cloud.getShardId()).thenReturn("shard1");
    when(collection.getSlice("shard1")).thenReturn(slice);
    when(slice.getReplicasMap()).thenReturn(Map.of("replica1", replica));
    when(replica.getNodeName()).thenReturn("actual-node");

    // A single exception in the watcher predicate does not release waitForState's latch.
    doAnswer(
            invocation -> {
              CollectionStatePredicate predicate = invocation.getArgument(3);
              try {
                if (predicate.matches(Set.of("actual-node"), collection)) return null;
              } catch (SolrException ignored) {
                throw new TimeoutException("watcher did not release the wait");
              }
              throw new TimeoutException("predicate did not match");
            })
        .when(reader)
        .waitForState(
            eq("books"), anyLong(), eq(TimeUnit.MILLISECONDS), any(CollectionStatePredicate.class));

    final var body = new PrepareCoreRecoveryRequestBody();
    body.coreNodeName = "replica1";
    body.nodeName = "different-node";
    body.state = "active";
    body.checkLive = true;
    final var api = new PrepareCoreRecovery(null, null, container, null);
    final var error =
        expectThrows(SolrException.class, () -> api.prepareCoreRecovery("leader", null, body));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("nodeName must identify"));
  }
}
