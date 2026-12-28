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

package org.apache.solr.common.cloud;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.solr.SolrTestCaseJ4.SuppressSSL;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest.WaitForState;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks PREPRECOVERY when its real state reader is closed during a wait. */
@SuppressSSL
public class PrepareRecoveryReaderCloseTest extends SolrCloudTestCase {
  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  private static final class ClosingReader extends ZkStateReader {
    final AtomicInteger matches = new AtomicInteger();
    final AtomicInteger misses = new AtomicInteger();
    boolean closeAfterRegistration;

    ClosingReader(String address) {
      super(address, 30000, 30000);
    }

    @Override
    public void waitForState(
        String collection, long wait, TimeUnit unit, CollectionStatePredicate predicate)
        throws InterruptedException, TimeoutException {
      super.waitForState(
          collection,
          wait,
          unit,
          (nodes, state) -> {
            boolean matched = predicate.matches(nodes, state);
            if (matched) matches.incrementAndGet();
            else if (state != null) misses.incrementAndGet();
            return matched;
          });
    }

    @Override
    public void registerCollectionStateWatcher(String name, CollectionStateWatcher watcher) {
      super.registerCollectionStateWatcher(name, watcher);
      if (closeAfterRegistration) {
        assertTrue(misses.get() > 0);
        assertEquals(0, matches.get());
        assertFalse(getStateWatchers(name).isEmpty());
        close();
      }
    }
  }

  @Test
  public void testReaderClosedBeforeStateMatch() throws Exception {
    assumeWorkingMockito();
    String collection = "readerClose";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    Slice slice = getCollectionState(collection).getSlice("shard1");
    Replica leader = slice.getLeader();
    Replica peer = slice.getReplicas(r -> !r.getName().equals(leader.getName())).getFirst();
    assertEquals(Replica.State.ACTIVE, peer.getState());

    exercise(collection, leader, peer, Replica.State.ACTIVE, false);
    exercise(collection, leader, peer, Replica.State.RECOVERING, true);
    exercise(collection, leader, peer, Replica.State.DOWN, true);
  }

  private static void exercise(
      String collection, Replica leader, Replica peer, Replica.State state, boolean closeReader)
      throws Exception {
    var receiver = cluster.getReplicaJetty(leader).getCoreContainer();
    try (var reader = new ClosingReader(cluster.getZkServer().getZkAddress())) {
      reader.createClusterStateWatchersAndUpdate();
      reader.closeAfterRegistration = closeReader;
      var container = mock(CoreContainer.class);
      var controller = mock(ZkController.class);
      when(container.getZkController()).thenReturn(controller);
      when(container.getCore(leader.getCoreName()))
          .thenAnswer(ignored -> receiver.getCore(leader.getCoreName()));
      when(controller.getZkStateReader()).thenReturn(reader);
      when(controller.getLeaderConflictResolveWait()).thenReturn(15000);
      when(controller.getShardTerms(collection, "shard1"))
          .thenReturn(receiver.getZkController().getShardTerms(collection, "shard1"));
      var command = new WaitForState();
      command.setCoreName(leader.getCoreName());
      command.setCoreNodeName(peer.getName());
      command.setNodeName(peer.getNodeName());
      command.setState(state);
      var handler = new CoreAdminHandler(container);
      try (var request = new SolrQueryRequestBase(null, command.getParams())) {
        var response = new SolrQueryResponse();
        if (closeReader) {
          var error =
              expectThrows(SolrException.class, () -> handler.handleRequestBody(request, response));
          assertEquals(503, error.code());
          assertTrue(reader.isClosed());
          assertEquals(0, reader.matches.get());
          assertTrue(reader.misses.get() > 0);
        } else {
          handler.handleRequestBody(request, response);
          assertNull(response.getException());
          assertTrue(reader.matches.get() > 0);
        }
        assertTrue(reader.getStateWatchers(collection).isEmpty());
      } finally {
        handler.shutdown();
        handler.close();
      }
    }
  }
}
