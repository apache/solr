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

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.solr.SolrTestCaseJ4.SuppressSSL;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest.WaitForState;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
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
    final AtomicInteger registrations = new AtomicInteger();
    final CountDownLatch registered = new CountDownLatch(1);
    final AtomicReference<CollectionStateWatcher> watcher = new AtomicReference<>();
    boolean closeAfterRegistration;

    ClosingReader(String address) {
      super(address, 30000, 30000);
    }

    @Override
    public boolean waitForState(
        String collection,
        long wait,
        TimeUnit unit,
        CollectionStatePredicate predicate,
        BooleanSupplier cancelled)
        throws InterruptedException, TimeoutException {
      return super.waitForState(
          collection,
          wait,
          unit,
          (nodes, state) -> {
            boolean matched = predicate.matches(nodes, state);
            if (matched) matches.incrementAndGet();
            else if (state != null) misses.incrementAndGet();
            return matched;
          },
          cancelled);
    }

    @Override
    public void registerCollectionStateWatcher(String name, CollectionStateWatcher watcher) {
      super.registerCollectionStateWatcher(name, watcher);
      registrations.incrementAndGet();
      this.watcher.set(watcher);
      registered.countDown();
      if (closeAfterRegistration) {
        assertTrue(misses.get() > 0);
        assertEquals(0, matches.get());
        assertFalse(getStateWatchers(name).isEmpty());
        close();
      }
    }
  }

  @Test
  public void testCancellationKeepsOneWatcherAndCleansUp() throws Exception {
    String collection = "readerCancellation";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    try (var reader = new ClosingReader(cluster.getZkServer().getZkAddress())) {
      reader.createClusterStateWatchersAndUpdate();
      final var cancelled = new AtomicBoolean();
      final var checks = new AtomicInteger();
      final var checkedAgain = new CountDownLatch(1);
      final var executor =
          ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("reader-cancel"));
      try {
        final var future =
            executor.submit(
                () ->
                    reader.waitForState(
                        collection,
                        30,
                        TimeUnit.SECONDS,
                        (nodes, state) -> false,
                        () -> {
                          if (checks.incrementAndGet() >= 3) checkedAgain.countDown();
                          return cancelled.get();
                        }));
        assertTrue(reader.registered.await(10, TimeUnit.SECONDS));
        assertTrue(
            "the wait must span a cancellation check", checkedAgain.await(5, TimeUnit.SECONDS));
        assertEquals(1, reader.registrations.get());
        cancelled.set(true);
        assertFalse(future.get(5, TimeUnit.SECONDS));
        assertEquals(1, reader.registrations.get());
        assertTrue(reader.getStateWatchers(collection).isEmpty());
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testStateMatchAndTimeoutWithCancellationCheck() throws Exception {
    String collection = "readerMatchAndTimeout";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    try (var reader = new ClosingReader(cluster.getZkServer().getZkAddress())) {
      reader.createClusterStateWatchersAndUpdate();
      final var match = new AtomicBoolean();
      final var checks = new AtomicInteger();
      final var checkedAgain = new CountDownLatch(1);
      final var executor =
          ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("reader-match"));
      try {
        final var future =
            executor.submit(
                () ->
                    reader.waitForState(
                        collection,
                        30,
                        TimeUnit.SECONDS,
                        (nodes, state) -> match.get(),
                        () -> {
                          if (checks.incrementAndGet() >= 3) checkedAgain.countDown();
                          return false;
                        }));
        assertTrue(reader.registered.await(10, TimeUnit.SECONDS));
        assertTrue(checkedAgain.await(5, TimeUnit.SECONDS));
        match.set(true);
        assertTrue(
            reader
                .watcher
                .get()
                .onStateChanged(Set.of(), reader.getClusterState().getCollection(collection)));
        assertTrue(future.get(5, TimeUnit.SECONDS));
        assertEquals(1, reader.registrations.get());
        assertTrue(reader.getStateWatchers(collection).isEmpty());
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      }
      expectThrows(
          TimeoutException.class,
          () ->
              reader.waitForState(
                  collection, 20, TimeUnit.MILLISECONDS, (nodes, state) -> false, () -> false));
      assertEquals(2, reader.registrations.get());
      assertTrue(reader.getStateWatchers(collection).isEmpty());
    }
  }

  @Test
  public void testWatcherExceptionSurvivesCancellationCheck() throws Exception {
    String collection = "readerExceptions";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    try (var reader = new ClosingReader(cluster.getZkServer().getZkAddress())) {
      reader.createClusterStateWatchersAndUpdate();
      final var fail = new AtomicBoolean();
      final var firstFailure = new AtomicBoolean();
      final var checkedAfterFailure = new CountDownLatch(1);
      final var executor =
          ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("reader-error"));
      try {
        final var future =
            executor.submit(
                () ->
                    expectThrows(
                        SolrException.class,
                        () ->
                            reader.waitForState(
                                collection,
                                30,
                                TimeUnit.SECONDS,
                                (nodes, state) -> {
                                  if (fail.get())
                                    throw new SolrException(
                                        SolrException.ErrorCode.SERVER_ERROR, "probe failure");
                                  return false;
                                },
                                () -> {
                                  if (firstFailure.get()) checkedAfterFailure.countDown();
                                  return false;
                                })));
        assertTrue(reader.registered.await(10, TimeUnit.SECONDS));
        fail.set(true);
        final var state = reader.getClusterState().getCollection(collection);
        assertFalse(reader.watcher.get().onStateChanged(Set.of(), state));
        firstFailure.set(true);
        assertTrue(checkedAfterFailure.await(5, TimeUnit.SECONDS));
        assertTrue(reader.watcher.get().onStateChanged(Set.of(), state));
        final var error = future.get(5, TimeUnit.SECONDS);
        assertEquals(500, error.code());
        assertNotNull(error.getCause());
        assertTrue(error.getCause().getMessage().contains("probe failure"));
        assertEquals(1, reader.registrations.get());
        assertTrue(reader.getStateWatchers(collection).isEmpty());
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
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
