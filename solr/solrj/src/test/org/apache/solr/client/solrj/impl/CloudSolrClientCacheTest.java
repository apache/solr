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

package org.apache.solr.client.solrj.impl;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.jetty.LBJettySolrClient;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.Utils;
import org.apache.solr.util.LogListener;
import org.junit.BeforeClass;

public class CloudSolrClientCacheTest extends SolrTestCaseJ4 {

  @BeforeClass
  public static void beforeClass() {
    assumeWorkingMockito();
  }

  public void testCaching() throws Exception {
    String collName = "gettingstarted";
    Set<String> livenodes = new HashSet<>();
    Map<String, ClusterState.CollectionRef> refs = new HashMap<>();
    Map<String, DocCollection> colls = new HashMap<>();

    class Ref extends ClusterState.CollectionRef {
      private String c;

      public Ref(String c) {
        super(null);
        this.c = c;
      }

      @Override
      public boolean isLazilyLoaded() {
        return true;
      }

      @Override
      public DocCollection get() {
        gets.incrementAndGet();
        return colls.get(c);
      }
    }
    Map<String, Function<?, ?>> responses = new HashMap<>();
    NamedList<Object> okResponse = new NamedList<>();
    okResponse.add("responseHeader", new NamedList<>(Map.of("status", 0)));

    LBJettySolrClient mockLbclient = getMockLbHttpSolrClient(responses);
    AtomicInteger lbhttpRequestCount = new AtomicInteger();
    try (ClusterStateProvider clusterStateProvider = getStateProvider(livenodes, refs);
        CloudSolrClient cloudClient =
            new RandomizingCloudSolrClientBuilder(clusterStateProvider) {
              @Override
              protected LBSolrClient createOrGetLbClient(HttpSolrClient myClient) {
                return mockLbclient;
              }
            }.build()) {
      livenodes.addAll(Set.of("192.168.1.108:7574_solr", "192.168.1.108:8983_solr"));
      byte[] coll1StateBytes = COLL1_STATE.getBytes(UTF_8);
      @SuppressWarnings("unchecked")
      Map<String, Object> stateMap =
          (Map<String, Object>) Utils.fromJSON(coll1StateBytes, 0, coll1StateBytes.length);
      ClusterState cs =
          ClusterState.createFromCollectionMap(1, stateMap, Set.of(), Instant.now(), null);
      refs.put(collName, new Ref(collName));
      colls.put(collName, cs.getCollectionOrNull(collName));
      responses.put(
          "request",
          o -> {
            int i = lbhttpRequestCount.incrementAndGet();
            if (i == 1) {
              return new ConnectException("TEST");
            }
            if (i == 2) {
              return new SocketException("TEST");
            }
            if (i == 3) {
              return new ConnectException("TEST");
            }
            return okResponse;
          });
      UpdateRequest update = new UpdateRequest().add("id", "123", "desc", "Something 0");

      cloudClient.request(update, collName);
      // The initial fetch, plus at most one async refresh per comm error (3). Rapid retries may
      // share an in-progress refresh, so the exact count is timing dependent.
      int fetchCount = refs.get(collName).getCount();
      assertTrue("Expected 1 to 4 fetches, got " + fetchCount, fetchCount >= 1 && fetchCount <= 4);
    }
  }

  public void testMissingCollectionIsCheckedOncePerRequest() throws Exception {
    String collection = "gettingstarted";
    Map<String, ClusterState.CollectionRef> refs = new HashMap<>();
    try (ClusterStateProvider provider = spy(getStateProvider(Set.of(), refs));
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      SolrException error =
          expectThrows(
              SolrException.class, () -> client.request(new DummyRequest(collection), collection));
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, error.code());
      verify(provider, times(1)).getState(collection);

      refs.put(collection, new ClusterState.CollectionRef(loadCollection(collection, 1)));
      assertNotNull(client.request(new DummyRequest(collection), collection));
      verify(provider, times(2)).getState(collection);
    }
  }

  public void testBodyWriterFailureDoesNotTriggerCloudRetry() throws Exception {
    String collection = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collection, new ClusterState.CollectionRef(loadCollection(collection, 1)));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      RequestBodyWriteException failure =
          new RequestBodyWriteException("writer failed", new ConnectException("writer failure"));
      client.enqueue(
          (req, cols) -> {
            throw failure;
          });
      assertSame(
          failure,
          expectThrows(
              RequestBodyWriteException.class,
              () -> client.request(new DummyUpdateRequest(collection), collection)));
      assertEquals(1, client.getStateVersionHistory().size());
    }
  }

  public void testServer503WithBodyWriterFailureDoesNotTriggerCloudRetry() throws Exception {
    String collection = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collection, new ClusterState.CollectionRef(loadCollection(collection, 1)));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      RemoteSolrException serverFailure =
          new RemoteSolrException("localhost", 503, "server rejected streamed update", null);
      serverFailure.addSuppressed(
          new RequestBodyWriteException("failed after request prefix", new IOException("writer")));
      client.enqueue(
          (req, cols) -> {
            throw serverFailure;
          });

      assertSame(
          serverFailure,
          expectThrows(
              RemoteSolrException.class,
              () -> client.request(new DummyUpdateRequest(collection), collection)));
      assertEquals(
          "A body failure must stop the otherwise retryable 503",
          1,
          client.getStateVersionHistory().size());
    }
  }

  public void testServer503WithoutBodyFailureKeepsCloudRetry() throws Exception {
    String collection = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collection, new ClusterState.CollectionRef(loadCollection(collection, 1)));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      client.enqueue(
          (req, cols) -> {
            throw new RemoteSolrException("localhost", 503, "no body reached the server", null);
          });
      client.enqueue((req, cols) -> new NamedList<>());

      assertNotNull(client.request(new DummyUpdateRequest(collection), collection));
      assertEquals(
          "A clean 503 keeps its existing retry path", 2, client.getStateVersionHistory().size());
    }
  }

  public void testBodyWriterFailureOnLaterRouteDoesNotTriggerCloudRetry() throws Exception {
    String collection = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collection, new ClusterState.CollectionRef(loadCollection(collection, 1)));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      NamedList<Throwable> errors = new NamedList<>();
      errors.add("first", new ConnectException("first route"));
      RemoteSolrException secondRouteFailure =
          new RemoteSolrException("localhost", 503, "second route rejected streamed update", null);
      secondRouteFailure.addSuppressed(
          new RequestBodyWriteException("writer failed", new IOException("writer")));
      errors.add("second", secondRouteFailure);
      CloudSolrClient.RouteException failure =
          new CloudSolrClient.RouteException(
              SolrException.ErrorCode.SERVER_ERROR, errors, Map.of());
      client.enqueue(
          (req, cols) -> {
            throw failure;
          });
      assertSame(
          failure,
          expectThrows(
              CloudSolrClient.RouteException.class,
              () -> client.request(new DummyUpdateRequest(collection), collection)));
      assertEquals(1, client.getStateVersionHistory().size());
    }
  }

  public void testStaleStateRetrySkipsStateVersionBeforeWait() throws Exception {
    String collName = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    AtomicInteger refGets = new AtomicInteger();
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collName, new TestCollectionRef(currentDoc::get, refGets, null, null, -1));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 3)) {
      client.enqueue(
          (req, cols) -> {
            throw new SolrException(SolrException.ErrorCode.INVALID_STATE, "stale");
          });
      client.enqueue((req, cols) -> null);

      DummyRequest request = new DummyRequest(collName);
      NamedList<Object> resp = client.request(request, collName);
      assertNotNull(resp);

      List<String> history = client.getStateVersionHistory();
      assertEquals(2, history.size());
      assertTrue(history.get(0).startsWith(collName + ":"));
      assertNull("Second attempt should skip _stateVer_", history.get(1));
      assertTrue("Expected refresh to be triggered", refGets.get() >= 1);
    }
  }

  public void testStaleStateVersionsParsedAsLong() throws Exception {
    String collName = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    AtomicInteger refGets = new AtomicInteger();
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collName, new TestCollectionRef(currentDoc::get, refGets, null, null, -1));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 3)) {
      // a JSON response parser reads the stale state versions as Longs
      NamedList<Object> staleResponse = new NamedList<>();
      staleResponse.add("responseHeader", new NamedList<>(Map.of("status", 0)));
      staleResponse.add(CloudSolrClient.STATE_VERSION, Map.of(collName, 2L));
      client.enqueue((req, cols) -> staleResponse);

      NamedList<Object> resp = client.request(new DummyRequest(collName), collName);
      assertNull(resp.get(CloudSolrClient.STATE_VERSION));
    }
  }

  public void testDirectUpdatesToLeadersSkipStateVersionBeforeWait() throws Exception {
    String collName = "gettingstarted";
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));
    AtomicInteger refGets = new AtomicInteger();
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collName, new TestCollectionRef(currentDoc::get, refGets, null, null, -1));
    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client =
            new RecordingCloudSolrClient(provider, true, true, true, 3)) {
      client.enqueue(
          (req, cols) -> {
            throw new SolrException(SolrException.ErrorCode.INVALID_STATE, "stale");
          });
      client.enqueue((req, cols) -> null);

      DummyUpdateRequest request = new DummyUpdateRequest(collName);
      NamedList<Object> resp = client.request(request, collName);
      assertNotNull(resp);

      List<String> history = client.getStateVersionHistory();
      assertEquals(2, history.size());
      assertTrue(history.get(0).startsWith(collName + ":"));
      assertNull(history.get(1));
      assertTrue(refGets.get() >= 1);
    }
  }

  public void testStaleStateRetryWaitsAfterSkipFailure() throws Exception {
    String collName = "gettingstarted";
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));

    // Track when refresh is triggered to ensure the async refresh mechanism is used
    AtomicInteger refGets = new AtomicInteger();
    TestCollectionRef ref = new TestCollectionRef(currentDoc::get, refGets, null, null, -1);
    Map<String, ClusterState.CollectionRef> refs = Map.of(collName, ref);
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));

    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      // First attempt: returns stale error, triggers skipStateVersion retry
      client.enqueue(
          (req, cols) -> {
            throw new SolrException(SolrException.ErrorCode.INVALID_STATE, "stale-first");
          });
      // Second attempt (skipStateVersion retry): also returns stale error
      client.enqueue(
          (req, cols) -> {
            throw new SolrException(SolrException.ErrorCode.INVALID_STATE, "stale-second");
          });
      // Third attempt (after waiting for refresh): succeeds
      client.enqueue((req, cols) -> null);

      DummyRequest request = new DummyRequest(collName);
      NamedList<Object> resp = client.request(request, collName);
      assertNotNull(resp);

      // Verify the retry sequence:
      // 1. First attempt with state version
      // 2. skipStateVersion retry without state version
      // 3. Final retry with refreshed state version
      List<String> history = client.getStateVersionHistory();
      assertEquals("Should have 3 attempts", 3, history.size());
      assertTrue(
          "First attempt should have state param", history.get(0).startsWith(collName + ":"));
      assertNull("skipStateVersion attempt should NOT have state param", history.get(1));
      assertTrue(
          "Final attempt should have state param after refresh",
          history.get(2).startsWith(collName + ":"));

      // Verify refresh was triggered (at least initial load + refresh after stale errors)
      assertTrue("Refresh should have been called", refGets.get() >= 2);
    }
  }

  public void testStateRefreshThreadsConfiguredViaBuilder() throws Exception {
    String collName = "gettingstarted";
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(
            collName, new TestCollectionRef(currentDoc::get, new AtomicInteger(), null, null, -1));
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));

    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 7)) {
      assertEquals(7, client.getStateRefreshParallelism());
    }
  }

  public void testConcurrentRefreshIsDeduplicated() throws Exception {
    String collName = "gettingstarted";
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    AtomicInteger refGets = new AtomicInteger();
    CountDownLatch refreshStarted = new CountDownLatch(1);
    CountDownLatch releaseRefresh = new CountDownLatch(1);
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(
            collName,
            new TestCollectionRef(currentDoc::get, refGets, refreshStarted, releaseRefresh, 1));
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));

    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      AtomicInteger sendCount = new AtomicInteger();
      client.setDefaultInvocation(
          (req, cols) -> {
            if (sendCount.incrementAndGet() <= 2) {
              throw new SolrException(SolrException.ErrorCode.INVALID_STATE, "stale");
            }
            return null;
          });

      DummyRequest request = new DummyRequest(collName);
      ExecutorService executor =
          ExecutorUtil.newMDCAwareFixedThreadPool(
              2, new SolrNamedThreadFactory("CloudSolrClientCacheTest-parallel"));
      try {
        Future<NamedList<Object>> first = executor.submit(() -> client.request(request, collName));
        Future<NamedList<Object>> second = executor.submit(() -> client.request(request, collName));

        assertTrue(
            "Refresh should start within timeout", refreshStarted.await(30, TimeUnit.SECONDS));
        assertEquals("Only one refresh should be in flight", 1, refGets.get());
        releaseRefresh.countDown();

        NamedList<Object> firstResp = first.get(30, TimeUnit.SECONDS);
        NamedList<Object> secondResp = second.get(30, TimeUnit.SECONDS);

        assertNotNull(firstResp);
        assertNotNull(secondResp);
      } finally {
        ExecutorUtil.shutdownAndAwaitTermination(executor);
      }
    }
  }

  public void testRoutesOnLastKnownStateWhenRefreshFails() throws Exception {
    String collName = "gettingstarted";
    AtomicBoolean clusterStateDown = new AtomicBoolean();
    AtomicReference<DocCollection> currentDoc = new AtomicReference<>(loadCollection(collName, 1));
    AtomicInteger refGets = new AtomicInteger();
    Supplier<DocCollection> supplier =
        () -> {
          if (clusterStateDown.get()) {
            throw new RuntimeException("cluster state unavailable");
          }
          return currentDoc.get();
        };
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collName, new TestCollectionRef(supplier, refGets, null, null, -1));
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));

    try (LogListener warnings =
            LogListener.warn(CloudSolrClient.class).substring("Using the last known state");
        ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      assertNotNull(client.request(new DummyRequest(collName), collName));
      CloudSolrClient.ExpiringCachedDocCollection loaded =
          client.collectionStateCache.peek(collName);

      client.collectionStateCache.timeToLiveMs = 0;
      clusterStateDown.set(true);
      int refGetsBefore = refGets.get();
      long failingRequestStart = System.nanoTime();
      assertNotNull(client.request(new DummyRequest(collName), collName));
      assertTrue("Expected a refresh attempt", refGets.get() > refGetsBefore);
      assertEquals(collName + ":1", client.getStateVersionHistory().get(1));

      CloudSolrClient.ExpiringCachedDocCollection kept = client.collectionStateCache.peek(collName);
      assertSame(loaded.cached, kept.cached);
      assertTrue(
          "The last known state should be re-stamped",
          kept.cachedAtNano - failingRequestStart >= 0);

      clusterStateDown.set(false);
      currentDoc.set(loadCollection(collName, 2));
      assertNotNull(client.request(new DummyRequest(collName), collName));
      assertEquals(collName + ":2", client.getStateVersionHistory().get(2));
      assertTrue("Expected the fallback to be logged", warnings.getCount() > 0);
      warnings.clearQueue();
    }
  }

  public void testAliasRoutesOnLastKnownStateWhenRefreshFails() throws Exception {
    String collName = "gettingstarted";
    String alias = "gettingstartedAlias";
    try (LogListener warnings =
            LogListener.warn(CloudSolrClient.class).substring("Using the last known state");
        FakeHttpClusterStateProvider provider = new FakeHttpClusterStateProvider(collName, alias);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      assertNotNull(client.request(new DummyRequest(alias), alias));
      assertEquals(collName + ":1", client.getStateVersionHistory().get(0));

      client.collectionStateCache.timeToLiveMs = 0;
      provider.clusterDown = true;
      assertNotNull(client.request(new DummyRequest(alias), alias));
      assertEquals(collName + ":1", client.getStateVersionHistory().get(1));
      assertTrue("Expected the fallback to be logged", warnings.getCount() > 0);
      warnings.clearQueue();
    }
  }

  public void testRefreshFailureWithoutCachedStateThrows() throws Exception {
    String collName = "gettingstarted";
    Supplier<DocCollection> failing =
        () -> {
          throw new RuntimeException("cluster state unavailable");
        };
    Map<String, ClusterState.CollectionRef> refs =
        Map.of(collName, new TestCollectionRef(failing, new AtomicInteger(), null, null, -1));
    Set<String> liveNodes = new HashSet<>(Set.of("192.168.1.108:8983_solr"));

    try (ClusterStateProvider provider = getStateProvider(liveNodes, refs);
        RecordingCloudSolrClient client = new RecordingCloudSolrClient(provider, 2)) {
      expectThrows(SolrException.class, () -> client.request(new DummyRequest(collName), collName));
    }
  }

  @SuppressWarnings({"unchecked"})
  private LBJettySolrClient getMockLbHttpSolrClient(Map<String, Function<?, ?>> responses)
      throws Exception {
    var mockLbclient = mock(LBJettySolrClient.class);

    when(mockLbclient.request(any(LBSolrClient.Req.class)))
        .then(
            invocationOnMock -> {
              LBSolrClient.Req req = invocationOnMock.getArgument(0);
              Function<?, ?> f = responses.get("request");
              if (f == null) return null;
              Object res = f.apply(null);
              if (res instanceof Exception) throw (Throwable) res;
              LBSolrClient.Rsp rsp = new LBSolrClient.Rsp();
              rsp.rsp = (NamedList<Object>) res;
              rsp.server = req.endpoints.get(0).toString();
              return rsp;
            });
    return mockLbclient;
  }

  private ClusterStateProvider getStateProvider(
      Set<String> livenodes, Map<String, ClusterState.CollectionRef> colls) {
    return new DelegatingClusterStateProvider(null) {
      @Override
      public ClusterState.CollectionRef getState(String collection) {
        return colls.get(collection);
      }

      @Override
      public Set<String> getLiveNodes() {
        return livenodes;
      }

      @Override
      public List<String> resolveAlias(String collection) {
        return List.of(collection);
      }

      @Override
      public <T> T getClusterProperty(String propertyName, T def) {
        return def;
      }
    };
  }

  private DocCollection loadCollection(String collection, int version) throws Exception {
    byte[] coll1StateBytes = COLL1_STATE.getBytes(UTF_8);
    @SuppressWarnings("unchecked")
    Map<String, Object> stateMap =
        (Map<String, Object>) Utils.fromJSON(coll1StateBytes, 0, coll1StateBytes.length);
    ClusterState state =
        ClusterState.createFromCollectionMap(version, stateMap, Set.of(), Instant.now(), null);
    return state.getCollectionOrNull(collection);
  }

  /**
   * An HTTP cluster state provider that answers CLUSTERSTATUS and LISTALIASES for one collection
   * and one alias, or fails every request while the cluster is down.
   */
  private static class FakeHttpClusterStateProvider extends BaseHttpClusterStateProvider {
    private static final String NODE = "127.0.0.1:8983_solr";
    private final String collection;
    private final String alias;
    volatile boolean clusterDown;

    FakeHttpClusterStateProvider(String collection, String alias) {
      this.collection = collection;
      this.alias = alias;
      initConfiguredNodes(List.of("http://127.0.0.1:8983/solr"));
    }

    @Override
    public int getCacheTimeout() {
      return 3600;
    }

    @Override
    protected SolrClient getSolrClient(String baseUrl) {
      return new SolrClient() {
        @Override
        public NamedList<Object> request(SolrRequest<?> request, String coll)
            throws SolrServerException {
          return respond(request);
        }

        @Override
        public void close() {}
      };
    }

    @SuppressWarnings("unchecked")
    private NamedList<Object> respond(SolrRequest<?> request) throws SolrServerException {
      if (clusterDown) {
        throw new SolrServerException("cluster state unavailable");
      }
      NamedList<Object> rsp = new NamedList<>();
      if ("LISTALIASES".equals(request.getParams().get("action"))) {
        rsp.add("aliases", Map.of(alias, collection));
        return rsp;
      }
      SimpleOrderedMap<Object> cluster = new SimpleOrderedMap<>();
      cluster.add("live_nodes", List.of(NODE));
      Map<String, Object> collections = new HashMap<>();
      if (collection.equals(request.getParams().get("collection"))) {
        byte[] stateBytes = COLL1_STATE.getBytes(UTF_8);
        Map<String, Object> stateMap =
            (Map<String, Object>) Utils.fromJSON(stateBytes, 0, stateBytes.length);
        Map<String, Object> collState = (Map<String, Object>) stateMap.get(collection);
        collState.put("znodeVersion", 1);
        collections.put(collection, collState);
      }
      cluster.add("collections", collections);
      rsp.add("cluster", cluster);
      return rsp;
    }
  }

  private static class RecordingCloudSolrClient extends CloudSolrClient implements AutoCloseable {
    private final ClusterStateProvider provider;
    private final ConcurrentLinkedQueue<Invocation> invocations = new ConcurrentLinkedQueue<>();
    private volatile Invocation defaultInvocation;
    private final List<String> stateHistory = Collections.synchronizedList(new ArrayList<>());
    private final NamedList<Object> okResponse;

    RecordingCloudSolrClient(ClusterStateProvider provider, int refreshThreads) {
      this(provider, true, true, false, refreshThreads);
    }

    RecordingCloudSolrClient(
        ClusterStateProvider provider,
        boolean updatesToLeaders,
        boolean parallelUpdates,
        boolean directUpdatesToLeadersOnly,
        int refreshThreads) {
      super(updatesToLeaders, parallelUpdates, directUpdatesToLeadersOnly, refreshThreads);
      this.provider = provider;
      NamedList<Object> header = new NamedList<>();
      header.add("status", 0);
      okResponse = new NamedList<>();
      okResponse.add("responseHeader", header);
    }

    void enqueue(Invocation invocation) {
      invocations.add(invocation);
    }

    void setDefaultInvocation(Invocation invocation) {
      this.defaultInvocation = invocation;
    }

    List<String> getStateVersionHistory() {
      synchronized (stateHistory) {
        return new ArrayList<>(stateHistory);
      }
    }

    @Override
    protected NamedList<Object> sendRequest(SolrRequest<?> request, List<String> inputCollections)
        throws SolrServerException, IOException {
      String stateParam =
          request.getParams() == null ? null : request.getParams().get(STATE_VERSION);
      stateHistory.add(stateParam);
      Invocation invocation = invocations.poll();
      if (invocation == null) {
        invocation = defaultInvocation;
      }
      if (invocation == null) {
        return okResponse;
      }
      try {
        NamedList<Object> rsp = invocation.invoke(request, inputCollections);
        return rsp == null ? okResponse : rsp;
      } catch (SolrServerException | IOException | SolrException e) {
        throw e;
      } catch (Exception e) {
        throw new SolrServerException(e);
      }
    }

    @Override
    protected LBSolrClient getLbClient() {
      throw new UnsupportedOperationException("LB client not used in test harness");
    }

    @Override
    public ClusterStateProvider getClusterStateProvider() {
      return provider;
    }

    @Override
    public HttpSolrClient getHttpClient() {
      throw new UnsupportedOperationException();
    }

    @FunctionalInterface
    interface Invocation {
      NamedList<Object> invoke(SolrRequest<?> request, List<String> inputCollections)
          throws Exception;
    }
  }

  private static class DummyRequest extends SolrRequest<NamedList<Object>> {
    private final ModifiableSolrParams params = new ModifiableSolrParams();
    private final String collection;

    DummyRequest(String collection) {
      super(METHOD.GET, "/dummy", SolrRequestType.UNSPECIFIED);
      this.collection = collection;
    }

    @Override
    public ModifiableSolrParams getParams() {
      return params;
    }

    @Override
    protected NamedList<Object> createResponse(NamedList<Object> namedList) {
      return namedList;
    }

    @Override
    public boolean requiresCollection() {
      return true;
    }

    @Override
    public String getCollection() {
      return collection;
    }

    @Override
    public SolrRequestType getRequestType() {
      return SolrRequestType.UNSPECIFIED;
    }
  }

  private static class DummyUpdateRequest extends DummyRequest {
    DummyUpdateRequest(String collection) {
      super(collection);
    }

    @Override
    public SolrRequestType getRequestType() {
      return SolrRequestType.UPDATE;
    }
  }

  private static class TestCollectionRef extends ClusterState.CollectionRef {
    private final Supplier<DocCollection> supplier;
    private final AtomicInteger counter;
    private final CountDownLatch phaseOneReady; // Signals COUNT=phaseOneCount reached
    private final CountDownLatch phaseOneProceed; // Test signals OK to proceed
    private final CountDownLatch phaseTwoStarted; // Signals COUNT=phaseTwoCount blocked
    private final CountDownLatch phaseTwoProceed; // Test signals OK to complete
    private final int phaseOneCount;
    private final int phaseTwoCount;
    private final AtomicBoolean phaseOneTriggered = new AtomicBoolean(false);
    private final AtomicBoolean phaseTwoTriggered = new AtomicBoolean(false);

    // Two-phase constructor for precise control over async refresh ordering
    TestCollectionRef(
        Supplier<DocCollection> supplier,
        AtomicInteger counter,
        CountDownLatch phaseOneReady,
        CountDownLatch phaseOneProceed,
        CountDownLatch phaseTwoStarted,
        CountDownLatch phaseTwoProceed,
        int phaseOneCount,
        int phaseTwoCount) {
      super(null);
      this.supplier = supplier;
      this.counter = counter;
      this.phaseOneReady = phaseOneReady;
      this.phaseOneProceed = phaseOneProceed;
      this.phaseTwoStarted = phaseTwoStarted;
      this.phaseTwoProceed = phaseTwoProceed;
      this.phaseOneCount = phaseOneCount;
      this.phaseTwoCount = phaseTwoCount;
    }

    // Backward-compatible single-block constructor for existing tests
    TestCollectionRef(
        Supplier<DocCollection> supplier,
        AtomicInteger counter,
        CountDownLatch startLatch,
        CountDownLatch waitLatch,
        int blockAtCount) {
      this(supplier, counter, null, null, startLatch, waitLatch, -1, blockAtCount);
    }

    @Override
    public boolean isLazilyLoaded() {
      return true;
    }

    @Override
    public DocCollection get() {
      int count = counter.incrementAndGet();

      // Phase 1: Sync point to control async refresh completion timing
      if (phaseOneCount > 0
          && count == phaseOneCount
          && phaseOneTriggered.compareAndSet(false, true)) {
        if (phaseOneReady != null) {
          phaseOneReady.countDown();
        }
        if (phaseOneProceed != null) {
          try {
            phaseOneProceed.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        }
      }

      // Phase 2: Block for test verification
      if (phaseTwoCount > 0
          && count == phaseTwoCount
          && phaseTwoTriggered.compareAndSet(false, true)) {
        if (phaseTwoStarted != null) {
          phaseTwoStarted.countDown();
        }
        if (phaseTwoProceed != null) {
          try {
            phaseTwoProceed.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        }
      }

      return supplier.get();
    }
  }

  private static final String COLL1_STATE =
      "{'gettingstarted':{\n"
          + "    'replicationFactor':'2',\n"
          + "    'router':{'name':'compositeId'},\n"
          + "    'shards':{\n"
          + "      'shard1':{\n"
          + "        'range':'80000000-ffffffff',\n"
          + "        'state':'active',\n"
          + "        'replicas':{\n"
          + "          'core_node2':{\n"
          + "            'core':'gettingstarted_shard1_replica1',\n"
          + "            'base_url':'http://192.168.1.108:8983/solr',\n"
          + "            'node_name':'192.168.1.108:8983_solr',\n"
          + "            'state':'active',\n"
          + "            'leader':'true'},\n"
          + "          'core_node4':{\n"
          + "            'core':'gettingstarted_shard1_replica2',\n"
          + "            'base_url':'http://192.168.1.108:7574/solr',\n"
          + "            'node_name':'192.168.1.108:7574_solr',\n"
          + "            'state':'active'}}},\n"
          + "      'shard2':{\n"
          + "        'range':'0-7fffffff',\n"
          + "        'state':'active',\n"
          + "        'replicas':{\n"
          + "          'core_node1':{\n"
          + "            'core':'gettingstarted_shard2_replica1',\n"
          + "            'base_url':'http://192.168.1.108:8983/solr',\n"
          + "            'node_name':'192.168.1.108:8983_solr',\n"
          + "            'state':'active',\n"
          + "            'leader':'true'},\n"
          + "          'core_node3':{\n"
          + "            'core':'gettingstarted_shard2_replica2',\n"
          + "            'base_url':'http://192.168.1.108:7574/solr',\n"
          + "            'node_name':'192.168.1.108:7574_solr',\n"
          + "            'state':'active'}}}}}}";
}
