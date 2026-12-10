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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.util.ErrorLogMuter;

/** Tests that {@link BaseHttpClusterStateProvider} keeps its last known state when Solr fails. */
public class BaseHttpClusterStateProviderTest extends SolrTestCase {

  private static final String NODE1 = "127.0.0.1:8983_solr";
  private static final String NODE2 = "127.0.0.1:7574_solr";
  private static final long EXPIRED_NANOS = TimeUnit.HOURS.toNanos(2);
  private static final int RELOAD_WAIT_SECONDS = 30;

  public void testServesLastKnownLiveNodesWhenFetchFails() throws Exception {
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Using the last known live_nodes");
        FakeProvider provider = new FakeProvider(3600)) {
      provider.setExpireStateOnError(false);
      assertEquals(Set.of(NODE1, NODE2), provider.getLiveNodes());

      provider.clusterDown = true;
      provider.liveNodesTimestamp = System.nanoTime() - EXPIRED_NANOS;
      int requestsBefore = provider.requests.get();
      assertEquals(Set.of(NODE1, NODE2), provider.getLiveNodes());
      assertTrue("Expected a fetch attempt", provider.requests.get() > requestsBefore);

      int requestsAfterFailure = provider.requests.get();
      assertEquals(Set.of(NODE1, NODE2), provider.getLiveNodes());
      assertEquals(
          "A failed fetch should not be retried before the cache timeout",
          requestsAfterFailure,
          provider.requests.get());

      provider.clusterDown = false;
      provider.nodes = Set.of(NODE1);
      provider.liveNodesTimestamp = System.nanoTime() - EXPIRED_NANOS;
      assertEquals(Set.of(NODE1), provider.getLiveNodes());
      assertEquals(1, errors.getCount());
    }
  }

  public void testExpiresStateOnFetchFailureByDefault() throws Exception {
    try (FakeProvider provider = new FakeProvider(3600)) {
      assertEquals(Set.of(NODE1, NODE2), provider.getLiveNodes());
      assertEquals(List.of("coll1"), provider.resolveAlias("alias1"));

      provider.clusterDown = true;
      provider.aliasesTimestamp = System.nanoTime() - EXPIRED_NANOS;
      expectThrows(RuntimeException.class, () -> provider.resolveAlias("alias1"));
      provider.liveNodesTimestamp = System.nanoTime() - EXPIRED_NANOS;
      expectThrows(RuntimeException.class, provider::getLiveNodes);
    }
  }

  public void testExpireStateOnErrorDefaultsFromSystemProperty() throws Exception {
    try (FakeProvider provider = new FakeProvider(3600)) {
      assertTrue(provider.expireStateOnError);
    }
    String key = BaseHttpClusterStateProvider.SYS_PROP_EXPIRE_STATE_ON_ERROR;
    String previous = System.getProperty(key);
    System.setProperty(key, "false");
    try (FakeProvider provider = new FakeProvider(3600)) {
      assertFalse(provider.expireStateOnError);
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  public void testInitialLiveNodesFetchFailureThrows() throws Exception {
    try (FakeProvider provider = new FakeProvider(3600)) {
      provider.setExpireStateOnError(false);
      provider.clusterDown = true;
      expectThrows(RuntimeException.class, provider::getLiveNodes);
    }
  }

  public void testServesLastKnownAliasesWhenFetchFails() throws Exception {
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Using the last known aliases");
        FakeProvider provider = new FakeProvider(3600)) {
      provider.setExpireStateOnError(false);
      assertEquals(List.of("coll1"), provider.resolveAlias("alias1"));

      provider.clusterDown = true;
      provider.aliasesTimestamp = System.nanoTime() - EXPIRED_NANOS;
      assertEquals(List.of("coll1"), provider.resolveAlias("alias1"));
      assertEquals(1, errors.getCount());
    }
  }

  public void testBackgroundReloadContinuesAfterFailure() throws Exception {
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Background reload of live_nodes failed");
        FakeProvider provider = new FakeProvider(1)) {
      assertEquals(Set.of(NODE1, NODE2), provider.getLiveNodes());

      provider.clusterDown = true;
      assertTrue(
          "Background reload should fail a whole fetch",
          provider.failedRequests.await(RELOAD_WAIT_SECONDS, TimeUnit.SECONDS));

      provider.nodes = Set.of(NODE1);
      provider.clusterDown = false;
      // the reloader is single-threaded, so the first recovered fetch has been applied by the time
      // the second one runs
      assertTrue(
          "Background reload should keep running after a failed fetch",
          provider.recoveredRequests.await(RELOAD_WAIT_SECONDS, TimeUnit.SECONDS));
      assertEquals(Set.of(NODE1), provider.liveNodes);
      assertTrue("Expected the failed reload to be logged", errors.getCount() > 0);
    }
  }

  private static class FakeProvider extends BaseHttpClusterStateProvider {
    private final int cacheTimeoutSeconds;
    final AtomicInteger requests = new AtomicInteger();
    // one fetch asks each of the two live nodes, then the configured node
    final CountDownLatch failedRequests = new CountDownLatch(3);
    final CountDownLatch recoveredRequests = new CountDownLatch(2);
    volatile boolean clusterDown;
    volatile Set<String> nodes = Set.of(NODE1, NODE2);

    FakeProvider(int cacheTimeoutSeconds) {
      this.cacheTimeoutSeconds = cacheTimeoutSeconds;
      initConfiguredNodes(List.of("http://127.0.0.1:8983/solr"));
    }

    @Override
    public int getCacheTimeout() {
      return cacheTimeoutSeconds;
    }

    @Override
    protected SolrClient getSolrClient(String baseUrl) {
      return new SolrClient() {
        @Override
        public NamedList<Object> request(SolrRequest<?> request, String collection)
            throws SolrServerException {
          return respond(request);
        }

        @Override
        public void close() {}
      };
    }

    private NamedList<Object> respond(SolrRequest<?> request) throws SolrServerException {
      requests.incrementAndGet();
      if (clusterDown) {
        failedRequests.countDown();
        throw new SolrServerException("cluster state unavailable");
      }
      if (failedRequests.getCount() == 0) {
        recoveredRequests.countDown();
      }
      NamedList<Object> rsp = new NamedList<>();
      if ("LISTALIASES".equals(request.getParams().get("action"))) {
        rsp.add("aliases", Map.of("alias1", "coll1"));
      } else {
        SimpleOrderedMap<Object> cluster = new SimpleOrderedMap<>();
        cluster.add("live_nodes", new ArrayList<>(nodes));
        rsp.add("cluster", cluster);
      }
      return rsp;
    }
  }
}
