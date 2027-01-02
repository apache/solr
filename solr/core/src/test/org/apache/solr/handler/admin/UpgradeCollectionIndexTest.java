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
package org.apache.solr.handler.admin;

import static org.hamcrest.CoreMatchers.containsString;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.response.RequestStatusState;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.apache.solr.util.IdUtils;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests the Collections API UPGRADEINDEX action. */
public class UpgradeCollectionIndexTest extends UpgradeIndexCloudTestCase {
  private static final String CONFIG = "conf";
  private static final String COLLECTION = "upgrade";
  private static final String FIELD = "inplace_updatable_int";
  private static final int NUM_SHARDS = 2;
  private static final int NUM_DOCS = 200;
  private static final int WRITES_PER_CORE = 25;
  private static final int TIMEOUT_SECS = 60;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(3)
        .withJettyConfig(b -> b.withFilter(FailingStatusFilter.class, "/*"))
        .addConfig(CONFIG, configset("cloud-minimal-inplace-updates"))
        .configure();
  }

  @After
  public void deleteCollections() throws Exception {
    cluster.deleteAllCollections();
  }

  @Test
  public void testWritesDuringUpgradeWithNrtReplicas() throws Exception {
    upgradeDuringWrites(2, 0, 0);
  }

  @Test
  public void testWritesDuringUpgradeWithMixedReplicas() throws Exception {
    upgradeDuringWrites(1, 1, 1);
  }

  /**
   * Writes to the collection for as long as the upgrade runs, and makes the first pass on every
   * core wait for some of those writes after it opened its searcher, so that it re-adds documents
   * which have changed or are gone. No write may be lost and no deleted document may come back.
   */
  private void upgradeDuringWrites(int numNrt, int numTlog, int numPull) throws Exception {
    createCollectionWithOldSegments(numNrt, numTlog, numPull);
    ConcurrentWriter writer = new ConcurrentWriter();
    beforeEachPass(
        (core, pass) -> {
          if (pass == 1) {
            writer.awaitMoreWrites();
          }
        });

    NamedList<Object> rsp;
    writer.start();
    try {
      rsp = upgradeCollection();
    } finally {
      writer.finish();
    }
    assertEquals(Map.of("shard1", "upgraded", "shard2", "upgraded"), rsp.get("shards"));

    cluster.getSolrClient().commit(COLLECTION);
    Map<String, Integer> found = new HashMap<>();
    for (Slice slice : getCollectionState(COLLECTION).getSlices()) {
      Map<String, List<Object>> onLeader = valuesAndVersions(slice.getLeader());
      for (Replica replica : slice.getReplicas()) {
        waitFor(
            replica + " differs from its leader",
            () -> onLeader.equals(valuesAndVersions(replica)));
      }
      onLeader.forEach((id, values) -> found.put(id, (Integer) values.get(0)));
    }
    assertEquals(writer.expected, found);
  }

  @Test
  public void testRerunAfterFailedShard() throws Exception {
    createCollectionWithOldSegments(2, 0, 0);
    beforeEachPass(
        (core, pass) -> {
          if ("shard2".equals(core.getCoreDescriptor().getCloudDescriptor().getShardId())) {
            throw new IllegalStateException("simulated failure");
          }
        });

    final String asyncId = IdUtils.randomId();
    upgradeCollection("async", asyncId);
    // RequestStatus#waitFor would delete the stored response.
    CollectionAdminRequest.RequestStatus status = CollectionAdminRequest.requestStatus(asyncId);
    waitFor("The upgrade did not fail", () -> requestState(status) == RequestStatusState.FAILED);
    NamedList<Object> rsp = status.process(cluster.getSolrClient()).getResponse();
    assertEquals(Map.of("shard1", "upgraded", "shard2", "failed"), rsp.get("shards"));
    String error = (String) rsp._get("exception/msg");
    assertThat(error, containsString("failed on shard 'shard2'"));
    assertThat(error, containsString("simulated failure"));

    restoreUpgradeFactory();
    assertEquals(
        Map.of("shard1", "no_upgrade_needed", "shard2", "upgraded"),
        upgradeCollection().get("shards"));
    assertEquals(
        NUM_DOCS,
        cluster
            .getSolrClient()
            .query(COLLECTION, new ModifiableSolrParams().set("q", "*:*"))
            .getResults()
            .getNumFound());
  }

  /** The coordinator must not give up on a core just because its node misses status requests. */
  @Test
  public void testFailedStatusRequestsAreRetried() throws Exception {
    createCollectionWithOldSegments(2, 0, 0);
    FailingStatusFilter.REMAINING_FAILURES.set(3);
    assertEquals(
        Map.of("shard1", "upgraded", "shard2", "upgraded"), upgradeCollection().get("shards"));
    assertEquals(0, FailingStatusFilter.REMAINING_FAILURES.get());
  }

  /** Rejects a number of core status requests, on whichever node they arrive. */
  public static class FailingStatusFilter implements Filter {
    static final AtomicInteger REMAINING_FAILURES = new AtomicInteger();

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
        throws IOException, ServletException {
      HttpServletRequest req = (HttpServletRequest) request;
      if (req.getRequestURI().endsWith("/admin/cores")
          && String.valueOf(req.getQueryString()).contains("action=REQUESTSTATUS")
          && REMAINING_FAILURES.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
        ((HttpServletResponse) response).sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
      } else {
        chain.doFilter(request, response);
      }
    }
  }

  /** A core can still be upgrading for an earlier command that is gone. */
  @Test
  public void testRejectedWhileCoreUpgradeIsRunning() throws Exception {
    createCollectionWithOldSegments(2, 0, 0);
    Replica busy = getCollectionState(COLLECTION).getSlice("shard2").getLeader();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch mayContinue = new CountDownLatch(1);
    beforeEachPass(
        (core, pass) -> {
          started.countDown();
          assertTrue(mayContinue.await(TIMEOUT_SECS, TimeUnit.SECONDS));
        });
    coreUpgradeRequest(
        busy, UpgradeCoreIndex.COLLECTION_UPGRADE_PARAM, "true", "async", IdUtils.randomId());
    try {
      assertTrue(started.await(TIMEOUT_SECS, TimeUnit.SECONDS));
      SolrException e = expectThrows(SolrException.class, () -> upgradeCollection());
      assertThat(e.getMessage(), containsString("still running on these cores"));
      assertThat(e.getMessage(), containsString(busy.getCoreName()));
      assertEquals(SolrException.ErrorCode.CONFLICT.code, e.code());
    } finally {
      mayContinue.countDown();
    }
    waitFor(
        "The core upgrade did not end",
        () ->
            Boolean.FALSE.equals(
                coreUpgradeRequest(busy, "checkOnly", "true").get("upgradeRunning")));
    upgradeCollection();
    for (Slice slice : getCollectionState(COLLECTION).getSlices()) {
      for (Replica replica : slice.getReplicas()) {
        assertEquals(true, coreUpgradeRequest(replica, "checkOnly", "true").get("indexUpgraded"));
      }
    }
  }

  private static NamedList<Object> coreUpgradeRequest(Replica replica, String... extraParams) {
    ModifiableSolrParams params = ModifiableSolrParams.of(extraParams);
    params.set("action", CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString());
    params.set("core", replica.getCoreName());
    try {
      return cluster
          .getReplicaJetty(replica)
          .getSolrClient()
          .request(
              new GenericSolrRequest(
                  SolrRequest.METHOD.GET,
                  "/admin/cores",
                  SolrRequest.SolrRequestType.ADMIN,
                  params));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static RequestStatusState requestState(CollectionAdminRequest.RequestStatus status) {
    try {
      return status.process(cluster.getSolrClient()).getRequestStatus();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testDownReplicaIsRejected() throws Exception {
    createCollectionWithOldSegments(2, 0, 0);
    Replica down =
        getCollectionState(COLLECTION).getSlice("shard2").getReplicas().iterator().next();
    JettySolrRunner jetty = cluster.getReplicaJetty(down);
    beforeEachPass(
        (core, pass) -> {
          throw new AssertionError("No core should have been upgraded");
        });
    cluster.stopJettySolrRunner(jetty);
    try {
      cluster.waitForJettyToStop(jetty);
      SolrException e = expectThrows(SolrException.class, () -> upgradeCollection());
      assertThat(e.getMessage(), containsString("needs every replica to be active"));
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    } finally {
      cluster.startJettySolrRunner(jetty);
      cluster.waitForNode(jetty, TIMEOUT_SECS);
      // The node must finish registering its core before the collection is deleted, or that
      // registration interferes with the collection the next test creates under the same name.
      cluster.waitForActiveCollection(COLLECTION, NUM_SHARDS, NUM_SHARDS * 2);
    }
  }

  private NamedList<Object> upgradeCollection(String... extraParams) throws Exception {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("action", CollectionParams.CollectionAction.UPGRADEINDEX.toString());
    params.set("name", COLLECTION);
    for (int i = 0; i < extraParams.length; i += 2) {
      params.set(extraParams[i], extraParams[i + 1]);
    }
    return cluster
        .getSolrClient()
        .request(
            new GenericSolrRequest(
                SolrRequest.METHOD.GET,
                "/admin/collections",
                SolrRequest.SolrRequestType.ADMIN,
                params));
  }

  private void createCollectionWithOldSegments(int numNrt, int numTlog, int numPull)
      throws Exception {
    CollectionAdminRequest.createCollection(
            COLLECTION, CONFIG, NUM_SHARDS, numNrt, numTlog, numPull)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(
        COLLECTION, NUM_SHARDS, NUM_SHARDS * (numNrt + numTlog + numPull));

    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < NUM_DOCS; i++) {
      docs.add(doc(Integer.toString(i), i));
    }
    cluster.getSolrClient().add(COLLECTION, docs);
    cluster.getSolrClient().commit(COLLECTION);
    for (Slice slice : getCollectionState(COLLECTION).getSlices()) {
      int numDocs = valuesAndVersions(slice.getLeader()).size();
      for (Replica replica : slice.getReplicas()) {
        waitFor(
            replica + " did not replicate the documents",
            () -> valuesAndVersions(replica).size() == numDocs);
      }
      markSegmentsAsPreviousMajor(slice.getReplicas());
      for (Replica replica : slice.getReplicas()) {
        persistSegmentMinVersions(replica);
      }
    }
  }

  private static SolrInputDocument doc(String id, Object value) {
    SolrInputDocument doc = new SolrInputDocument();
    doc.setField("id", id);
    doc.setField(FIELD, value);
    return doc;
  }

  private static void waitFor(String message, Supplier<Boolean> condition) throws Exception {
    new TimeOut(TIMEOUT_SECS, TimeUnit.SECONDS, TimeSource.NANO_TIME).waitFor(message, condition);
  }

  /** The field value and version of each document in the replica's own index. */
  private Map<String, List<Object>> valuesAndVersions(Replica replica) {
    try (SolrClient client =
        cluster.getReplicaJetty(replica).newSolrClient(replica.getCoreName())) {
      Map<String, List<Object>> values = new HashMap<>();
      for (SolrDocument doc :
          client
              .query(
                  new ModifiableSolrParams()
                      .set("q", "*:*")
                      .set("rows", "100000")
                      .set("fl", "id,_version_," + FIELD)
                      .set("distrib", "false"))
              .getResults()) {
        values.put(
            (String) doc.getFieldValue("id"),
            List.of(doc.getFieldValue(FIELD), doc.getFieldValue("_version_")));
      }
      return values;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Overwrites, updates in place or deletes each initial document at most once, and adds new ones
   * in between and afterwards.
   */
  private static class ConcurrentWriter extends Thread {
    final Map<String, Integer> expected = new HashMap<>();
    private volatile int numWrites;
    private volatile boolean stopped;
    private volatile Exception failure;

    ConcurrentWriter() {
      super("concurrent-writer");
      for (int i = 0; i < NUM_DOCS; i++) {
        expected.put(Integer.toString(i), i);
      }
    }

    @Override
    public void run() {
      try {
        for (int i = 0; !stopped; i++) {
          write(i);
          numWrites = i + 1;
        }
      } catch (Exception e) {
        failure = e;
      }
    }

    private void write(int i) throws Exception {
      SolrClient client = cluster.getSolrClient();
      String id = Integer.toString(i);
      switch (i < NUM_DOCS ? i % 5 : 4) {
        case 0 -> {
          client.add(COLLECTION, doc(id, -i));
          expected.put(id, -i);
        }
        case 1 -> {
          client.add(COLLECTION, doc(id, Map.of("inc", 1000)));
          expected.put(id, i + 1000);
        }
        case 2 -> {
          client.deleteById(COLLECTION, id);
          expected.remove(id);
        }
        case 3 -> {
          client.deleteByQuery(COLLECTION, "id:" + id);
          expected.remove(id);
        }
        default -> {
          client.add(COLLECTION, doc("new" + i, i));
          expected.put("new" + i, i);
        }
      }
    }

    void awaitMoreWrites() throws Exception {
      int target = numWrites + WRITES_PER_CORE;
      waitFor("The writer is stuck", () -> numWrites >= target || failure != null);
    }

    void finish() throws Exception {
      stopped = true;
      join();
      if (failure != null) {
        throw failure;
      }
    }
  }
}
