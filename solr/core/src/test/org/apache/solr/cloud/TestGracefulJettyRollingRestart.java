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

package org.apache.solr.cloud;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.lucene.tests.util.LuceneTestCase.Nightly;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.embedded.JettyConfig;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Tests that query traffic from SolrJ clients is not disturbed during a rolling-restart. */
@Nightly
public class TestGracefulJettyRollingRestart extends SolrTestCase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String COLLECTION = "graceful_rolling";
  private static final String FIELD_1 = "field1_s";
  private static final String FIELD_2 = "field2_t";

  private static int numQueryThreads;
  private static int numShards;
  private static int numReplicas;
  private static ExecutorService exec;
  private static MiniSolrCloudCluster cluster;
  private static List<SolrInputDocument> docs;
  private static QueryLoad load;

  @BeforeClass
  public static void setUpCluster() throws Exception {
    final int numNodes = TestUtil.nextInt(random(), 2, 4);
    final int numDocs = TestUtil.nextInt(random(), 100, 500);
    numQueryThreads = TestUtil.nextInt(random(), 5, 10);
    numShards = TestUtil.nextInt(random(), 1, 5);
    // Capped at the node count, so each replica of a shard can live on a different node
    numReplicas = Math.min(numNodes, TestUtil.nextInt(random(), 2, 4));
    log.info(
        "nodes={}, queryThreads={}, docs={}, shards={}, replicas={}",
        numNodes,
        numQueryThreads,
        numDocs,
        numShards,
        numReplicas);

    exec = ExecutorUtil.newMDCAwareCachedThreadPool("client-requests");
    load = new QueryLoad();
    cluster =
        new MiniSolrCloudCluster(
            numNodes, createTempDir(), JettyConfig.builder().enableGracefulShutdown(true).build());
    createCollectionForTest();
    populateTestCollection(numDocs);
  }

  @AfterClass
  public static void tearDownCluster() throws Exception {
    final long start = System.nanoTime();
    if (load != null) {
      load.stop();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
    if (exec != null) {
      ExecutorUtil.shutdownAndAwaitTermination(exec);
    }
  }

  @Test
  public void testQueriesDuringRollingRestart() throws Exception {
    final CloudSolrClient cloudClient = cluster.getSolrClient();

    // Start threads and ensure query traffic is flowing
    final List<Future<?>> queryThreads = new ArrayList<>(numQueryThreads);
    for (int i = 0; i < numQueryThreads; i++) {
      // Each thread gets its own Random, as the test's is not safe to share across threads
      final long threadSeed = random().nextLong();
      queryThreads.add(exec.submit(() -> load.run(cloudClient, docs, new Random(threadSeed))));
    }
    load.awaitRequests(numQueryThreads);

    // Restart all nodes, waiting for replicas to recover after each bounce
    final List<JettySolrRunner> nodes = new ArrayList<>(cluster.getJettySolrRunners());
    for (JettySolrRunner node : nodes) {
      log.info("STOPPING {}", node.getNodeName());
      cluster.stopJettySolrRunner(node);
      log.info("STOPPED {}", node.getNodeName());
      cluster.startJettySolrRunner(node, true);
      log.info("STARTED {}", node.getNodeName());
      cluster.waitForActiveCollection(
          COLLECTION, 120, TimeUnit.SECONDS, numShards, numShards * numReplicas);
      // Let some traffic run against the fully-recovered cluster before the next restart
      load.awaitRequests(numQueryThreads);
    }

    // Prompt traffic-threads to stop; give up after 10s
    load.stop();
    for (Future<?> f : queryThreads) {
      f.get(10, TimeUnit.SECONDS);
    }

    log.info("Completed {} requests, {} failed", load.requests.get(), load.failures.size());
    assertTrue("No requests were made", load.requests.get() > 0);
    assertTrue(
        "Requests failed or had partial results during rolling restart: " + load.failures,
        load.failures.isEmpty());
  }

  /**
   * Triggers background query traffic via CloudSolrClient, recording any request that is not a
   * clean, complete success.
   */
  private static final class QueryLoad {
    final AtomicLong requests = new AtomicLong();
    final Queue<String> failures = new ConcurrentLinkedQueue<>();
    private volatile boolean stopped = false;

    void stop() {
      stopped = true;
    }

    /** Blocks until at least {@code count} more requests have completed. */
    void awaitRequests(long count) throws InterruptedException {
      final long target = requests.get() + count;
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
      while (requests.get() < target) {
        assertTrue("Timed out waiting for query traffic", System.nanoTime() < deadline);
        Thread.sleep(50);
      }
    }

    void run(CloudSolrClient client, List<SolrInputDocument> docs, Random rand) {
      while (!stopped) {
        final SolrInputDocument doc = docs.get(rand.nextInt(docs.size()));
        final String q =
            switch (rand.nextInt(3)) {
              case 0 -> "id:" + doc.getFieldValue("id");
              case 1 -> FIELD_1 + ":" + doc.getFieldValue(FIELD_1);
              default -> "*:*";
            };
        try {
          final QueryResponse rsp =
              client.query(COLLECTION, new ModifiableSolrParams().set("q", q).set("rows", "10"));
          if (rsp.getStatus() != 0) {
            failures.add(
                "q=" + q + " header=" + rsp.getResponseHeader() + " response=" + rsp.getResponse());
          } else if (isPartial(rsp)) {
            failures.add("q=" + q + " returned partialResults");
          }
        } catch (Exception e) {
          log.warn("Query failed: {}", q, e);
          failures.add("q=" + q + " threw " + e);
        }
        requests.incrementAndGet();
      }
    }

    private static boolean isPartial(QueryResponse rsp) {
      final Object partial = rsp.getResponseHeader().get(CommonParams.PARTIAL_RESULTS);
      return partial != null && Boolean.parseBoolean(partial.toString());
    }
  }

  private static void createCollectionForTest() throws Exception {
    final CloudSolrClient cloudClient = cluster.getSolrClient();
    assertTrue(
        CollectionAdminRequest.createCollection(COLLECTION, "_default", numShards, numReplicas)
            .process(cloudClient)
            .isSuccess());
    cluster.waitForActiveCollection(COLLECTION, numShards, numShards * numReplicas);
  }

  private static void populateTestCollection(int numDocs) throws Exception {
    final CloudSolrClient cloudClient = cluster.getSolrClient();
    docs = new ArrayList<>(numDocs);
    for (int i = 0; i < numDocs; i++) {
      docs.add(
          new SolrInputDocument(
              "id",
              "doc" + i,
              FIELD_1,
              TestUtil.randomSimpleString(random(), 3, 10),
              FIELD_2,
              TestUtil.randomSimpleString(random(), 3, 10)
                  + " "
                  + TestUtil.randomSimpleString(random(), 3, 10)));
    }
    cloudClient.add(COLLECTION, docs);
    cloudClient.commit(COLLECTION);
  }
}
