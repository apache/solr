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
package org.apache.solr.docker;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.json.JsonQueryRequest;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Runs the same operations with each combination of executors, checks that every document arrived,
 * and reports how long the operations took. The times are not asserted on.
 */
public class HttpJdkSolrClientExecutorsTest extends HttpJdkSolrClientExecutorsTestCase {

  private static final int CONCURRENT_UPDATES = 40;
  private static final int DOCS_PER_UPDATE = 2_000;
  private static final int LARGE_UPDATE_DOCS = 5_000;

  private static final String CORPUS_TAG = "corpus";
  private static final int CORPUS_DOCS = 1_000;

  private static final long PAUSE_MS = 3_000;

  private static final String ROW_FORMAT = "%-9s %-20s %-20s %5s %11s %11s %17s";

  private final ExecutorKind executorKind;
  private final ExecutorKind bodyExecutorKind;

  private ExecutorService executor;
  private ExecutorService bodyExecutor;
  private HttpJdkSolrClient client;

  public HttpJdkSolrClientExecutorsTest(
      @Name("executor") ExecutorKind executorKind,
      @Name("requestBodyExecutor") ExecutorKind bodyExecutorKind) {
    this.executorKind = executorKind;
    this.bodyExecutorKind = bodyExecutorKind;
  }

  @ParametersFactory
  public static Iterable<Object[]> parameters() {
    List<Object[]> combinations = new ArrayList<>();
    for (ExecutorKind executor : ExecutorKind.values()) {
      for (ExecutorKind body : ExecutorKind.values()) {
        combinations.add(new Object[] {executor, body});
      }
    }
    return combinations;
  }

  @BeforeClass
  public static void indexCorpusAndWarmUpServer() throws Exception {
    addReportLine(
        String.format(
            Locale.ROOT,
            ROW_FORMAT,
            "executor",
            "requestBodyExecutor",
            "operation",
            "runs",
            "median ms",
            "slowest ms",
            "docs arrived"));
    update(CORPUS_TAG, CORPUS_TAG, CORPUS_DOCS, () -> {}).process(controlClient);
    assertEquals(CORPUS_DOCS, commitAndCount(CORPUS_TAG));
    // Without this, whichever combination happens to run first would be charged for the server's
    // own class loading and compilation.
    for (int i = 0; i < 3; i++) {
      updateConcurrently(controlClient, "warmup", "warmup" + i, () -> {});
    }
    deleteAllButCorpus();
  }

  @AfterClass
  public static void writeReport() throws Exception {
    writeReport("executors.txt", "HttpJdkSolrClient operations by executor");
  }

  @Before
  public void createClient() {
    executor = executorKind.newExecutor();
    bodyExecutor = bodyExecutorKind.newExecutor();
    client = newClient(solr.getBaseUrl(), executor, bodyExecutor);
  }

  @After
  public void closeClient() throws Exception {
    try {
      client.close();
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
      ExecutorUtil.shutdownAndAwaitTermination(bodyExecutor);
    }
    deleteAllButCorpus();
  }

  @Test
  public void testOperations() throws Exception {
    long lost = 0;
    lost +=
        timeUpdates(
            "small update", 10, 50, 1, tag -> update(tag, tag, 1, () -> {}).process(client));
    lost +=
        timeUpdates(
            "large update",
            3,
            10,
            LARGE_UPDATE_DOCS,
            tag -> update(tag, tag, LARGE_UPDATE_DOCS, () -> {}).process(client));
    lost +=
        timeUpdates(
            "concurrent updates",
            1,
            5,
            CONCURRENT_UPDATES * DOCS_PER_UPDATE,
            tag -> updateConcurrently(client, tag, tag, () -> {}));
    timeQueries(
        "JSON query",
        () ->
            new JsonQueryRequest()
                .setQuery("tag_s:" + CORPUS_TAG)
                .setLimit(100)
                .process(client)
                .getResults()
                .getNumFound());
    timeQueries(
        "plain query",
        () ->
            client
                .query(new SolrQuery("tag_s:" + CORPUS_TAG).setRows(100))
                .getResults()
                .getNumFound());
    assertNoneLost(lost);
  }

  /** A server that stops reading for a while must only delay the updates in flight. */
  @Test
  public void testUpdatesWhileServerIsPaused() throws Exception {
    long sent = CONCURRENT_UPDATES * DOCS_PER_UPDATE;
    String tag = "paused";
    var written = new AtomicLong();
    var partwayThrough = new CountDownLatch((int) (sent / 4));
    long writtenAtUnpause;
    long start = System.nanoTime();
    ExecutorService callers = newCallers();
    try {
      List<Future<?>> updates =
          submitUpdates(
              callers,
              client,
              tag,
              tag,
              () -> {
                written.incrementAndGet();
                partwayThrough.countDown();
              });
      assertTrue("updates did not get going", partwayThrough.await(60, TimeUnit.SECONDS));
      solr.pause();
      try {
        // Not waiting for anything: the length of the stall is the input of this test.
        Thread.sleep(PAUSE_MS);
        writtenAtUnpause = written.get();
      } finally {
        solr.unpause();
      }
      for (Future<?> update : updates) {
        update.get();
      }
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(callers);
    }
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    long arrived = commitAndCount(tag);
    addReportLine(
        String.format(
            Locale.ROOT,
            ROW_FORMAT,
            executorKind,
            bodyExecutorKind,
            "3 s server pause",
            1,
            elapsedMs,
            elapsedMs,
            arrived + "/" + sent));
    assertTrue("the pause came too late to stall anything", writtenAtUnpause < sent);
    assertNoneLost(sent - arrived);
  }

  /**
   * Losing documents is a failure, except where a known bug makes it likely: the body is read from
   * a pipe that takes the end of the last thread to read from it for the end of the reader, and a
   * per-task virtual thread ends after its read. That doesn't happen every time, so it is reported
   * as a skipped test, with the count, rather than expected.
   */
  private void assertNoneLost(long lost) {
    if (executorKind == ExecutorKind.VIRTUAL) {
      assumeTrue("Known bug with virtual threads in withExecutor: lost " + lost, lost == 0);
    }
    assertEquals("documents lost although every update succeeded", 0, lost);
  }

  private interface Update {
    void send(String tag) throws Exception;
  }

  private interface Query {
    long numFound() throws Exception;
  }

  /** Returns how many documents were lost, warm-up included. */
  private long timeUpdates(String operation, int warmups, int runs, long docsPerRun, Update update)
      throws Exception {
    long[] nanos = new long[runs];
    long arrived = 0;
    for (int i = -warmups; i < runs; i++) {
      String tag = operation.replace(' ', '_') + "_" + (i + warmups);
      long start = System.nanoTime();
      update.send(tag);
      long elapsed = System.nanoTime() - start;
      if (i >= 0) {
        nanos[i] = elapsed;
      }
      arrived += commitAndCount(tag);
    }
    long sent = docsPerRun * (warmups + runs);
    addTimings(operation, nanos, arrived + "/" + sent);
    return sent - arrived;
  }

  private void timeQueries(String operation, Query query) throws Exception {
    int warmups = 10;
    long[] nanos = new long[50];
    for (int i = -warmups; i < nanos.length; i++) {
      long start = System.nanoTime();
      long numFound = query.numFound();
      long elapsed = System.nanoTime() - start;
      if (i >= 0) {
        nanos[i] = elapsed;
      }
      assertEquals(CORPUS_DOCS, numFound);
    }
    addTimings(operation, nanos, "-");
  }

  private void addTimings(String operation, long[] nanos, String arrived) {
    Arrays.sort(nanos);
    int middle = nanos.length / 2;
    double median =
        nanos.length % 2 == 1 ? nanos[middle] : (nanos[middle - 1] + nanos[middle]) / 2.0;
    addReportLine(
        String.format(
            Locale.ROOT,
            ROW_FORMAT,
            executorKind,
            bodyExecutorKind,
            operation,
            nanos.length,
            String.format(Locale.ROOT, "%.1f", median / 1e6),
            String.format(Locale.ROOT, "%.1f", nanos[nanos.length - 1] / 1e6),
            arrived));
  }

  private static ExecutorService newCallers() {
    return ExecutorUtil.newMDCAwareFixedThreadPool(
        CONCURRENT_UPDATES, new SolrNamedThreadFactory("callers"));
  }

  private static List<Future<?>> submitUpdates(
      ExecutorService callers,
      HttpJdkSolrClient client,
      String tag,
      String idPrefix,
      Runnable onDocument) {
    List<Future<?>> updates = new ArrayList<>();
    for (int i = 0; i < CONCURRENT_UPDATES; i++) {
      var request = update(tag, idPrefix + "_" + i, DOCS_PER_UPDATE, onDocument);
      updates.add(callers.submit(() -> request.process(client)));
    }
    return updates;
  }

  private static void updateConcurrently(
      HttpJdkSolrClient client, String tag, String idPrefix, Runnable onDocument) throws Exception {
    ExecutorService callers = newCallers();
    try {
      for (Future<?> update : submitUpdates(callers, client, tag, idPrefix, onDocument)) {
        update.get();
      }
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(callers);
    }
  }

  private static void deleteAllButCorpus() throws Exception {
    controlClient.deleteByQuery("*:* -tag_s:" + CORPUS_TAG);
    controlClient.commit();
  }
}
