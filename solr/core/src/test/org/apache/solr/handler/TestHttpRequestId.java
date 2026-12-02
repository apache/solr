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
package org.apache.solr.handler;

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.LogLevel;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.slf4j.MDC;

@LogLevel("org.apache.solr.client.solrj.jetty.HttpJettySolrClient=DEBUG")
public class TestHttpRequestId extends SolrTestCaseJ4 {

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void beforeTest() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection().withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
  }

  @Test
  public void mdcContextTest() {
    String collection = DEFAULT_TEST_COLLECTION_NAME;
    BlockingQueue<Runnable> workQueue = new SynchronousQueue<>(false);
    setupClientAndRun(collection, workQueue, 0, false);
  }

  @Test
  public void mdcContextFailureTest() {
    String collection = "doesnotexist";
    BlockingQueue<Runnable> workQueue = new SynchronousQueue<>(false);
    setupClientAndRun(collection, workQueue, 0, true);
  }

  @Test
  public void mdcContextTest2() {
    String collection = DEFAULT_TEST_COLLECTION_NAME;
    BlockingQueue<Runnable> workQueue = new ArrayBlockingQueue<>(10, false);
    setupClientAndRun(collection, workQueue, 3, false);
  }

  @Test
  public void mdcContextFailureTest2() {
    String collection = "doesnotexist";
    BlockingQueue<Runnable> workQueue = new ArrayBlockingQueue<>(10, false);
    setupClientAndRun(collection, workQueue, 3, true);
  }

  @SuppressForbidden(reason = "We need to use log4J2 classes directly to test MDC impacts")
  private void setupClientAndRun(
      String collection,
      BlockingQueue<Runnable> workQueue,
      int corePoolSize,
      boolean expectFailure) {
    final String key = "mdcContextTestKey" + System.nanoTime();
    final String value = "TestHttpRequestId" + System.nanoTime();

    try (LogListener reqLog =
        LogListener.debug(HttpJettySolrClient.class).substring("response processing")) {
      // client setup needs to be same as HttpShardHandlerFactory
      ThreadPoolExecutor commExecutor =
          new ExecutorUtil.MDCAwareThreadPoolExecutor(
              corePoolSize,
              Integer.MAX_VALUE,
              1,
              TimeUnit.SECONDS,
              workQueue,
              new SolrNamedThreadFactory("httpShardExecutor"),
              false);
      CompletableFuture<NamedList<Object>> cf;
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .withDefaultCollection(collection)
              .withExecutor(commExecutor)
              .build()) {
        MDC.put(key, value);
        cf =
            client
                .requestAsync(new QueryRequest(), null)
                .whenComplete((nl, e) -> assertEquals(value, MDC.get(key)));
      } finally {
        ExecutorUtil.shutdownAndAwaitTermination(commExecutor);
        MDC.remove(key);
      }

      try {
        cf.get(1, TimeUnit.MINUTES);
        assertFalse("expected request to fail", expectFailure);
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        fail("interrupted");
      } catch (TimeoutException te) {
        fail("timeout");
      } catch (ExecutionException ee) {
        assertTrue("unexpected failure: " + ee, expectFailure);
      }

      // expecting 2 events: success|failed, completed
      Queue<LogEvent> reqLogQueue = reqLog.getQueue();
      assertEquals(2, reqLogQueue.size());
      while (!reqLogQueue.isEmpty()) {
        var reqEvent = reqLogQueue.poll();
        assertEquals(value, reqEvent.getContextData().getValue(key));
      }
    }
  }
}
