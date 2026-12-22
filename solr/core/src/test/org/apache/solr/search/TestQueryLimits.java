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
package org.apache.solr.search;

import java.util.Map;
import java.util.Set;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.ShardParams;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.util.TestInjection;
import org.apache.solr.util.ThreadCpuTimer;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

public class TestQueryLimits extends SolrCloudTestCase {

  private static final String COLLECTION = "test";

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty(ThreadCpuTimer.ENABLE_CPU_TIME, "true");
    configureCluster(4).addConfig("conf", configset("exitable-directory")).configure();
    SolrClient solrClient = cluster.getSolrClient();
    CollectionAdminRequest.Create create =
        CollectionAdminRequest.createCollection(COLLECTION, "conf", 3, 2);
    create.process(solrClient);
    waitForState("active", COLLECTION, clusterShape(3, 6));
    for (int j = 0; j < 100; j++) {
      solrClient.add(
          COLLECTION,
          sdoc(
              "id",
              "id-" + j,
              "val_i",
              j % 5,
              "num",
              j,
              "text",
              TestUtil.randomHtmlishString(random(), 100)));
    }
    solrClient.commit(COLLECTION);
  }

  @After
  public void teardown() {
    TestInjection.queryTimeout = null;
  }

  // TODO: add more tests and better assertions once SOLR-17151 / SOLR-17158 is done
  @Test
  public void testQueryLimits() throws Exception {
    SolrClient solrClient = cluster.getSolrClient();
    QueryResponse rsp = solrClient.query(COLLECTION, params("q", "*:*"));
    assertNull("should have full results", rsp.getHeader().get("partialResults"));

    String[] matchingExprTests =
        new String[] {
          "SearchHandler",
          "SearchHandler.handleRequestBody",
          "QueryComponent",
          "QueryComponent.process",
          "TimeLimitingBulkScorer.score",
          "FacetComponent.process:2"
        };
    for (String matchingExpr : matchingExprTests) {
      CallerSpecificQueryLimit limit = new CallerSpecificQueryLimit(Set.of(matchingExpr));
      TestInjection.queryTimeout = limit;
      rsp =
          solrClient.query(
              COLLECTION,
              params(
                  "q",
                  "id:*",
                  "sort",
                  "id asc",
                  "facet",
                  "true",
                  "facet.field",
                  "val_i",
                  "multiThreaded",
                  "false"));
      assertNotNull(
          "should have partial results for expr " + matchingExpr,
          rsp.getHeader().get("partialResults"));
      assertFalse("should have trippedBy info", limit.getCallerMatcher().getTrippedBy().isEmpty());
      assertTrue(
          "expected result to start with "
              + matchingExpr
              + " but was "
              + limit.getCallerMatcher().getTrippedBy(),
          limit.getCallerMatcher().getTrippedBy().iterator().next().startsWith(matchingExpr));
      Map<String, Integer> callCounts = limit.getCallerMatcher().getCallCounts();
      assertTrue("call count should be > 0", callCounts.get(matchingExpr) > 0);
    }
  }

  @Test
  public void testAdjustShardRequestLimits() throws Exception {
    SolrClient solrClient = cluster.getSolrClient();
    String timeAllowed = "10000"; // ms - generous; must complete fully even on slow CI
    ModifiableSolrParams params =
        params(
            "q",
            "id:*",
            "cache",
            "false",
            "group",
            "true",
            "group.field",
            "val_i",
            "timeAllowed",
            timeAllowed,
            "sleep",
            "100");
    QueryResponse rsp = solrClient.query(COLLECTION, params);
    assertNull("should have full results: " + rsp.jsonStr(), rsp.getHeader().get("partialResults"));

    // reduce timeAllowed to force partial results
    params.set("timeAllowed", "100");
    // pretend this is a request with some time already used
    params.set(TimeAllowedLimit.USED_PARAM, "60");
    // set a high skew to trigger skipping shard requests
    params.set(TimeAllowedLimit.INFLIGHT_PARAM, "50");
    QueryResponse rsp1 = solrClient.query(COLLECTION, params);
    assertNotNull(
        "should have partial results: " + rsp1.jsonStr(), rsp1.getHeader().get("partialResults"));
    assertEquals(
        "partialResults should be true", "true", rsp1.getHeader().get("partialResults").toString());
    assertTrue(
        "partialResultsDetails should contain 'skipped':" + rsp1.jsonStr(),
        rsp1.getHeader().get("partialResultsDetails").toString().contains("skipped"));

    params.set(CommonParams.PARTIAL_RESULTS, false);
    QueryResponse rsp2 = solrClient.query(COLLECTION, params);
    assertNotNull(
        "should have partial results: " + rsp2.jsonStr(), rsp2.getHeader().get("partialResults"));
    assertEquals(
        "partialResults should be omitted: " + rsp2.jsonStr(),
        "omitted",
        rsp2.getHeader().get("partialResults").toString());
    assertTrue(
        "partialResultsDetails should contain 'skipped': " + rsp2.jsonStr(),
        rsp2.getHeader().get("partialResultsDetails").toString().contains("skipped"));
  }

  @Test
  public void testQueryLimitOnOneShard() throws Exception {
    SolrClient solrClient = cluster.getSolrClient();
    long shard1Docs =
        solrClient
            .query(COLLECTION, params("q", "*:*", "rows", "0", "shards", "shard1"))
            .getResults()
            .getNumFound();
    // a plain query reaches the limit while sorting reads doc values, a re-ranked query while
    // rescoring
    Map<String, ModifiableSolrParams> queries =
        Map.of(
            "ExitableFilterAtomicReader",
            params("q", "id:*", "sort", "num desc"),
            "ReRankCollector.topDocs",
            params(
                "q",
                "id:*",
                "rq",
                "{!rerank reRankQuery=$rqq reRankDocs=1000}",
                "rqq",
                "{!func}field(num)"));
    for (Map.Entry<String, ModifiableSolrParams> query : queries.entrySet()) {
      for (boolean tolerant : new boolean[] {false, true}) {
        TestInjection.queryTimeout =
            new ShardQueryLimit("shard1", new CallerSpecificQueryLimit(Set.of(query.getKey())));
        ModifiableSolrParams params = new ModifiableSolrParams(query.getValue());
        params.set("fl", "id,num");
        params.set("rows", 10);
        params.set("multiThreaded", false);
        params.set(ShardParams.SHARDS_TOLERANT, tolerant);
        QueryResponse rsp = solrClient.query(COLLECTION, params);
        String msg = query.getKey() + " shards.tolerant=" + tolerant + ": " + rsp.jsonStr();
        assertEquals(msg, "true", String.valueOf(rsp.getHeader().get("partialResults")));
        // shard1 returns no documents; the other shards return theirs
        assertEquals(msg, 100 - shard1Docs, rsp.getResults().getNumFound());
        assertEquals(msg, 10, rsp.getResults().size());
        int previous = Integer.MAX_VALUE;
        for (int num : rsp.getResults().stream().map(d -> (Integer) d.get("num")).toList()) {
          assertTrue(msg, num < previous);
          previous = num;
        }
      }
    }
  }

  @Test
  public void testReRankQueryLimitOnAllShards() throws Exception {
    SolrClient solrClient = cluster.getSolrClient();
    for (boolean tolerant : new boolean[] {false, true}) {
      TestInjection.queryTimeout = new CallerSpecificQueryLimit(Set.of("ReRankCollector.topDocs"));
      // reRankDocs differs from testQueryLimitOnOneShard, so no shard reuses a cached result
      QueryResponse rsp =
          solrClient.query(
              COLLECTION,
              params(
                  "q",
                  "id:*",
                  "rq",
                  "{!rerank reRankQuery=$rqq reRankDocs=500}",
                  "rqq",
                  "{!func}field(num)",
                  "fl",
                  "id",
                  "multiThreaded",
                  "false",
                  ShardParams.SHARDS_TOLERANT,
                  String.valueOf(tolerant)));
      String msg = "shards.tolerant=" + tolerant + ": " + rsp.jsonStr();
      assertEquals(msg, "true", String.valueOf(rsp.getHeader().get("partialResults")));
      assertEquals(msg, 0, rsp.getResults().getNumFound());
    }
  }

  /** Applies a limit only to the requests served by one shard. */
  private static class ShardQueryLimit implements QueryLimit {
    private final String shard;
    private final QueryLimit delegate;

    ShardQueryLimit(String shard, QueryLimit delegate) {
      this.shard = shard;
      this.delegate = delegate;
    }

    @Override
    public boolean shouldExit() {
      SolrRequestInfo info = SolrRequestInfo.getRequestInfo();
      return info != null
          && shard.equals(
              info.getReq().getCore().getCoreDescriptor().getCloudDescriptor().getShardId())
          && delegate.shouldExit();
    }

    @Override
    public Object currentValue() {
      return delegate.currentValue();
    }
  }
}
