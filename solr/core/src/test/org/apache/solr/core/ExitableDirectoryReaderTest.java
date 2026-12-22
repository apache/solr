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
package org.apache.solr.core;

import java.util.Map;
import java.util.Set;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.schema.SimilarityFactory;
import org.apache.solr.search.CallerSpecificQueryLimit;
import org.apache.solr.util.QueryLimitsTestInjectionRule;
import org.apache.solr.util.TestInjection;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

public class ExitableDirectoryReaderTest extends SolrTestCaseJ4 {
  static final int NUM_DOCS = 100;
  static final String assertionString = "/response/numFound==" + NUM_DOCS;
  static final String failureAssertionString = "/responseHeader/partialResults==true]";

  public static void createIndex() {
    for (int i = 0; i < NUM_DOCS; i++) {
      assertU(
          adoc(
              "id",
              Integer.toString(i),
              "name",
              "a" + i + " b" + i + " c" + i + " d" + i + " e" + i));
      if (random().nextInt(NUM_DOCS) == 0) {
        assertU(commit()); // sometimes make multiple segments
      }
    }
    assertU(commit());
  }

  @BeforeClass
  public static void beforeClass() throws Exception {
    QueryLimitsTestInjectionRule.disable();
  }

  @After
  public void tearDownCore() {
    deleteCore();
    TestInjection.reset();
  }

  @Test
  public void testExitableDirectoryReader() throws Exception {
    initCore("solrconfig-delaying-component.xml", "schema_latest.xml");
    createIndex();

    // create a limit that will not trip but will report calls to shouldExit()
    // NOTE: we need to use the inner class name to capture the calls
    String callerExpr = "ExitableTermsEnum:-1";
    CallerSpecificQueryLimit queryLimit = new CallerSpecificQueryLimit(Set.of(callerExpr));
    TestInjection.queryTimeout = queryLimit;
    String q = "name:a*";
    assertJQ(req("q", q), assertionString);
    Map<String, Integer> callCounts = queryLimit.getCallerMatcher().getCallCounts();
    assertTrue(
        "there should be some calls from ExitableTermsEnum: " + callCounts,
        callCounts.get(callerExpr) > 0);

    // check that the limits are tripped in ExitableDirectoryReader if it's in use
    int maxCount = random().nextInt(10) + 1;
    callerExpr = "ExitableTermsEnum:" + maxCount;
    queryLimit = new CallerSpecificQueryLimit(Set.of(callerExpr));
    TestInjection.queryTimeout = queryLimit;
    // avoid using the cache
    q = "name:b*";
    assertJQ(req("q", q), failureAssertionString);
    callCounts = queryLimit.getCallerMatcher().getCallCounts();
    assertTrue(
        "there should be at least " + maxCount + " calls from ExitableTermsEnum: " + callCounts,
        callCounts.get(callerExpr) >= maxCount);
  }

  /** Indexes docs with num_i equal to the id, in two segments: ids 0-49, then ids 50-99. */
  private static void createTwoSegmentIndex() {
    for (int i = 0; i < NUM_DOCS; i++) {
      assertU(adoc("id", Integer.toString(i), "num_i", Integer.toString(i)));
      if (i == NUM_DOCS / 2 - 1) {
        assertU(commit());
      }
    }
    assertU(commit());
  }

  /**
   * Without a reranker, a limit reached while the main query reads doc values returns partial
   * results with no documents: QueryComponent drops the documents collected before the limit.
   */
  @Test
  public void testDocValuesLimitWhileCollecting() throws Exception {
    initCore("solrconfig-delaying-component.xml", "schema_latest.xml");
    createTwoSegmentIndex();
    String[] params = {"q", "{!cache=false}*:*", "sort", "num_i desc", "fl", "id", "rows", "5"};
    assertJQ(req(params), assertionString, "/response/docs/[0]/id=='99'");

    // the doc values check in the first segment passes; the one in the second segment trips
    CallerSpecificQueryLimit queryLimit =
        new CallerSpecificQueryLimit(Set.of("ExitableFilterAtomicReader:1"));
    TestInjection.queryTimeout = queryLimit;
    assertJQ(req(params), "/responseHeader/partialResults==true", "/response/numFound==0");
    assertFalse(
        "the limit should have tripped in ExitableDirectoryReader",
        queryLimit.getCallerMatcher().getTrippedBy().isEmpty());

    assertJQ(
        req(params, "partialResults", "false"),
        "/responseHeader/partialResults=='omitted'",
        "/response/numFound==0");
  }

  /**
   * A limit reached while the rerank query reads doc values returns partial results with no
   * documents, as without a reranker, instead of an error.
   */
  @Test
  public void testDocValuesLimitWhileReRanking() throws Exception {
    initCore("solrconfig-delaying-component.xml", "schema_latest.xml");
    createTwoSegmentIndex();
    // the main query reads no doc values, so only the rerank query reaches the limit
    CallerSpecificQueryLimit queryLimit =
        new CallerSpecificQueryLimit(Set.of("ExitableFilterAtomicReader"));
    TestInjection.queryTimeout = queryLimit;
    String[] params = {
      "q", "*:*",
      "rq", "{!rerank reRankQuery=$rqq reRankDocs=10}",
      "rqq", "{!func}field(num_i)",
      "fl", "id",
      "rows", "5"
    };
    assertJQ(req(params), "/responseHeader/partialResults==true", "/response/numFound==0");
    assertFalse(
        "the limit should have tripped in ExitableDirectoryReader",
        queryLimit.getCallerMatcher().getTrippedBy().isEmpty());

    assertJQ(
        req(params, "partialResults", "false"),
        "/responseHeader/partialResults=='omitted'",
        "/response/numFound==0");
  }

  /**
   * Checks that a custom {@link Similarity} configured on the core is honored when scoring with
   * query limits enabled (Regression test for SOLR-18305).
   */
  @Test
  public void testCustomSimilarity() throws Exception {
    System.setProperty("solr.similarity", DummySimilarityFactory.class.getName());
    initCore("solrconfig-minimal.xml", "schema-tiny.xml");

    assertU(adoc("id", "1", "aaa_t", "a1"));
    assertU(commit());

    // Check the dummy similarity is used as expected with no query limits.
    // The returned doc has score 42.0, in both the result and the debug explanation plan.
    String q = "aaa_t:a1";
    assertQ(
        req("q", q, "fl", "id,score", "debug", "results"),
        "//result[@numFound = '1']",
        "//result/doc[1]/float[@name='score'][.='42.0']",
        "//lst[@name='debug']/lst[@name='explain']/str[@name='1'][contains(text(),'DummySimilarity')]",
        "//lst[@name='debug']/lst[@name='explain']/str[@name='1'][contains(text(),'42.0 = score')]");

    // Similar assertion as before, the only difference is we add a query limit with parameter
    // 'timeAllowed=xxx'
    assertQ(
        req("q", q, "fl", "id,score", "debug", "results", "timeAllowed", "60000"),
        "//result[@numFound = '1']",
        "//result/doc[1]/float[@name='score'][.='42.0']",
        "//lst[@name='debug']/lst[@name='explain']/str[@name='1'][contains(text(),'DummySimilarity')]",
        "//lst[@name='debug']/lst[@name='explain']/str[@name='1'][contains(text(),'42.0 = score')]");
  }

  public static class DummySimilarityFactory extends SimilarityFactory {
    public static class DummySimilarity extends Similarity {
      @Override
      public SimScorer scorer(
          float boost, CollectionStatistics collectionStats, TermStatistics... termStats) {
        return new Similarity.SimScorer() {
          @Override
          public float score(float freq, long norm) {
            return 42f;
          }
        };
      }
    }

    @Override
    public Similarity getSimilarity() {
      return new DummySimilarity();
    }
  }
}
