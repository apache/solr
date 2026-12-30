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
package org.apache.solr.handler.export;

import java.util.List;
import java.util.stream.IntStream;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.json.CanonicalJsonResponseParser;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.index.NoMergePolicyFactory;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.ExternalPaths;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests that {@code /export} returns all matching documents if the search uses several slices. */
public class TestExportWriterMultiThreaded extends SolrTestCase {

  // Lucene puts at most 5 segments in a slice
  private static final int NUM_SEGMENTS = 7;
  private static final int DOCS_PER_SEGMENT = 3;
  private static final int NUM_DOCS = NUM_SEGMENTS * DOCS_PER_SEGMENT;

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    SolrTestCaseJ4.newRandomConfig();
    System.setProperty("solr.tests.mergePolicyFactory", NoMergePolicyFactory.class.getName());
    solrTestRule.startSolr(
        solrTestRule
            .newNodeConfigBuilder(createTempDir())
            .setIndexSearcherExecutorThreads(4)
            .build());
    solrTestRule
        .newCollection()
        .withConfigSet(
            ExternalPaths.SOURCE_HOME.resolve("core/src/test-files/solr/collection1/conf"))
        .withConfigFile("solrconfig-sortingresponse.xml")
        .withSchemaFile("schema-sortingresponse.xml")
        .create();

    SolrClient client = solrTestRule.getSolrClient();
    for (int i = 0; i < NUM_DOCS; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", String.valueOf(i));
      doc.addField("intdv", i);
      client.add(doc);
      if ((i + 1) % DOCS_PER_SEGMENT == 0) {
        client.commit();
      }
    }
    try (SolrCore core = solrTestRule.getCoreContainer().getCore("collection1")) {
      core.withSearcher(
          searcher -> {
            assertEquals(NUM_SEGMENTS, searcher.getTopReaderContext().leaves().size());
            assertTrue("Expected several slices", searcher.getSlices().length > 1);
            return null;
          });
    }
  }

  @Test
  public void testSingleThreaded() throws Exception {
    assertExportsAll(false);
  }

  @Test
  public void testMultiThreaded() throws Exception {
    assertExportsAll(true);
  }

  /** The other slices, which match nothing, must not hide the only match. */
  @Test
  public void testMultiThreadedMatchInOneSlice() throws Exception {
    for (int i = 0; i < NUM_DOCS; i++) {
      assertExports("id:" + i, true, List.of(String.valueOf(i)));
    }
  }

  private static void assertExportsAll(boolean multiThreaded) throws Exception {
    assertExports(
        "*:*", multiThreaded, IntStream.range(0, NUM_DOCS).mapToObj(String::valueOf).toList());
  }

  private static void assertExports(String q, boolean multiThreaded, List<String> expectedIds)
      throws Exception {
    SolrQuery query = new SolrQuery(q);
    query.setRequestHandler("/export");
    query.setFields("id");
    query.setSort("intdv", SolrQuery.ORDER.asc);
    query.set(CommonParams.MULTI_THREADED, multiThreaded);
    // ignored by the export, but not by the search
    query.setRows(TestUtil.nextInt(random(), 1, 2 * NUM_DOCS));
    QueryRequest request = new QueryRequest(query);
    request.setResponseParser(new CanonicalJsonResponseParser());
    SolrDocumentList docs = request.process(solrTestRule.getSolrClient()).getResults();
    List<Object> ids = docs.stream().map(doc -> doc.getFieldValue("id")).toList();
    assertEquals(q, expectedIds, ids);
    assertEquals(q, expectedIds.size(), docs.getNumFound());
  }
}
