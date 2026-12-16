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
package org.apache.solr.update;

import static org.apache.solr.SolrTestCaseJ4.DEFAULT_TEST_COLLECTION_NAME;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.core.SolrCore;
import org.apache.solr.index.NoMergePolicyFactory;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.RefCounted;
import org.junit.BeforeClass;
import org.junit.ClassRule;

/**
 * In-place updates on a core whose {@code <indexConfig>} enables doc-values overlays write sparse
 * overlays, and every read path sees the updated values, before and after the core is reloaded from
 * disk.
 */
public class DocValuesOverlaysTest extends SolrTestCase {

  private static final String FIELD = "inplace_updatable_int";
  private static final int MAX_OVERLAYS = 4;

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    solrTestRule.startSolr(SolrTestCaseJ4.TEST_HOME());
    SolrTestCaseJ4.newRandomConfig();
    System.setProperty("solr.tests.maxDocValuesOverlays", String.valueOf(MAX_OVERLAYS));
    // one segment that no merge flattens, so an update of a few documents stays a sparse overlay
    System.setProperty("solr.tests.mergePolicyFactory", NoMergePolicyFactory.class.getName());
    System.setProperty("solr.tests.maxBufferedDocs", "100000");
    System.setProperty("solr.tests.ramBufferSizeMB", "100");
    solrTestRule
        .newCollection()
        .withConfigSet(SolrTestCaseJ4.TEST_COLL1_CONF())
        .withConfigFile("solrconfig-tlog.xml")
        .withSchemaFile("schema-inplace-updates.xml")
        .create();
  }

  public void testInPlaceUpdatesWriteOverlays() throws Exception {
    SolrClient client = solrTestRule.getSolrClient();
    try (SolrCore core = solrTestRule.getCoreContainer().getCore(DEFAULT_TEST_COLLECTION_NAME)) {
      RefCounted<IndexWriter> writer = core.getSolrCoreState().getIndexWriter(core);
      try {
        assertEquals(MAX_OVERLAYS, writer.get().getConfig().getMaxDocValuesOverlays());
      } finally {
        writer.decref();
      }
    }

    int numDocs = atLeast(100);
    Map<String, Integer> expected = new HashMap<>();
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < numDocs; i++) {
      String id = String.valueOf(i);
      int value = random().nextInt(1000);
      expected.put(id, value);
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", id);
      doc.addField(FIELD, value);
      docs.add(doc);
    }
    client.add(docs);
    client.commit();
    assertFalse(committedOverlays());

    int rounds = MAX_OVERLAYS + 2; // enough to make Lucene fold the overlays at least once
    for (int round = 0; round < rounds; round++) {
      List<SolrInputDocument> updates = new ArrayList<>();
      for (int j = 0; j < 1 + random().nextInt(numDocs / 10); j++) {
        String id = String.valueOf(random().nextInt(numDocs));
        int value = random().nextInt(1000);
        expected.put(id, value);
        SolrInputDocument update = new SolrInputDocument();
        update.addField("id", id);
        update.addField(FIELD, Map.of("set", value));
        updates.add(update);
      }
      client.add(updates);
      client.commit();
      assertTrue("round " + round + " wrote no overlay", committedOverlays());
      assertValues(client, expected);
    }

    solrTestRule.getCoreContainer().reload(DEFAULT_TEST_COLLECTION_NAME);
    assertValues(client, expected);
  }

  /** Checks every document's value, and that a sort on the field orders by those values. */
  private static void assertValues(SolrClient client, Map<String, Integer> expected)
      throws Exception {
    SolrQuery query = new SolrQuery("*:*");
    query.setFields("id", FIELD);
    query.setRows(expected.size());
    query.setSort(FIELD, SolrQuery.ORDER.asc);
    query.addSort("id", SolrQuery.ORDER.asc);
    SolrDocumentList results = client.query(query).getResults();
    assertEquals(expected.size(), results.getNumFound());

    List<String> expectedOrder = new ArrayList<>(expected.keySet());
    expectedOrder.sort(
        Comparator.comparing((String id) -> expected.get(id))
            .thenComparing(Comparator.naturalOrder()));
    List<String> actualOrder = new ArrayList<>();
    for (SolrDocument doc : results) {
      String id = (String) doc.getFieldValue("id");
      assertEquals("value of " + id, expected.get(id), doc.getFieldValue(FIELD));
      actualOrder.add(id);
    }
    assertEquals(expectedOrder, actualOrder);
  }

  private static boolean committedOverlays() throws Exception {
    try (SolrCore core = solrTestRule.getCoreContainer().getCore(DEFAULT_TEST_COLLECTION_NAME)) {
      return core.withSearcher(
          searcher -> {
            SegmentInfos infos = SegmentInfos.readLatestCommit(searcher.getRawReader().directory());
            for (SegmentCommitInfo info : infos) {
              if (info.hasDocValuesOverlays()) {
                return true;
              }
            }
            return false;
          });
    }
  }
}
