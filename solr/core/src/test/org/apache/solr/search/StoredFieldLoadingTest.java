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

import java.util.Set;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.Term;
import org.apache.lucene.misc.document.LazyDocument;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.ResultContext;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.BaseTestHarness;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.RefCounted;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Tests for which stored fields get loaded for glob and explicit field selection, covering the
 * standard search prefetch path and real-time get.
 */
public class StoredFieldLoadingTest extends SolrTestCase {

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  private static SolrCore core;

  @BeforeClass
  public static void beforeClass() throws Exception {
    solrTestRule.startSolr(SolrTestCaseJ4.TEST_HOME());
    SolrTestCaseJ4.newRandomConfig();
    solrTestRule.newCollection().withConfigSet(SolrTestCaseJ4.TEST_COLL1_CONF()).create();
    core =
        ((EmbeddedSolrServer) solrTestRule.getSolrClient())
            .getCoreContainer()
            .getCore(SolrTestCaseJ4.DEFAULT_TEST_COLLECTION_NAME);
  }

  @AfterClass
  public static void afterClass() {
    if (core != null) {
      core.close();
      core = null;
    }
  }

  private static SolrClient client() {
    return solrTestRule.getSolrClient();
  }

  private static SolrCore core() {
    return core;
  }

  private static ModifiableSolrParams params(String... pairs) {
    ModifiableSolrParams params = new ModifiableSolrParams();
    for (int i = 0; i < pairs.length; i += 2) {
      params.set(pairs[i], pairs[i + 1]);
    }
    if (params.get("wt") == null) {
      params.set("wt", "xml");
    }
    return params;
  }

  private static SolrQueryRequest req(String... pairs) {
    return new SolrQueryRequestBase(core(), params(pairs));
  }

  private static SolrQueryRequest req(ModifiableSolrParams params) {
    return new SolrQueryRequestBase(core(), params);
  }

  private static void addDoc(String... fields) throws Exception {
    SolrInputDocument doc = new SolrInputDocument();
    for (int i = 0; i < fields.length; i += 2) {
      doc.addField(fields[i], fields[i + 1]);
    }
    client().add(doc);
  }

  private static void commit() throws Exception {
    client().commit();
  }

  /** Runs the /get handler and checks the XML response against the given XPath tests. */
  private static void assertGet(String[] xpaths, String... pairs) throws Exception {
    try (SolrQueryRequest req = req(pairs)) {
      SolrQueryResponse rsp = new SolrQueryResponse();
      SolrCore core = core();
      core.execute(core.getRequestHandler("/get"), req, rsp);
      assertNull(rsp.getException());
      assertNull(
          BaseTestHarness.validateXPath(req.getResponseWriter().writeToString(req, rsp), xpaths));
    }
  }

  /** Runs the /select handler and checks the XML response against the given XPath tests. */
  private static void assertSelect(ModifiableSolrParams params, String... xpaths) throws Exception {
    try (SolrQueryRequest req = req(params)) {
      SolrQueryResponse rsp = new SolrQueryResponse();
      SolrCore core = core();
      core.execute(core.getRequestHandler("/select"), req, rsp);
      assertNull(rsp.getException());
      assertNull(
          BaseTestHarness.validateXPath(req.getResponseWriter().writeToString(req, rsp), xpaths));
    }
  }

  @Test
  public void testGlobRTGStoredFieldLoading() throws Exception {
    addDoc("id", "7781", "title", "keyword", "source_s", "source", "unrelated_s", "unrelated");
    commit();

    RefCounted<SolrIndexSearcher> holder = core().getRealtimeSearcher();
    try {
      SolrIndexSearcher searcher = holder.get();
      SolrDocumentFetcher fetcher = searcher.getDocFetcher();
      assertTrue(fetcher.isLazyFieldLoadingEnabled());
      int docId = searcher.getFirstMatch(new Term("id", "7781"));
      assertTrue(docId >= 0);
      for (boolean cached : new boolean[] {false, true}) {
        for (String selection : new String[] {"tit*", "title"}) {
          fetcher.getDocumentCache().clear();
          if (cached) {
            fetcher.doc(docId, Set.of("source_s"));
          }
          assertGet(
              new String[] {
                "//doc/*[@name='title'][normalize-space(.)='keyword']",
                "//doc/*[@name='x'][normalize-space(.)='source']",
                "//doc/*[@name='unrelated_s'][normalize-space(.)='synthetic']",
                "//doc[count(*)=3]"
              },
              "id",
              "7781",
              "wt",
              "xml",
              "fl",
              selection + ",x:[json f=source_s],unrelated_s:[value v=synthetic]");

          Document doc = fetcher.getDocumentCache().get(docId);
          assertNotNull(doc);
          assertUnloadedLazyField(doc, "unrelated_s");
          assertEquals("keyword", doc.get("title"));
          assertEquals("source", doc.get("source_s"));
        }
      }

      fetcher.getDocumentCache().clear();
      assertGet(
          new String[] {
            "//doc/*[@name='title'][normalize-space(.)='keyword']",
            "//doc/*[@name='source_s'][normalize-space(.)='source']",
            "//doc/*[@name='unrelated_s'][normalize-space(.)='unrelated']"
          },
          "id",
          "7781",
          "wt",
          "xml",
          "fl",
          "*");

      fetcher.getDocumentCache().clear();
      assertGet(
          new String[] {
            "//doc/*[@name='unrelated_s'][normalize-space(.)='synthetic']", "//doc[count(*)=1]"
          },
          "id",
          "7781",
          "wt",
          "xml",
          "fl",
          "unrelated_s:[value v=synthetic]");
      Document doc = fetcher.getDocumentCache().get(docId);
      assertNotNull(doc);
      assertUnloadedLazyField(doc, "title");
      assertUnloadedLazyField(doc, "source_s");
      assertUnloadedLazyField(doc, "unrelated_s");
    } finally {
      holder.decref();
      client().deleteById("7781");
      commit();
    }
  }

  @Test
  public void testGlobHighlightPrefetch() throws Exception {
    addDoc("id", "7783", "title", "keyword", "source_s", "source", "unrelated_s", "unrelated");
    commit();

    try {
      for (String method : new String[] {"original", "unified"}) {
        for (String selection : new String[] {"source_s", "source_*"}) {
          try (SolrQueryRequest req =
              req(
                  "q", "title:keyword",
                  "fq", "id:7783",
                  "fl", selection,
                  "hl", "true",
                  "hl.method", method,
                  "hl.fl", "title")) {
            SolrDocumentFetcher fetcher = req.getSearcher().getDocFetcher();
            assertTrue(fetcher.isLazyFieldLoadingEnabled());
            fetcher.getDocumentCache().clear();
            SolrQueryResponse rsp = new SolrQueryResponse();
            SolrCore core = core();
            core.execute(core.getRequestHandler("/select"), req, rsp);
            assertNull(rsp.getException());

            DocList docs = ((ResultContext) rsp.getResponse()).getDocList();
            assertEquals(1, docs.size());
            Document doc = fetcher.getDocumentCache().get(docs.iterator().nextDoc());
            assertNotNull(doc);
            for (String name : new String[] {"id", "title", "source_s"}) {
              assertNotNull(doc.getField(name));
              assertFalse(
                  method + ": " + selection + " did not prefetch " + name,
                  doc.getField(name) instanceof LazyDocument.LazyField);
            }
            assertUnloadedLazyField(doc, "unrelated_s");
            NamedList<?> highlights = (NamedList<?>) rsp.getValues().get("highlighting");
            NamedList<?> highlightedDoc = (NamedList<?>) highlights.get("7783");
            assertArrayEquals(
                new String[] {"<em>keyword</em>"}, (String[]) highlightedDoc.get("title"));
            assertNull(
                BaseTestHarness.validateXPath(
                    req.getResponseWriter().writeToString(req, rsp),
                    "//result/doc/*[@name='source_s'][normalize-space(.)='source']",
                    "//result/doc[count(*)=1]"));
          }
        }
      }
    } finally {
      client().deleteById("7783");
      commit();
    }
  }

  @Test
  public void testGlobHighlightSnippets() throws Exception {
    addDoc("id", "7784", "title", "keyword", "source_s", "source", "unrelated_s", "unrelated");
    commit();

    try {
      for (String method : new String[] {"original", "unified"}) {
        for (boolean explicitQuery : new boolean[] {false, true}) {
          for (String weightMatches : new String[] {"true", "false"}) {
            for (String selection : new String[] {"source_s", "source_*", "*"}) {
              ModifiableSolrParams params =
                  params(
                      "q",
                      explicitQuery ? "id:7784" : "title:keyword",
                      "fq",
                      "id:7784",
                      "fl",
                      selection,
                      "hl",
                      "true",
                      "hl.method",
                      method,
                      "hl.weightMatches",
                      weightMatches,
                      "hl.fl",
                      "title");
              if (explicitQuery) {
                params.set("hl.q", "title:keyword");
              }
              assertSelect(
                  params,
                  "//result[@numFound='1']",
                  "//result/doc/*[@name='source_s'][normalize-space(.)='source']",
                  "//lst[@name='highlighting']/lst[@name='7784']/arr[@name='title']"
                      + "/str[.='<em>keyword</em>']");
            }
          }
        }
      }
    } finally {
      client().deleteById("7784");
      commit();
    }
  }

  @Test
  public void testGlobRTGEmptyAndAliasFieldLoading() throws Exception {
    addDoc("id", "7785", "title", "keyword", "source_s", "source", "unrelated_s", "unrelated");
    commit();

    RefCounted<SolrIndexSearcher> holder = core().getRealtimeSearcher();
    try {
      SolrIndexSearcher searcher = holder.get();
      SolrDocumentFetcher fetcher = searcher.getDocFetcher();
      assertTrue(fetcher.isLazyFieldLoadingEnabled());
      int docId = searcher.getFirstMatch(new Term("id", "7785"));
      assertTrue(docId >= 0);
      fetcher.getDocumentCache().clear();

      assertGet(
          new String[] {"count(//doc)=1", "//doc[count(*)=0]"},
          "id",
          "7785",
          "wt",
          "xml",
          "fl",
          "missing_*");
      Document cached = fetcher.getDocumentCache().get(docId);
      assertNotNull(cached);
      assertUnloadedLazyField(cached, "title");
      assertUnloadedLazyField(cached, "source_s");
      assertUnloadedLazyField(cached, "unrelated_s");

      assertGet(
          new String[] {
            "//doc/*[@name='title'][normalize-space(.)='keyword']",
            "//doc/*[@name='unrelated_s'][normalize-space(.)='source']",
            "//doc[count(*)=2]"
          },
          "id",
          "7785",
          "wt",
          "xml",
          "fl",
          "tit*,unrelated_s:source_s");
      assertSame(cached, fetcher.getDocumentCache().get(docId));
      assertUnloadedLazyField(cached, "unrelated_s");

      assertGet(
          new String[] {
            "//doc/*[@name='title'][normalize-space(.)='keyword']",
            "//doc/*[@name='source_s'][normalize-space(.)='source']",
            "//doc/*[@name='unrelated_s'][normalize-space(.)='unrelated']"
          },
          "id",
          "7785",
          "wt",
          "xml",
          "fl",
          "*");
      assertSame(cached, fetcher.getDocumentCache().get(docId));
    } finally {
      holder.decref();
      client().deleteById("7785");
      commit();
    }
  }

  @Test
  public void testGlobPrefetchBoundaries() throws Exception {
    try {
      for (int i = 0; i < 51; i++) {
        addDoc(
            "id", Integer.toString(7800 + i),
            "batch_s", "pr5188_prefetch_boundary",
            "source_s", "source",
            "unrelated_s", "unrelated");
      }
      commit();

      for (String selection : new String[] {"source_s", "source_*"}) {
        for (int rows : new int[] {50, 51}) {
          for (boolean shard : new boolean[] {false, true}) {
            try (SolrQueryRequest req =
                req(
                    "q",
                    "batch_s:pr5188_prefetch_boundary",
                    "rows",
                    Integer.toString(rows),
                    "isShard",
                    Boolean.toString(shard),
                    "hl",
                    "false",
                    "fl",
                    selection)) {
              SolrDocumentFetcher fetcher = req.getSearcher().getDocFetcher();
              assertTrue(fetcher.isLazyFieldLoadingEnabled());
              fetcher.getDocumentCache().clear();
              SolrQueryResponse rsp = new SolrQueryResponse();
              SolrCore core = core();
              core.execute(core.getRequestHandler("/select"), req, rsp);
              assertNull(rsp.getException());
              DocList docs = ((ResultContext) rsp.getResponse()).getDocList();
              assertEquals(rows, docs.size());
              DocIterator iter = docs.iterator();
              while (iter.hasNext()) {
                Document cached = fetcher.getDocumentCache().get(iter.nextDoc());
                String context = "fl=" + selection + " rows=" + rows + " isShard=" + shard;
                if (!shard && rows == 50) {
                  assertNotNull("Missing prefetched document for " + context, cached);
                  assertNotNull(cached.getField("source_s"));
                  assertFalse(cached.getField("source_s") instanceof LazyDocument.LazyField);
                  assertUnloadedLazyField(cached, "unrelated_s");
                } else {
                  assertNull("Unexpected prefetch for " + context, cached);
                }
              }
            }
          }
        }
      }
    } finally {
      client().deleteByQuery("batch_s:pr5188_prefetch_boundary");
      commit();
    }
  }

  @Test
  public void testAllFieldsAndTransformerOnlySkipPrefetch() throws Exception {
    addDoc("id", "7787", "title", "prefetch fixture", "unrelated_s", "unrelated");
    commit();
    try {
      for (String selection : new String[] {"*", "[docid]"}) {
        try (SolrQueryRequest req = req("q", "id:7787", "fl", selection)) {
          SolrDocumentFetcher fetcher = req.getSearcher().getDocFetcher();
          assertTrue(fetcher.isLazyFieldLoadingEnabled());
          fetcher.getDocumentCache().clear();
          SolrQueryResponse rsp = new SolrQueryResponse();
          SolrCore core = core();
          core.execute(core.getRequestHandler("/select"), req, rsp);
          assertNull(rsp.getException());
          DocList docs = ((ResultContext) rsp.getResponse()).getDocList();
          assertEquals(1, docs.size());
          assertNull(
              "Unexpected stored-document prefetch for fl=" + selection,
              fetcher.getDocumentCache().get(docs.iterator().nextDoc()));
        }
      }
    } finally {
      client().deleteById("7787");
      commit();
    }
  }

  @Test
  public void testGlobNonStoredDocValuesPrefetch() throws Exception {
    assertDocValuesOnlyPrefetch("*_s_dvo", "prefetch_s_dvo", "source");
  }

  @Test
  public void testGlobSubstitutedDocValuesPrefetch() throws Exception {
    assertDocValuesOnlyPrefetch("*_idv", "prefetch_idv", "7");
  }

  @Test
  public void testGlobEmptyPrefetch() throws Exception {
    assertDocValuesOnlyPrefetch("missing_*", null, null);
  }

  @Test
  public void testExplicitNonStoredDocValuesPrefetch() throws Exception {
    assertDocValuesOnlyPrefetch("prefetch_s_dvo", "prefetch_s_dvo", "source");
  }

  @Test
  public void testExplicitSubstitutedDocValuesPrefetch() throws Exception {
    assertDocValuesOnlyPrefetch("prefetch_idv", "prefetch_idv", "7");
  }

  @Test
  public void testExplicitMixedPrefetchStillWarms() throws Exception {
    addDoc("id", "7788", "title", "keyword", "prefetch_idv", "7", "unrelated_s", "unrelated");
    commit();
    try {
      try (SolrQueryRequest req =
          req("q", "title:keyword", "fq", "id:7788", "fl", "prefetch_idv,title", "wt", "xml")) {
        SolrDocumentFetcher fetcher = req.getSearcher().getDocFetcher();
        assertTrue(fetcher.isLazyFieldLoadingEnabled());
        fetcher.getDocumentCache().clear();
        SolrQueryResponse rsp = new SolrQueryResponse();
        SolrCore core = core();
        core.execute(core.getRequestHandler("/select"), req, rsp);
        assertNull(rsp.getException());
        DocList docs = ((ResultContext) rsp.getResponse()).getDocList();
        assertEquals(1, docs.size());
        int docId = docs.iterator().nextDoc();
        Document doc = fetcher.getDocumentCache().get(docId);
        assertNotNull("Expected stored-document prefetch for a mixed explicit fl", doc);
        assertNotNull(doc.getField("title"));
        String response = req.getResponseWriter().writeToString(req, rsp);
        assertNull(
            BaseTestHarness.validateXPath(
                response, "//result/doc/*[@name='prefetch_idv'][normalize-space(.)='7']"));
        assertNull(
            BaseTestHarness.validateXPath(
                response, "//result/doc/*[@name='title'][normalize-space(.)='keyword']"));
      }
    } finally {
      client().deleteById("7788");
      commit();
    }
  }

  private void assertDocValuesOnlyPrefetch(String selection, String field, String value)
      throws Exception {
    addDoc(
        "id", "7786",
        "title", "keyword",
        "prefetch_s_dvo", "source",
        "prefetch_idv", "7",
        "unrelated_s", "unrelated");
    commit();

    try {
      for (String method : new String[] {null, "original", "unified"}) {
        ModifiableSolrParams params =
            params("q", "title:keyword", "fq", "id:7786", "fl", selection, "wt", "xml");
        if (method != null) {
          params.set("hl", "true");
          params.set("hl.method", method);
          params.set("hl.fl", "title");
        }
        try (SolrQueryRequest req = req(params)) {
          SolrDocumentFetcher fetcher = req.getSearcher().getDocFetcher();
          assertTrue(fetcher.isLazyFieldLoadingEnabled());
          fetcher.getDocumentCache().clear();
          SolrQueryResponse rsp = new SolrQueryResponse();
          SolrCore core = core();
          core.execute(core.getRequestHandler("/select"), req, rsp);
          assertNull(rsp.getException());

          DocList docs = ((ResultContext) rsp.getResponse()).getDocList();
          assertEquals(1, docs.size());
          int docId = docs.iterator().nextDoc();
          if (method == null) {
            assertNull(
                "Unexpected stored-document prefetch for fl=" + selection,
                fetcher.getDocumentCache().get(docId));
          } else {
            Document doc = fetcher.getDocumentCache().get(docId);
            assertNotNull(doc);
            for (String name : new String[] {"id", "title"}) {
              assertNotNull(doc.getField(name));
              assertFalse(doc.getField(name) instanceof LazyDocument.LazyField);
            }
            assertUnloadedLazyField(doc, "unrelated_s");
          }

          String response = req.getResponseWriter().writeToString(req, rsp);
          assertNull(
              BaseTestHarness.validateXPath(
                  response,
                  "//result[@numFound='1']/doc[count(*)=" + (field == null ? 0 : 1) + "]"));
          if (field != null) {
            assertNull(
                BaseTestHarness.validateXPath(
                    response,
                    "//result/doc/*[@name='" + field + "'][normalize-space(.)='" + value + "']"));
          }
          if (method == null) {
            assertNull(
                "Serialization loaded a stored document for fl=" + selection,
                fetcher.getDocumentCache().get(docId));
          } else {
            assertNull(
                BaseTestHarness.validateXPath(
                    response,
                    "//lst[@name='highlighting']/lst[@name='7786']/arr[@name='title']"
                        + "/str[.='<em>keyword</em>']"));
          }
        }
      }
    } finally {
      client().deleteById("7786");
      commit();
    }
  }

  private void assertUnloadedLazyField(Document doc, String name) {
    IndexableField field = doc.getField(name);
    assertNotNull(field);
    assertTrue(name + " should remain lazy", field instanceof LazyDocument.LazyField);
    // Wrapper state does not establish which values the shared backing document has read.
    assertFalse(name + " was materialized", ((LazyDocument.LazyField) field).hasBeenLoaded());
  }
}
