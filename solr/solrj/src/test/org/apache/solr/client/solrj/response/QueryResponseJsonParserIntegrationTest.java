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
package org.apache.solr.client.solrj.response;

import static org.apache.solr.SolrTestCaseJ4.sdoc;

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.json.CanonicalJsonResponseParser;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * End-to-end: a real HTTP query with {@link CanonicalJsonResponseParser} must return a fully typed
 * QueryResponse, i.e. the parser's canonical form reaches the response classes over the client's
 * response path (SOLR-17316).
 */
public class QueryResponseJsonParserIntegrationTest extends SolrTestCase {

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    System.setProperty("solr.security.allow.paths", "*");
    solrTestRule.startSolr();
    solrTestRule.newCollection().withConfigSet(ExternalPaths.TECHPRODUCTS_CONFIGSET).create();

    SolrClient client = solrTestRule.getSolrClient();
    client.add(
        List.of(
            sdoc("id", "1", "cat", "electronics"),
            sdoc("id", "2", "cat", "electronics"),
            sdoc("id", "3", "cat", "books")));
    client.commit();
  }

  /** The default (Jetty) transport. */
  @Test
  public void testTypedQueryResponseOverJsonJetty() throws Exception {
    try (SolrClient client =
        solrTestRule
            .newSolrClientBuilder()
            .withResponseParser(new CanonicalJsonResponseParser())
            .build()) {
      assertTypedResponse(client);
    }
  }

  /** The JDK transport shares the same response boundary, so it must behave identically. */
  @Test
  public void testTypedQueryResponseOverJsonJdk() throws Exception {
    try (SolrClient client =
        new HttpJdkSolrClient.Builder(solrTestRule.getBaseUrl())
            .withResponseParser(new CanonicalJsonResponseParser())
            .build()) {
      assertTypedResponse(client);
    }
  }

  /** The default schema has no {@code _nest_parent_}, so {@code _nest_path_} must be requested. */
  @Test
  public void testNamedNestedDocumentWithDefaultSchema() throws Exception {
    solrTestRule.newCollection("nested").withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
    try (SolrClient client =
        solrTestRule
            .newSolrClientBuilder()
            .withResponseParser(new CanonicalJsonResponseParser())
            .build()) {
      client.add("nested", sdoc("id", "10", "comment", sdoc("id", "20")));
      client.commit("nested");

      SolrQuery q = new SolrQuery("id:10");
      q.setFields("*", "_nest_path_", "[child]");
      Object comment = client.query("nested", q).getResults().get(0).getFieldValue("comment");

      assertTrue("must be a SolrDocument: " + comment, comment instanceof SolrDocument);
      assertEquals("/comment#", ((SolrDocument) comment).getFieldValue("_nest_path_"));
    }
  }

  private void assertTypedResponse(SolrClient client) throws Exception {
    SolrQuery q = new SolrQuery("*:*");
    q.setRows(10);
    q.addFacetField("cat");
    // no json.nl here: the parser supplies the style it can read

    QueryResponse rsp = client.query("collection1", q);

    assertEquals(0, rsp.getStatus());
    assertEquals(3, rsp.getResults().getNumFound());
    assertNotNull(rsp.getResults().get(0).getFirstValue("id"));

    FacetField cat = rsp.getFacetField("cat");
    assertNotNull("facet field cat", cat);
    assertEquals(2, cat.getValueCount());
  }
}
