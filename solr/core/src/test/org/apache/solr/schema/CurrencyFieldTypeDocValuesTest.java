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
package org.apache.solr.schema;

import static org.apache.solr.SolrTestCaseJ4.DEFAULT_TEST_COLLECTION_NAME;

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.core.SolrCore;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.ExternalPaths;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * {@link CurrencyFieldType} with sub-fields that have docValues and can't be uninverted, the
 * defaults since schema version 1.7, as in the techproducts configset.
 */
public class CurrencyFieldTypeDocValuesTest extends SolrTestCase {

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    CurrencyFieldTypeTest.assumeCurrencySupport("USD", "EUR");
    solrTestRule.startSolr();
    solrTestRule.newCollection().withConfigSet(ExternalPaths.TECHPRODUCTS_CONFIGSET).create();

    SolrClient client = solrTestRule.getSolrClient();
    client.add(doc("1", "5.00,USD"));
    client.add(doc("2", "1.00,USD"));
    client.add(doc("3", "3.00,USD"));
    client.add(doc("4", "2.00,EUR"));
    client.add(doc("5", null));
    client.commit();
  }

  private static SolrInputDocument doc(String id, String amount) {
    SolrInputDocument doc = new SolrInputDocument();
    doc.setField("id", id);
    if (amount != null) {
      doc.setField("amount_c", amount);
    }
    return doc;
  }

  private static SolrDocumentList query(String... params) throws Exception {
    SolrQuery query = new SolrQuery();
    for (int i = 0; i < params.length; i += 2) {
      query.set(params[i], params[i + 1]);
    }
    return solrTestRule.getSolrClient().query(query).getResults();
  }

  private static List<Object> ids(SolrDocumentList docs) {
    return docs.stream().map(d -> d.getFieldValue("id")).toList();
  }

  @Test
  public void testSubFieldsHaveDocValues() {
    try (SolrCore core = solrTestRule.getCoreContainer().getCore(DEFAULT_TEST_COLLECTION_NAME)) {
      IndexSchema schema = core.getLatestSchema();
      for (String subField : List.of("amount_c____l_ns", "amount_c____s_ns")) {
        SchemaField field = schema.getField(subField);
        assertTrue(subField, field.hasDocValues());
        assertFalse(subField, field.isUninvertible());
      }
    }
  }

  @Test
  public void testRangeQuery() throws Exception {
    // 2.00 EUR is about 2.30 USD with the configset's currency.xml
    assertEquals(
        List.of("2", "3", "4"),
        ids(query("q", "amount_c:[1.00,USD TO 3.00,USD]", "fl", "id", "sort", "id asc")));
  }

  @Test
  public void testExistenceQuery() throws Exception {
    assertEquals(4, query("q", "amount_c:*", "rows", "0").getNumFound());
  }

  @Test
  public void testSort() throws Exception {
    assertEquals(
        List.of("2", "4", "3", "1"),
        ids(query("q", "amount_c:*", "fl", "id", "sort", "amount_c asc")));
  }

  @Test
  public void testFunction() throws Exception {
    SolrDocumentList docs = query("q", "id:3", "fl", "id,v:currency(amount_c)");
    assertEquals(3.0, ((Number) docs.get(0).getFieldValue("v")).doubleValue(), 0.0001);
  }

  @Test
  public void testSubFieldsNotReturnedByGlob() throws Exception {
    SolrDocument doc = query("q", "id:1", "fl", "*").get(0);
    assertEquals("5.00,USD", doc.getFieldValue("amount_c"));
    for (String name : doc.getFieldNames()) {
      assertFalse(name, name.endsWith("_ns"));
    }
  }
}
