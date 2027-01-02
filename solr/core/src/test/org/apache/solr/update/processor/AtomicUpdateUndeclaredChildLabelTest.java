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
package org.apache.solr.update.processor;

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * An atomic update of a child document whose label no field declares, in a schema where a dynamic
 * field of a type that is neither stored nor has doc values takes the label (here {@code
 * ignored_*}). Indexing nests such children all the same; the update must find them in the block it
 * rebuilds.
 */
public class AtomicUpdateUndeclaredChildLabelTest extends SolrTestCase {

  /** Matches the schema's {@code ignored_*}: a field that is neither stored nor indexed. */
  private static final String LABEL = "ignored_variants";

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    solrTestRule.startSolr(SolrTestCaseJ4.TEST_HOME());
    SolrTestCaseJ4.newRandomConfig();
    solrTestRule
        .newCollection()
        .withConfigSet(SolrTestCaseJ4.TEST_COLL1_CONF())
        .withSchemaFile("schema15.xml") // has _root_, _nest_path_ and ignored_*
        .create();
  }

  @Before
  public void clearIndex() throws Exception {
    SolrClient client = solrTestRule.getSolrClient();
    client.deleteByQuery("*:*");
    client.commit();
  }

  @Test
  public void testUpdateOfACommittedChild() throws Exception {
    updateChild(true);
  }

  @Test
  public void testUpdateOfAChildInTheUpdateLog() throws Exception {
    updateChild(false);
  }

  private void updateChild(boolean committed) throws Exception {
    SolrClient client = solrTestRule.getSolrClient();
    SolrInputDocument parent = new SolrInputDocument("id", "1", "name_s", "shirt");
    parent.setField(
        LABEL,
        List.of(
            new SolrInputDocument("id", "1-a", "name_s", "red"),
            new SolrInputDocument("id", "1-b", "name_s", "blue")));
    client.add(parent);
    if (committed) {
      client.commit(); // the update rebuilds the block from the index, not from the update log
    }

    SolrInputDocument update = new SolrInputDocument("id", "1-b", "_root_", "1");
    update.setField("name_s", Map.of("set", "navy"));
    client.add(update);
    client.commit();

    SolrDocument block =
        client.getById(
            "1", // the label is named in fl too, or the response leaves the children out
            new ModifiableSolrParams().set("fl", "id,name_s," + LABEL + ",[child fl=id,name_s]"));
    assertEquals("shirt", block.getFirstValue("name_s"));
    // [child] puts the children under their label in a nested schema
    List<SolrDocument> children =
        block.getFieldValues(LABEL) == null
            ? List.of()
            : block.getFieldValues(LABEL).stream().map(SolrDocument.class::cast).toList();
    assertEquals("the variants stay nested under their parent", 2, children.size());
    assertEquals("1-a", children.get(0).getFieldValue("id"));
    assertEquals("red", children.get(0).getFirstValue("name_s"));
    assertEquals("1-b", children.get(1).getFieldValue("id"));
    assertEquals("navy", children.get(1).getFirstValue("name_s"));
  }
}
