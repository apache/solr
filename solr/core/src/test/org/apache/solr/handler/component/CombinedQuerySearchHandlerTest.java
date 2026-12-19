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
package org.apache.solr.handler.component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.params.CombinerParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.junit.BeforeClass;
import org.junit.Test;

/** The type Combined query search handler test. */
public class CombinedQuerySearchHandlerTest extends SolrTestCaseJ4 {

  /**
   * Before tests.
   *
   * @throws Exception the exception
   */
  @BeforeClass
  public static void beforeTests() throws Exception {
    initCore("solrconfig.xml", "schema.xml");
  }

  /** Test combined component init in search components list. */
  @Test
  public void testCombinedComponentInit() {
    SolrCore core = h.getCore();

    try (CombinedQuerySearchHandler handler = new CombinedQuerySearchHandler()) {
      handler.init(new NamedList<>());
      handler.inform(core);
      assertEquals(9, handler.getComponents().size());
      assertEquals(
          core.getSearchComponent(CombinedQueryComponent.COMPONENT_NAME),
          handler.getComponents().getFirst());
    } catch (IOException e) {
      fail("Exception when closing CombinedQuerySearchHandler");
    }
  }

  /** Test combined response buildr type create dynamically. */
  @Test
  public void testCombinedResponseBuilder() {
    SolrQueryRequest request = req("q", "testQuery");
    try (CombinedQuerySearchHandler handler = new CombinedQuerySearchHandler()) {
      assertFalse(
          handler.newResponseBuilder(request, new SolrQueryResponse(), new ArrayList<>())
              instanceof CombinedQueryResponseBuilder);
      request = req("q", "testQuery", CombinerParams.COMBINER, "true");
      assertTrue(
          handler.newResponseBuilder(request, new SolrQueryResponse(), new ArrayList<>())
              instanceof CombinedQueryResponseBuilder);
    } catch (IOException e) {
      fail("Exception when closing CombinedQuerySearchHandler");
    }
  }

  /**
   * Each sub-query response carries sort_values only once, and they reach the combined response as
   * sort_values_N.
   */
  @Test
  public void testSortValuesAddedOncePerSubQuery() throws Exception {
    assertU(adoc("id", "1"));
    assertU(adoc("id", "2"));
    assertU(commit());
    CombinedQueryComponent component =
        (CombinedQueryComponent)
            h.getCore().getSearchComponent(CombinedQueryComponent.COMPONENT_NAME);
    try (SolrQueryRequest request =
        req(
            "q",
            "*:*",
            CombinerParams.COMBINER,
            "true",
            CombinerParams.COMBINER_QUERY,
            "q1",
            CombinerParams.COMBINER_QUERY,
            "q2",
            "q1",
            "id:1",
            "q2",
            "id:2",
            "sort",
            "id asc",
            ResponseBuilder.FIELD_SORT_VALUES,
            "true")) {
      SolrQueryResponse response = new SolrQueryResponse();
      response.addResponseHeader(new SimpleOrderedMap<>());
      CombinedQueryResponseBuilder crb =
          new CombinedQueryResponseBuilder(request, response, List.of(component));
      component.prepare(crb);
      component.process(crb);
      assertEquals(2, crb.responseBuilders.size());
      for (ResponseBuilder subRb : crb.responseBuilders) {
        assertEquals(1, subRb.rsp.getValues().getAll("sort_values").size());
      }
      String[] expectedIds = {"1", "2"};
      for (int i = 0; i < expectedIds.length; i++) {
        List<Object> perQuery = response.getValues().getAll("sort_values_" + i);
        assertEquals(1, perQuery.size());
        NamedList<?> sortValues = (NamedList<?>) perQuery.getFirst();
        assertEquals(1, sortValues.size());
        assertArrayEquals(new Object[] {expectedIds[i]}, (Object[]) sortValues.get("id"));
      }
    }
  }
}
