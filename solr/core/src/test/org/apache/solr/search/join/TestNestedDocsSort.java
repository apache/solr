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
package org.apache.solr.search.join;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CursorMarkParams;
import org.apache.solr.common.util.Utils;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.search.SolrCache;
import org.apache.solr.search.SortSpec;
import org.apache.solr.search.SortSpecParsing;
import org.apache.solr.util.RandomNoReverseMergePolicyFactory;
import org.apache.solr.util.SolrMetricTestUtils;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TestRule;

public class TestNestedDocsSort extends SolrTestCaseJ4 {

  @ClassRule
  public static final TestRule noReverseMerge = RandomNoReverseMergePolicyFactory.createRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    initCore("solrconfig.xml", "schema.xml");
  }

  public void testEquality() {
    parseAssertEq("childfield(name_s1,$q) asc", "childfield(name_s1,$q) asc");
    parseAssertEq("childfield(name_s1,$q) asc", "childfield(name_s1) asc");
    parseAssertEq("childfield(name_s1,$q) asc", "childfield(name_s1,) asc");

    parseAssertNe("childfield(name_s1,$q) asc", "childfield(name_s1,$q) desc");
    parseAssertNe("childfield(name_s1,$q) asc", "childfield(surname_s1,$q) asc");
    parseAssertNe("childfield(name_s1,$q) asc", "childfield(surname_s1,$q2) desc");
  }

  public void testEqualityUpToBlockJoin() {
    parseAssertNe("childfield(name_s1,$q) asc", "childfield(name_s1,$q2) asc");
  }

  @Test(expected = SolrException.class)
  public void testNotBjqReference() {
    parse("childfield(name_s1,$notbjq) asc");
  }

  // root cause is swallowed, but it's logged there.
  @Test(expected = SolrException.class)
  public void testOmitFieldWithComma() {
    parse("childfield(,$q)  asc");
  }

  @Test(expected = SolrException.class)
  public void testOmitField() {
    parse("childfield($q)  asc");
  }

  @Test(expected = SolrException.class)
  public void testForgetEverything() {
    parse("childfield() asc");
  }

  @Test(expected = SolrException.class)
  public void testEvenBraces() {
    parse("childfield asc");
  }

  @Test(expected = SolrException.class)
  public void testAbsentField() {
    parse("childfield(NEVER_SEEN_IT,$q) asc");
  }

  @Test(expected = SolrException.class)
  public void testOmitOrder() {
    parse("childfield(name_s1,$q)");
  }

  @Test
  public void testOmitSpaceInFrontOfOrd() {
    parseAssertEq("childfield(name_s1,$q)asc", "childfield(name_s1,$q) asc");
  }

  public void testMissingValues() {
    indexMissingValueBlocks();

    // name_s1 is sortMissingLast; nullfirst is sortMissingFirst
    assertOrder("childfield(name_s1) asc", 1, 4, 2, 3);
    assertOrder("childfield(name_s1) desc", 2, 4, 1, 3);
    assertOrder("childfield(nullfirst) asc", 3, 1, 4, 2);
    assertOrder("childfield(nullfirst) desc", 3, 2, 4, 1);
  }

  /** Distributed merging compares shard sort values, which are null for parents without one. */
  @SuppressWarnings("unchecked")
  public void testMergeComparatorMissingValues() {
    final FieldComparator<String> missingLast =
        (FieldComparator<String>)
            parse("childfield(name_s1,$q) asc").getComparator(1, Pruning.NONE);
    assertTrue(missingLast.compareValues(null, "a") > 0);
    assertTrue(missingLast.compareValues("a", null) < 0);
    assertTrue(missingLast.compareValues("a", "b") < 0);
    assertEquals(0, missingLast.compareValues(null, null));

    final FieldComparator<String> missingFirst =
        (FieldComparator<String>)
            parse("childfield(nullfirst,$q) asc").getComparator(1, Pruning.NONE);
    assertTrue(missingFirst.compareValues(null, "a") < 0);
    assertTrue(missingFirst.compareValues("a", null) > 0);
  }

  public void testCursorMarkPastMissingValue() throws Exception {
    indexMissingValueBlocks();
    final List<String> ids = new ArrayList<>();
    String cursorMark = CursorMarkParams.CURSOR_MARK_START;
    while (true) {
      final Map<?, ?> rsp =
          (Map<?, ?>)
              Utils.fromJSONString(
                  JQ(
                      req(
                          "q",
                          "{!parent which=type_s1:parent}type_s1:child",
                          "fl",
                          "id",
                          "sort",
                          "childfield(name_s1) asc, id asc",
                          "rows",
                          "1",
                          CursorMarkParams.CURSOR_MARK_PARAM,
                          cursorMark)));
      final String next = (String) rsp.get(CursorMarkParams.CURSOR_MARK_NEXT);
      if (next.equals(cursorMark)) {
        break;
      }
      for (Object doc : (List<?>) ((Map<?, ?>) rsp.get("response")).get("docs")) {
        ids.add(String.valueOf(((Map<?, ?>) doc).get("id")));
      }
      cursorMark = next;
    }
    assertEquals(List.of("1", "4", "2", "3"), ids);
  }

  private void indexMissingValueBlocks() {
    clearIndex();
    assertU(adoc(block(1, "e")));
    assertU(adoc(block(2, "z", null)));
    assertU(adoc(block(3, (String) null)));
    assertU(adoc(block(4, "h")));
    assertU(commit());
  }

  private static SolrInputDocument block(int id, String... childValues) {
    final SolrInputDocument parent = sdoc("id", id, "type_s1", "parent");
    for (int i = 0; i < childValues.length; i++) {
      final SolrInputDocument child = sdoc("id", id * 10 + i, "type_s1", "child");
      if (childValues[i] != null) {
        child.addField("name_s1", childValues[i]);
        child.addField("nullfirst", childValues[i]);
      }
      parent.addChildDocument(child);
    }
    return parent;
  }

  private void assertOrder(String sort, int... expectedIds) {
    final String[] tests = new String[expectedIds.length + 1];
    tests[0] = "//*[@numFound='" + expectedIds.length + "']";
    for (int i = 0; i < expectedIds.length; i++) {
      tests[i + 1] = "//result/doc[" + (i + 1) + "]/*[@name='id'][.='" + expectedIds[i] + "']";
    }
    assertQ(
        sort,
        req("q", "{!parent which=type_s1:parent}type_s1:child", "fl", "id", "sort", sort),
        tests);
  }

  private void parseAssertEq(String sortField, String sortField2) {
    assertEq(parse(sortField), parse(sortField2));
  }

  private void assertEq(SortField sortField, SortField sortField2) {
    assertEquals(sortField, sortField2);
    assertEquals(sortField.hashCode(), sortField2.hashCode());
  }

  private void parseAssertNe(String sortField, String sortField2) {
    assertNotEquals(parse(sortField), parse(sortField2));
  }

  private SortField parse(String a) {
    final SolrQueryRequest req =
        req(
            "q",
            "{!parent which=type_s1:parent}whatever_s1:foo",
            "q2",
            "{!parent which=type_s1:parent}nomater_s1:what",
            "notbjq",
            "foo_s1:bar");
    try {
      final SortSpec spec = SortSpecParsing.parseSortSpec(a, req);
      assertNull(spec.getSchemaFields().get(0));
      final Sort sort = spec.getSort();
      final SortField field = sort.getSort()[0];
      assertNotNull(field);
      return field;
    } finally {
      req.close();
    }
  }

  public void testCacheHits() {
    final SolrQueryRequest req = req();
    try {
      @SuppressWarnings({"rawtypes"})
      final SolrCache cache = req.getSearcher().getCache("perSegFilter");
      assertNotNull(cache);
      var core = req.getSearcher().getCore();
      double before =
          SolrMetricTestUtils.getCacheSearcherTotalLookups(
              core, SolrMetricTestUtils.PER_SEG_FILTER_CACHE);

      parse("childfield(name_s1,$q) asc");
      double after =
          SolrMetricTestUtils.getCacheSearcherTotalLookups(
              core, SolrMetricTestUtils.PER_SEG_FILTER_CACHE);
      assertEquals(
          "parsing bjq lookups parent filter,"
              + "parsing sort spec lookups parent and child filters, "
              + "hopefully for the purpose",
          3,
          (int) (after - before));
    } finally {
      req.close();
    }
  }
}
