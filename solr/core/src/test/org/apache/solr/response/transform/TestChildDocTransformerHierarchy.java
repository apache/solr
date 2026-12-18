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
package org.apache.solr.response.transform;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.lucene.index.IndexableField;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.Utils;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.BasicResultContext;
import org.apache.solr.util.RandomNoReverseMergePolicyFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TestRule;

public class TestChildDocTransformerHierarchy extends SolrTestCaseJ4 {

  private static AtomicInteger idCounter = new AtomicInteger();
  private static final String[] types = {"donut", "cake"};
  private static final String[] ingredients = {"flour", "cocoa", "vanilla"};
  private static final Iterator<String> ingredientsCycler =
      Stream.generate(() -> List.of(ingredients)).flatMap(Collection::stream).iterator();
  private static final String[] names = {"Yaz", "Jazz", "Costa"};
  private static final String[] fieldsToRemove = {"_nest_parent_", "_nest_path_", "_root_"};
  private static final int sumOfDocsPerNestedDocument = 8;
  private static final int numberOfDocsPerNestedTest = 10;
  // filter documents that were created for random segments to ensure the transformer works with
  // multiple segments.
  private static final String fqToExcludeNonTestedDocs = "{!frange l=0}id_i";

  @ClassRule
  public static final TestRule noReverseMerge = RandomNoReverseMergePolicyFactory.createRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    initCore("solrconfig-minimal.xml", "schema-nest.xml"); // use "nest" schema

    if (random().nextBoolean()) {
      // start docIDs at -100 for these random docs we don't care about (all less than 0)
      idCounter.set(-100);
      // create random segments
      final int numOfDocs = 10;
      for (int i = 0; i < numOfDocs; ++i) {
        updateJ(generateDocHierarchy(i), null);
        if (random().nextBoolean()) {
          assertU(commit());
        }
      }
      assertU(commit());
    }
  }

  @Before
  public void before() {
    idCounter.set(0); // reset idCounter
  }

  @After
  public void after() {
    assertU(delQ(fqToExcludeNonTestedDocs));
    assertU(commit());
  }

  @Test
  public void testNonTrivialChildFilter() {
    // just check we don't throw an exception. This used to throw before SOLR-15152
    assertQ(
        req(
            "q",
            "*:*",
            "sort",
            "id asc",
            "fl",
            "*, _nest_path_, [child childFilter='type_s:Regular OR type_s:Chocolate']",
            "fq",
            fqToExcludeNonTestedDocs));
  }

  @Test
  public void testUncachedChildFilterMatchesCachedChildFilter() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    String[] filters = {
      "type_s:Regular",
      "name_s:cocoa",
      "type_s:Regular OR type_s:Chocolate",
      "*:* -type_s:Regular",
      "toppings/type_s:Regular",
      "toppings/ingredients/name_s:cocoa"
    };
    for (String query : new String[] {"type_s:donut", "type_s:Regular"}) {
      for (String filter : filters) {
        for (String limit :
            new String[] {
              "",
              " limit=1",
              " limit=2",
              " sort='id_i desc'",
              " sort='id_i asc' start=1",
              " sort='id_i desc' start=1 limit=1"
            }) {
          assertEquals(
              query + " " + filter + limit,
              h.query(childFilterRequest(query, "'" + filter + "'" + limit)),
              h.query(childFilterRequest(query, "'{!cache=false}" + filter + "'" + limit)));
        }
      }
    }
  }

  @Test
  public void testSortAndStart() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    // root 1: lonely 2 (lonelyGrandChild 3), toppings Regular 4 (cocoa 5), Chocolate 6 (cocoa 7, 8)

    // siblings in sort order
    assertJQ(
        sortRequest("childFilter='toppings/type_s:*' sort='id_i desc'"),
        "/response/docs/[0]/toppings/[0]/id=='6'",
        "/response/docs/[0]/toppings/[1]/id=='4'");

    // start skips matched descendants in sort order
    assertJQ(
        sortRequest("childFilter='toppings/type_s:*' sort='id_i desc' start=1"),
        "/response/docs/[0]/toppings==[{'id':'4'}]");

    // the page is taken over every matched descendant; ancestors are added, and not counted
    assertJQ(
        sortRequest("sort='id_i desc' start=1 limit=2"),
        "/response/docs/[0]/toppings==[{'id':'6','ingredients':[{'id':'7'}]}]",
        "!/response/docs/[0]/lonely/id=='2'");
    assertJQ(
        sortRequest("childFilter='name_s:cocoa' sort='id_i asc' limit=1"),
        "/response/docs/[0]/toppings==[{'id':'4','ingredients':[{'id':'5'}]}]");

    // an ancestor is placed as its best ranked descendant
    assertJQ(
        sortRequest("childFilter='name_s:cocoa' sort='id_i desc'"),
        "/response/docs/[0]/toppings=="
            + "[{'id':'6','ingredients':[{'id':'8'},{'id':'7'}]},{'id':'4','ingredients':[{'id':'5'}]}]");

    // start alone keeps index order
    assertJQ(
        sortRequest("childFilter='name_s:cocoa' start=1"),
        "/response/docs/[0]/toppings==[{'id':'6','ingredients':[{'id':'7'},{'id':'8'}]}]");
  }

  /** Random hierarchies of several levels against a model of what [child] returns. */
  @Test
  public void testRandomHierarchiesAgainstAModel() throws Exception {
    List<Node> roots = new ArrayList<>();
    for (int i = 0, n = atLeast(12); i < n; i++) {
      Node root = randomNode(null, 0);
      roots.add(root);
      updateJ("{\"add\":{\"doc\":" + Utils.toJSONString(root.toJson()) + "}}", null);
      if (random().nextBoolean()) {
        assertU(commit()); // several segments
      }
    }
    assertU(commit());

    for (Node root : roots) {
      List<Node> results = new ArrayList<>(List.of(root));
      List<Node> descendants = root.descendants();
      for (int i = 0; i < 2 && !descendants.isEmpty(); i++) {
        results.add(descendants.get(random().nextInt(descendants.size())));
      }
      for (Node result : results) {
        String color = COLORS[random().nextInt(COLORS.length)];
        boolean uncached = random().nextBoolean();
        String filter = (uncached ? "{!cache=false}" : "") + "color_s:" + color;
        Comparator<Node> order = null;
        String params = "";
        int start = 0;
        int limit = Integer.MAX_VALUE;
        if (random().nextInt(4) > 0) { // otherwise: no sort, start nor limit
          boolean descending = random().nextBoolean();
          order = Comparator.comparingInt(node -> descending ? -node.id : node.id);
          start = random().nextInt(4);
          limit = 1 + random().nextInt(5);
          String sortField = "id_i";
          if (random().nextBoolean()) {
            // the same matches, scored in proportion to their id: by score is by id
            filter = "{!boost b=id_i" + (uncached ? " cache=false" : "") + "}color_s:" + color;
            sortField = "score";
          }
          params =
              " sort='"
                  + sortField
                  + " "
                  + (descending ? "desc" : "asc")
                  + "' start="
                  + start
                  + " limit="
                  + limit;
        }
        String json =
            h.query(
                req(
                    "q",
                    "id:" + result.id,
                    "fl",
                    "id, a, b, c, [child childFilter='" + filter + "'" + params + " fl=id]",
                    "wt",
                    "json",
                    "omitHeader",
                    "true"));
        Map<?, ?> response = (Map<?, ?>) ((Map<?, ?>) Utils.fromJSONString(json)).get("response");
        Map<?, ?> doc = (Map<?, ?>) ((List<?>) response.get("docs")).get(0);
        assertEquals(
            "doc " + result.id + " of root " + root.id + ", " + filter + params,
            expected(result, color, order, start, limit),
            normalized(doc));
      }
    }
  }

  private static final String[] COLORS = {"red", "blue", "green"};

  /** A document of a random hierarchy: lists of children in "a" and "b", a single child in "c". */
  private static final class Node {
    final int id = id();
    final String color = COLORS[random().nextInt(COLORS.length)];
    final Map<String, List<Node>> children = new LinkedHashMap<>();

    Map<String, Object> toJson() {
      Map<String, Object> json = new LinkedHashMap<>();
      json.put("id", String.valueOf(id));
      json.put("color_s", color);
      for (Map.Entry<String, List<Node>> field : children.entrySet()) {
        if (field.getKey().equals("c")) {
          json.put("c", field.getValue().get(0).toJson());
        } else {
          json.put(field.getKey(), field.getValue().stream().map(Node::toJson).toList());
        }
      }
      return json;
    }

    List<Node> descendants() {
      List<Node> all = new ArrayList<>();
      for (List<Node> list : children.values()) {
        for (Node child : list) {
          all.add(child);
          all.addAll(child.descendants());
        }
      }
      return all;
    }
  }

  private static Node randomNode(Node parent, int depth) {
    Node node = new Node();
    if (depth < 4) {
      for (String field : new String[] {"a", "b"}) {
        for (int i = random().nextInt(3); i > 0; i--) {
          node.children
              .computeIfAbsent(field, f -> new ArrayList<>())
              .add(randomNode(node, depth + 1));
        }
      }
      if (random().nextInt(10) < 3) {
        node.children.put("c", List.of(randomNode(node, depth + 1)));
      }
    }
    return node;
  }

  /**
   * What [child] returns under {@code result}: the matched descendants on the page ({@code start}
   * and {@code limit} in {@code order}; all of them without an order), with their ancestors; the
   * children of each in {@code order} of their best ranked descendant, or else in index order.
   */
  private static Map<String, Object> expected(
      Node result, String color, Comparator<Node> order, int start, int limit) {
    List<Node> matched = new ArrayList<>();
    for (Node node : result.descendants()) {
      if (node.color.equals(color)) {
        matched.add(node);
      }
    }
    Map<Node, Integer> rank = new HashMap<>();
    if (order != null) {
      matched.sort(order);
      matched =
          matched.subList(Math.min(start, matched.size()), Math.min(start + limit, matched.size()));
    }
    for (int i = 0; i < matched.size(); i++) {
      rank.put(matched.get(i), i);
    }
    return expectedDoc(result, rank, order != null);
  }

  private static Map<String, Object> expectedDoc(
      Node node, Map<Node, Integer> rank, boolean ranked) {
    Map<String, Object> doc = new TreeMap<>();
    doc.put("id", String.valueOf(node.id));
    for (Map.Entry<String, List<Node>> field : node.children.entrySet()) {
      List<Node> kept = new ArrayList<>();
      for (Node child : field.getValue()) {
        if (bestRank(child, rank) != Integer.MAX_VALUE) {
          kept.add(child);
        }
      }
      if (ranked) {
        kept.sort(Comparator.comparingInt(child -> bestRank(child, rank)));
      }
      if (!kept.isEmpty()) {
        doc.put(
            field.getKey(), kept.stream().map(child -> expectedDoc(child, rank, ranked)).toList());
      }
    }
    return doc;
  }

  /** The best rank among the matched docs on the page in the subtree; MAX_VALUE if none. */
  private static int bestRank(Node node, Map<Node, Integer> rank) {
    int best = rank.getOrDefault(node, Integer.MAX_VALUE);
    for (List<Node> list : node.children.values()) {
      for (Node child : list) {
        best = Math.min(best, bestRank(child, rank));
      }
    }
    return best;
  }

  /** The id and the children of a returned doc, a single child as a list of one. */
  private static Map<String, Object> normalized(Map<?, ?> doc) {
    Map<String, Object> normal = new TreeMap<>();
    normal.put("id", doc.get("id"));
    for (String field : new String[] {"a", "b", "c"}) {
      Object value = doc.get(field);
      if (value instanceof Map<?, ?> single) {
        normal.put(field, List.of(normalized(single)));
      } else if (value instanceof List<?> list) {
        normal.put(field, list.stream().map(child -> normalized((Map<?, ?>) child)).toList());
      }
    }
    return normal;
  }

  @Test
  public void testChildrenOfARerankedDoc() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    // each descendant is given what the page says of its root, the original score of a rerank too
    String response =
        h.query(
            req(
                "q",
                "id:1",
                "rq",
                "{!rerank reRankQuery=$rrq reRankDocs=10 reRankWeight=2}",
                "rrq",
                "id:1",
                "fl",
                "id, originalScore(), toppings, ingredients, lonely, [child fl=id,originalScore()]",
                "fq",
                fqToExcludeNonTestedDocs,
                "wt",
                "json"));
    @SuppressWarnings("unchecked")
    Map<String, Object> root =
        ((List<Map<String, Object>>)
                ((Map<String, Object>) ((Map<?, ?>) Utils.fromJSONString(response)).get("response"))
                    .get("docs"))
            .get(0);
    Object originalScore = root.get("originalScore()");
    assertNotNull(response, originalScore);
    assertEquals(response, 6, descendantsWithOriginalScore(root, originalScore));
  }

  /** How many descendants of the doc have the given original score; fails on any other. */
  private static int descendantsWithOriginalScore(Map<?, ?> doc, Object originalScore) {
    int count = 0;
    for (Object value : doc.values()) {
      List<?> children = value instanceof List<?> list ? list : List.of(value);
      for (Object child : children) {
        if (child instanceof Map<?, ?> childDoc) {
          assertEquals(childDoc.toString(), originalScore, childDoc.get("originalScore()"));
          count += 1 + descendantsWithOriginalScore(childDoc, originalScore);
        }
      }
    }
    return count;
  }

  @Test
  public void testSortAndStartRefusals() {
    assertQEx(
        "without a childFilter there is nothing to score by",
        sortRequest("sort='score desc'"),
        SolrException.ErrorCode.BAD_REQUEST);
    assertQEx(
        "start must not be negative", sortRequest("start=-1"), SolrException.ErrorCode.BAD_REQUEST);
  }

  private static SolrQueryRequest sortRequest(String childParams) {
    return req(
        "q",
        "id:1",
        "fl",
        "id, toppings, ingredients, lonely, [child " + childParams + " fl=id]",
        "fq",
        fqToExcludeNonTestedDocs);
  }

  private static SolrQueryRequest childFilterRequest(String query, String childFilter) {
    return req(
        "q",
        query,
        "sort",
        "id asc",
        "fl",
        "*, [child childFilter=" + childFilter + "]",
        "fq",
        fqToExcludeNonTestedDocs,
        "wt",
        "json",
        "omitHeader",
        "true");
  }

  @Test
  public void testParentFilterJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    String[] tests =
        new String[] {
          "/response/docs/[0]/type_s==donut",
          "/response/docs/[0]/toppings/[0]/type_s==Regular",
          "/response/docs/[0]/toppings/[1]/type_s==Chocolate",
          "/response/docs/[0]/toppings/[0]/ingredients/[0]/name_s==cocoa",
          "/response/docs/[0]/toppings/[1]/ingredients/[1]/name_s==cocoa",
          "/response/docs/[0]/lonely/test_s==testing",
          "/response/docs/[0]/lonely/lonelyGrandChild/test2_s==secondTest",
        };

    try (SolrQueryRequest req =
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*, _nest_path_, [child]",
            "fq",
            fqToExcludeNonTestedDocs)) {
      BasicResultContext res =
          (BasicResultContext) h.queryAndResponse("/select", req).getResponse();
      Iterator<SolrDocument> docsStreamer = res.getProcessedDocuments();
      while (docsStreamer.hasNext()) {
        SolrDocument doc = docsStreamer.next();
        cleanSolrDocumentFields(doc);
        int currDocId = Integer.parseInt((doc.getFirstValue("id")).toString());
        assertEquals(
            "queried docs are not equal to expected output for id: " + currDocId,
            fullNestedDocTemplate(currDocId),
            doc.toString());
      }
    }

    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*, _nest_path_, [child]",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);
  }

  @Test
  public void testParentFilterLimitJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);

    try (SolrQueryRequest req =
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "id, type_s, toppings, _nest_path_, [child childFilter='{!field f=_nest_path_}/toppings' limit=1]",
            "fq",
            fqToExcludeNonTestedDocs)) {
      BasicResultContext res =
          (BasicResultContext) h.queryAndResponse("/select", req).getResponse();
      Iterator<SolrDocument> docsStreamer = res.getProcessedDocuments();
      while (docsStreamer.hasNext()) {
        SolrDocument doc = docsStreamer.next();
        cleanSolrDocumentFields(doc);
        assertFalse("root doc should not have anonymous child docs", doc.hasChildDocuments());
        assertEquals("should only have 1 child doc", 1, doc.getFieldValues("toppings").size());
      }
    }

    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*, [child limit=1]",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/type_s==donut",
        "/response/docs/[0]/lonely/test_s==testing",
        "/response/docs/[0]/lonely/lonelyGrandChild/test2_s==secondTest",
        // "!" (negate): don't find toppings.  The "limit" kept us from reaching these, which follow
        // lonely.
        "!/response/docs/[0]/toppings/[0]/type_s==Regular");
  }

  @Test
  public void testWithDeletedChildren() throws Exception {
    // add a doc to create another segment
    final String addNonTestedDoc =
        "{\n"
            + "\"add\": {\n"
            + "\"doc\": {\n"
            + "\"id\": "
            + -1000
            + ", \n"
            + "\"type_s\": \"cake\", \n"
            + "}\n"
            + "}\n"
            + "}";

    if (random().nextBoolean()) {
      updateJ(addNonTestedDoc, null);
      assertU(commit());
    }

    indexSampleData(numberOfDocsPerNestedTest);
    // delete toppings path
    assertU(delQ("_nest_path_:\\/toppings"));
    assertU(commit());

    try (SolrQueryRequest req =
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "id, type_s, toppings, _nest_path_, [child childFilter='_nest_path_:\\\\/toppings' limit=1]",
            "fq",
            fqToExcludeNonTestedDocs)) {
      BasicResultContext res =
          (BasicResultContext) h.queryAndResponse("/select", req).getResponse();
      Iterator<SolrDocument> docsStreamer = res.getProcessedDocuments();
      while (docsStreamer.hasNext()) {
        SolrDocument doc = docsStreamer.next();
        cleanSolrDocumentFields(doc);
        assertFalse("root doc should not have anonymous child docs", doc.hasChildDocuments());
        assertNull("should not include deleted docs", doc.getFieldValues("toppings"));
      }
    }

    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*, [child limit=1]",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/type_s==donut",
        "/response/docs/[0]/lonely/test_s==testing",
        "/response/docs/[0]/lonely/lonelyGrandChild/test2_s==secondTest",
        // "!" (negate): don't find toppings.  The "limit" kept us from reaching these, which follow
        // lonely.
        "!/response/docs/[0]/toppings/[0]/type_s==Regular");
  }

  @Test
  public void testChildFilterLimitJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);

    try (SolrQueryRequest req =
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*, _nest_path_, " + "[child limit='1' childFilter='toppings/type_s:Regular']",
            "fq",
            fqToExcludeNonTestedDocs)) {
      BasicResultContext res =
          (BasicResultContext) h.queryAndResponse("/select", req).getResponse();
      Iterator<SolrDocument> docsStreamer = res.getProcessedDocuments();
      while (docsStreamer.hasNext()) {
        SolrDocument doc = docsStreamer.next();
        cleanSolrDocumentFields(doc);
        assertFalse("root doc should not have anonymous child docs", doc.hasChildDocuments());
        assertEquals("should only have 1 child doc", 1, doc.getFieldValues("toppings").size());
        assertEquals(
            "should be of type_s:Regular",
            "Regular",
            ((SolrDocument) doc.getFirstValue("toppings")).getFieldValue("type_s"));
      }
    }

    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "id, type_s, toppings, _nest_path_, [child limit='10' childFilter='toppings/type_s:Regular']",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/type_s==donut",
        "/response/docs/[0]/toppings/[0]/type_s==Regular");
  }

  @Test
  public void testExactPath() throws Exception {
    indexSampleData(2);
    String[] tests = {
      "/response/numFound==4",
      "/response/docs/[0]/_nest_path_=='/toppings#0'",
      "/response/docs/[1]/_nest_path_=='/toppings#0'",
      "/response/docs/[2]/_nest_path_=='/toppings#1'",
      "/response/docs/[3]/_nest_path_=='/toppings#1'",
    };

    assertJQ(
        req(
            "q",
            "_nest_path_:*toppings",
            "sort",
            "_nest_path_ asc",
            "fl",
            "*, id_i, _nest_path_",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);

    assertJQ(
        req(
            "q",
            "+_nest_path_:\"/toppings\"",
            "sort",
            "_nest_path_ asc",
            "fl",
            "*, _nest_path_",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);
  }

  @Test
  public void testChildFilterJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    String[] tests =
        new String[] {
          "/response/docs/[0]/type_s==donut", "/response/docs/[0]/toppings/[0]/type_s==Regular",
        };

    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='toppings/type_s:Regular']",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);
  }

  @Test
  public void testGrandChildFilterJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    String[] tests =
        new String[] {
          "/response/docs/[0]/type_s==donut",
          "/response/docs/[0]/toppings/[0]/ingredients/[0]/name_s==cocoa"
        };

    try (SolrQueryRequest req =
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='toppings/ingredients/name_s:cocoa'],",
            "fq",
            fqToExcludeNonTestedDocs)) {
      BasicResultContext res =
          (BasicResultContext) h.queryAndResponse("/select", req).getResponse();
      Iterator<SolrDocument> docsStreamer = res.getProcessedDocuments();
      while (docsStreamer.hasNext()) {
        SolrDocument doc = docsStreamer.next();
        cleanSolrDocumentFields(doc);
        int currDocId = Integer.parseInt((doc.getFirstValue("id")).toString());
        assertEquals(
            "queried docs are not equal to expected output for id: " + currDocId,
            grandChildDocTemplate(currDocId),
            doc.toString());
      }
    }

    // test full path
    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='toppings/ingredients/name_s:cocoa']",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);

    // test partial path
    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='ingredients/name_s:cocoa']",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);

    // test absolute path
    assertJQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='/toppings/ingredients/name_s:cocoa']",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);
  }

  @Test
  public void testNestPathTransformerMatches() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);

    // test partial path
    // should not match any child docs
    assertQ(
        req(
            "q",
            "type_s:donut",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='redients/name_s:cocoa']",
            "fq",
            fqToExcludeNonTestedDocs),
        "//result/doc/str[@name='type_s'][.='donut']",
        "not(//result/doc/arr[@name='toppings'])");
  }

  @Test
  public void testSingularChildFilterJSON() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    String[] tests =
        new String[] {
          "/response/docs/[0]/type_s==cake",
          "/response/docs/[0]/lonely/test_s==testing",
          "/response/docs/[0]/lonely/lonelyGrandChild/test2_s==secondTest"
        };

    assertJQ(
        req(
            "q",
            "type_s:cake",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='lonely/lonelyGrandChild/test2_s:secondTest']",
            "fq",
            fqToExcludeNonTestedDocs),
        tests);
  }

  @Test
  public void testNonRootChildren() throws Exception {
    indexSampleData(numberOfDocsPerNestedTest);
    assertJQ(
        req(
            "q",
            "test_s:testing",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='lonely/lonelyGrandChild/test2_s:secondTest']",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/test_s==testing",
        "/response/docs/[0]/lonelyGrandChild/test2_s==secondTest");

    assertJQ(
        req(
            "q",
            "type_s:Chocolate",
            "sort",
            "id asc",
            "fl",
            "*,[child]",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/type_s==Chocolate",
        "/response/docs/[0]/ingredients/[0]/name_s==cocoa",
        "/response/docs/[0]/ingredients/[1]/name_s==cocoa");
  }

  @Test
  public void testExceptionThrownWParentFilter() {
    expectThrows(
        SolrException.class,
        "Exception was not thrown when parentFilter param was passed to ChildDocTransformer using a nested schema",
        () ->
            assertJQ(
                req(
                    "q",
                    "test_s:testing",
                    "sort",
                    "id asc",
                    "fl",
                    "*,[child childFilter='lonely/lonelyGrandChild/test2_s:secondTest' parentFilter='_nest_path_:\"lonely/\"']",
                    "fq",
                    fqToExcludeNonTestedDocs),
                "/response/docs/[0]/test_s==testing",
                "/response/docs/[0]/lonelyGrandChild/test2_s==secondTest"));
  }

  @Test
  public void testNoChildren() throws Exception {
    final String addDocWoChildren =
        "{\n"
            + "\"add\": {\n"
            + "\"doc\": {\n"
            + "\"id\": "
            + id()
            + ", \n"
            + "\"type_s\": \"cake\", \n"
            + "}\n"
            + "}\n"
            + "}";
    updateJ(addDocWoChildren, null);
    assertU(commit());

    assertJQ(
        req(
            "q",
            "type_s:cake",
            "sort",
            "id asc",
            "fl",
            "*,[child childFilter='lonely/lonelyGrandChild/test2_s:secondTest']",
            "fq",
            fqToExcludeNonTestedDocs),
        "/response/docs/[0]/type_s==cake");
  }

  private void indexSampleData(int numDocs) throws Exception {
    for (int i = 0; i < numDocs; ++i) {
      updateJ(generateDocHierarchy(i), null);
    }
    assertU(commit());
  }

  private static int id() {
    return idCounter.incrementAndGet();
  }

  @SuppressWarnings({"unchecked"})
  private static void cleanSolrDocumentFields(SolrDocument input) {
    for (String fieldName : fieldsToRemove) {
      input.removeFields(fieldName);
    }
    for (Map.Entry<String, Object> field : input) {
      Object val = field.getValue();
      if (val instanceof Collection) {
        Object newVals =
            ((Collection) val)
                .stream().map((item) -> (cleanIndexableField(item))).collect(Collectors.toList());
        input.setField(field.getKey(), newVals);
        continue;
      }
      input.setField(field.getKey(), cleanIndexableField(field.getValue()));
    }
  }

  private static Object cleanIndexableField(Object field) {
    if (field instanceof IndexableField) {
      return ((IndexableField) field).stringValue();
    } else if (field instanceof SolrDocument) {
      cleanSolrDocumentFields((SolrDocument) field);
    }
    return field;
  }

  private static String grandChildDocTemplate(int id) {
    final int docNum =
        id / sumOfDocsPerNestedDocument; // the index of docs sent to solr in the AddUpdateCommand.
    // e.g. first doc is 0
    return "SolrDocument{id="
        + id
        + ", type_s="
        + types[docNum % types.length]
        + ", name_s="
        + names[docNum % names.length]
        + ", "
        + "toppings=["
        + "SolrDocument{id="
        + (id + 3)
        + ", type_s=Regular, "
        + "ingredients=[SolrDocument{id="
        + (id + 4)
        + ", name_s=cocoa}]}, "
        + "SolrDocument{id="
        + (id + 5)
        + ", type_s=Chocolate, "
        + "ingredients=[SolrDocument{id="
        + (id + 6)
        + ", name_s=cocoa}, SolrDocument{id="
        + (id + 7)
        + ", name_s=cocoa}]}]}";
  }

  private static String fullNestedDocTemplate(int id) {
    final int docNum =
        id / sumOfDocsPerNestedDocument; // the index of docs sent to solr in the AddUpdateCommand.
    // e.g. first doc is 0
    boolean doubleIngredient = docNum % 2 == 0;
    String currIngredient = doubleIngredient ? ingredients[1] : ingredientsCycler.next();
    return "SolrDocument{id="
        + id
        + ", type_s="
        + types[docNum % types.length]
        + ", name_s="
        + names[docNum % names.length]
        + ", "
        + "lonely=SolrDocument{id="
        + (id + 1)
        + ", test_s=testing, "
        + "lonelyGrandChild=SolrDocument{id="
        + (id + 2)
        + ", test2_s=secondTest}}, "
        + "toppings=["
        + "SolrDocument{id="
        + (id + 3)
        + ", type_s=Regular, "
        + "ingredients=[SolrDocument{id="
        + (id + 4)
        + ", name_s="
        + currIngredient
        + "}]}, "
        + "SolrDocument{id="
        + (id + 5)
        + ", type_s=Chocolate, "
        + "ingredients=[SolrDocument{id="
        + (id + 6)
        + ", name_s=cocoa}, SolrDocument{id="
        + (id + 7)
        + ", name_s=cocoa}]}]}";
  }

  private static String generateDocHierarchy(int sequence) {
    boolean doubleIngredient = sequence % 2 == 0;
    String currIngredient = doubleIngredient ? ingredients[1] : ingredientsCycler.next();
    return "{\n"
        + "\"add\": {\n"
        + "\"doc\": {\n"
        + "\"id\": "
        + id()
        + ", \n"
        + "\"type_s\": \""
        + types[sequence % types.length]
        + "\", \n"
        + "\"lonely\": {\"id\": "
        + id()
        + ", \"test_s\": \"testing\", \"lonelyGrandChild\": {\"id\": "
        + id()
        + ", \"test2_s\": \"secondTest\"}}, \n"
        + "\"name_s\": "
        + names[sequence % names.length]
        + "\"toppings\": [ \n"
        + "{\"id\": "
        + id()
        + ", \"type_s\":\"Regular\","
        + "\"ingredients\": [{\"id\": "
        + id()
        + ","
        + "\"name_s\": \""
        + currIngredient
        + "\"}]"
        + "},\n"
        + "{\"id\": "
        + id()
        + ", \"type_s\":\"Chocolate\","
        + "\"ingredients\": [{\"id\": "
        + id()
        + ","
        + "\"name_s\": \""
        + ingredients[1]
        + "\"},"
        + "{\"id\": "
        + id()
        + ",\n"
        + "\"name_s\": \""
        + ingredients[1]
        + "\""
        + "}]"
        + "}]\n"
        + "}\n"
        + "}\n"
        + "}";
  }
}
