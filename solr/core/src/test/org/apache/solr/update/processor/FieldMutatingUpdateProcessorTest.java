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

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Function;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.util.ErrorLogMuter;
import org.junit.BeforeClass;

/**
 * Tests the basics of configuring FieldMutatingUpdateProcessors (mainly via
 * TrimFieldUpdateProcessor) and the logic of other various subclasses.
 */
public class FieldMutatingUpdateProcessorTest extends UpdateProcessorTestBase {

  @BeforeClass
  public static void beforeClass() throws Exception {
    initCore("solrconfig-update-processor-chains.xml", "schema12.xml");
  }

  public void testComprehensive() throws Exception {

    final String countMe = "how long is this string?";
    final int count = countMe.length();

    processAdd(
        "comprehensive",
        doc(
            f("id", "1111"),
            f("primary_author_s1", "XXXX", "Adam", "Sam"),
            f("all_authors_s1", "XXXX", "Adam", "Sam"),
            f("foo_is", countMe, 42),
            f("first_foo_l", countMe, -34),
            f("max_foo_l", countMe, -34),
            f("min_foo_l", countMe, -34)));

    assertU(commit());

    assertQ(
        req("id:1111"),
        "//str[@name='primary_author_s1'][.='XXXX']",
        "//str[@name='all_authors_s1'][.='XXXX; Adam; Sam']",
        "//arr[@name='foo_is']/int[1][.='" + count + "']",
        "//arr[@name='foo_is']/int[2][.='42']",
        "//long[@name='max_foo_l'][.='" + count + "']",
        "//long[@name='first_foo_l'][.='" + count + "']",
        "//long[@name='min_foo_l'][.='-34']");
  }

  @SuppressWarnings("UnnecessaryStringBuilder")
  public void testTrimAll() throws Exception {
    SolrInputDocument d = null;

    d =
        processAdd(
            "trim-all",
            doc(
                f("id", "1111"),
                f("name", " Hoss ", new StringBuilder(" Man")),
                f("foo_t", " some text ", "other Text\t"),
                f("foo_d", 42),
                field("foo_s", " string ")));

    assertNotNull(d);

    // simple stuff
    assertEquals("string", d.getFieldValue("foo_s"));
    assertEquals(List.of("some text", "other Text"), List.copyOf(d.getFieldValues("foo_t")));
    assertEquals(List.of("Hoss", "Man"), List.copyOf(d.getFieldValues("name")));

    // slightly more interesting
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));
  }

  public void testTrimAllRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("child_s", " grandchild ");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("child_s", " child ");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("root_s", " root ");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("trim-all", root);

    assertNotNull(d);
    assertEquals("root", root.getFieldValue("root_s"));
    assertEquals("child", child.getFieldValue("child_s"));
    assertEquals("grandchild", grandChild.getFieldValue("child_s"));
  }

  public void testTrimFieldsRecurseIntoUnselectedParentFields() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("name", " grandchild ");
    grandChild.addField("bar_s", " unchanged grandchild ");

    final SolrInputDocument childUnderUnselected = new SolrInputDocument();
    childUnderUnselected.addField("name", " unselected child ");
    childUnderUnselected.addField("foo_t", " unselected text ");
    childUnderUnselected.addField("bar_s", " unchanged child ");
    childUnderUnselected.addField("grandchild_doc", grandChild);

    final SolrInputDocument childUnderSelected = new SolrInputDocument();
    childUnderSelected.addField("name", " selected child ");

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("name", " root ");
    root.addField("bar_s", " unchanged root ");
    root.addField("child_doc", childUnderUnselected);
    root.addField("foo_t", childUnderSelected);

    final SolrInputDocument d = processAdd("trim-fields", root);

    assertNotNull(d);
    assertEquals("root", root.getFieldValue("name"));
    assertEquals("unselected child", childUnderUnselected.getFieldValue("name"));
    assertEquals("unselected text", childUnderUnselected.getFieldValue("foo_t"));
    assertEquals("selected child", childUnderSelected.getFieldValue("name"));
    assertEquals("grandchild", grandChild.getFieldValue("name"));
    assertEquals(" unchanged root ", root.getFieldValue("bar_s"));
    assertEquals(" unchanged child ", childUnderUnselected.getFieldValue("bar_s"));
    assertEquals(" unchanged grandchild ", grandChild.getFieldValue("bar_s"));
  }

  public void testUniqValues() throws Exception {
    final String chain = "uniq-values";
    SolrInputDocument d = null;
    d =
        processAdd(
            chain,
            doc(
                f("id", "1111"),
                f("name", "Hoss", "Man", "Hoss"),
                f("uniq_1_s", "Hoss", "Man", "Hoss"),
                f("uniq_2_s", "Foo", "Hoss", "Man", "Hoss", "Bar"),
                f("uniq_3_s", 5.0F, 23, "string", 5.0F)));

    assertNotNull(d);

    assertEquals(List.of("Hoss", "Man", "Hoss"), List.copyOf(d.getFieldValues("name")));
    assertEquals(List.of("Hoss", "Man"), List.copyOf(d.getFieldValues("uniq_1_s")));
    assertEquals(List.of("Foo", "Hoss", "Man", "Bar"), List.copyOf(d.getFieldValues("uniq_2_s")));
    assertEquals(List.of(5.0F, 23, "string"), List.copyOf(d.getFieldValues("uniq_3_s")));
  }

  public void testTrimFields() throws Exception {
    for (String chain : List.of("trim-fields", "trim-fields-arr")) {
      SolrInputDocument d = null;
      d =
          processAdd(
              chain,
              doc(
                  f("id", "1111"),
                  f("name", " Hoss ", " Man"),
                  f("foo_t", " some text ", "other Text\t"),
                  f("foo_s", " string ")));

      assertNotNull(d);

      assertEquals(" string ", d.getFieldValue("foo_s"));
      assertEquals(List.of("some text", "other Text"), List.copyOf(d.getFieldValues("foo_t")));
      assertEquals(List.of("Hoss", "Man"), List.copyOf(d.getFieldValues("name")));
    }
  }

  public void testTrimField() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-field",
            doc(
                f("id", "1111"),
                f("name", " Hoss ", " Man"),
                f("foo_t", " some text ", "other Text\t"),
                f("foo_s", " string ")));

    assertNotNull(d);

    assertEquals(" string ", d.getFieldValue("foo_s"));
    assertEquals(List.of("some text", "other Text"), List.copyOf(d.getFieldValues("foo_t")));
    assertEquals(List.of(" Hoss ", " Man"), List.copyOf(d.getFieldValues("name")));
  }

  public void testTrimRegex() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-field-regexes",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foozat_s", " string2 "),
                f("bar_t", " string3 "),
                f("bar_s", " string4 ")));

    assertNotNull(d);

    assertEquals("string1", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foozat_s"));
    assertEquals(" string3 ", d.getFieldValue("bar_t"));
    assertEquals("string4", d.getFieldValue("bar_s"));
  }

  public void testTrimTypes() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-types",
            doc(
                f("id", "1111"),
                f("foo_sw", " string0 "),
                f("name", " string1 "),
                f("title", " string2 "),
                f("bar_t", " string3 "),
                f("bar_s", " string4 ")));

    assertNotNull(d);

    assertEquals("string0", d.getFieldValue("foo_sw"));
    assertEquals("string1", d.getFieldValue("name"));
    assertEquals("string2", d.getFieldValue("title"));
    assertEquals(" string3 ", d.getFieldValue("bar_t"));
    assertEquals(" string4 ", d.getFieldValue("bar_s"));
  }

  public void testTrimClasses() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-classes",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 ")));

    assertNotNull(d);

    assertEquals(" string1 ", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals("string3", d.getFieldValue("bar_dt"));
  }

  public void testTrimMultipleRules() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-multi",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 ")));

    assertNotNull(d);

    assertEquals(" string1 ", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals(" string3 ", d.getFieldValue("bar_dt"));
  }

  public void testTrimExclusions() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "trim-most",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 ")));

    assertNotNull(d);

    assertEquals(" string1 ", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals("string3", d.getFieldValue("bar_dt"));

    d =
        processAdd(
            "trim-many",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 "),
                f("bar_HOSS_s", " string4 ")));

    assertNotNull(d);

    assertEquals("string1", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals("string3", d.getFieldValue("bar_dt"));
    assertEquals(" string4 ", d.getFieldValue("bar_HOSS_s"));

    d =
        processAdd(
            "trim-few",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 "),
                f("bar_HOSS_s", " string4 ")));

    assertNotNull(d);

    assertEquals("string1", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals(" string3 ", d.getFieldValue("bar_dt"));
    assertEquals(" string4 ", d.getFieldValue("bar_HOSS_s"));

    d =
        processAdd(
            "trim-some",
            doc(
                f("id", "1111"),
                f("foo_t", " string1 "),
                f("foo_s", " string2 "),
                f("bar_dt", " string3 "),
                f("bar_HOSS_s", " string4 ")));

    assertNotNull(d);

    assertEquals("string1", d.getFieldValue("foo_t"));
    assertEquals("string2", d.getFieldValue("foo_s"));
    assertEquals("string3", d.getFieldValue("bar_dt"));
    assertEquals("string4", d.getFieldValue("bar_HOSS_s"));
  }

  public void testRemoveBlanks() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "remove-all-blanks",
            doc(
                f("id", "1111"),
                f("foo_s", "string1", ""),
                f("bar_dt", "string2", "", "string3"),
                f("yak_t", ""),
                f("foo_d", 42)));

    assertNotNull(d);

    assertEquals(List.of("string1"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals(List.of("string2", "string3"), List.copyOf(d.getFieldValues("bar_dt")));
    assertFalse("shouldn't be any values for yak_t", d.containsKey("yak_t"));
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));
  }

  public void testRemoveBlanksRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("foo_s", "grandchild");
    grandChild.addField("yak_t", "");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("foo_s", "");
    child.addField("yak_t", "child");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "1111");
    root.addField("foo_s", "root");
    root.addField("yak_t", "");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("remove-all-blanks", root);

    assertNotNull(d);
    assertEquals(List.of("root"), List.copyOf(root.getFieldValues("foo_s")));
    assertFalse(root.containsKey("yak_t"));
    assertFalse(child.containsKey("foo_s"));
    assertEquals(List.of("child"), List.copyOf(child.getFieldValues("yak_t")));
    assertEquals(List.of("grandchild"), List.copyOf(grandChild.getFieldValues("foo_s")));
    assertFalse(grandChild.containsKey("yak_t"));
  }

  public void testStrLength() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "length-none",
            doc(
                f("id", "1111"),
                f("foo_s", "string1", "string222"),
                f("bar_dt", "string3"),
                f("yak_t", ""),
                f("foo_d", 42)));

    assertNotNull(d);

    assertEquals(List.of("string1", "string222"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals("string3", d.getFieldValue("bar_dt"));
    assertEquals("", d.getFieldValue("yak_t"));
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));

    d =
        processAdd(
            "length-some",
            doc(
                f("id", "1111"),
                f("foo_s", "string1", "string222"),
                f("bar_dt", "string3"),
                f("yak_t", ""),
                f("foo_d", 42)));

    assertNotNull(d);

    assertEquals(List.of(7, 9), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals("string3", d.getFieldValue("bar_dt"));
    assertEquals(0, d.getFieldValue("yak_t"));
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));
  }

  public void testRegexReplace() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "regex-replace",
            doc(
                f("id", "doc1"),
                f("content", "This is         a text\t with a lot\n     of whitespace"),
                f("title", "This\ttitle     has a lot of    spaces")));

    assertNotNull(d);

    assertEquals("ThisXisXaXtextXwithXaXlotXofXwhitespace", d.getFieldValue("content"));
    assertEquals("ThisXtitleXhasXaXlotXofXspaces", d.getFieldValue("title"));

    // literalReplacement = true
    d =
        processAdd(
            "regex-replace-literal-true",
            doc(
                f("id", "doc2"),
                f("content", "Let's try this one"),
                f("title", "Let's try try this one")));

    assertNotNull(d);

    assertEquals("Let's <$1> this one", d.getFieldValue("content"));
    assertEquals("Let's <$1> <$1> this one", d.getFieldValue("title"));

    // literalReplacement is not specified, defaults to true
    d =
        processAdd(
            "regex-replace-literal-default-true",
            doc(
                f("id", "doc3"),
                f("content", "Let's try this one"),
                f("title", "Let's try try this one")));

    assertNotNull(d);

    assertEquals("Let's <$1> this one", d.getFieldValue("content"));
    assertEquals("Let's <$1> <$1> this one", d.getFieldValue("title"));

    // if user passes literalReplacement as a string param instead of boolean
    d =
        processAdd(
            "regex-replace-literal-str-true",
            doc(
                f("id", "doc4"),
                f("content", "Let's try this one"),
                f("title", "Let's try try this one")));

    assertNotNull(d);

    assertEquals("Let's <$1> this one", d.getFieldValue("content"));
    assertEquals("Let's <$1> <$1> this one", d.getFieldValue("title"));

    // This is with literalReplacement = false
    d =
        processAdd(
            "regex-replace-literal-false",
            doc(
                f("id", "doc5"),
                f("content", "Let's try this one"),
                f("title", "Let's try try this one")));

    assertNotNull(d);

    assertEquals("Let's <try> this one", d.getFieldValue("content"));
    assertEquals("Let's <try> <try> this one", d.getFieldValue("title"));
  }

  public void testRegexReplaceRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("content", "grand child text");
    grandChild.addField("title", "grand child title");
    grandChild.addField("other_s", "grand child other");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("content", "child text");
    child.addField("title", "child title");
    child.addField("other_s", "child other");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "regex-root");
    root.addField("content", "root text");
    root.addField("title", "root title");
    root.addField("other_s", "root other");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("regex-replace", root);

    assertNotNull(d);
    assertEquals("rootXtext", root.getFieldValue("content"));
    assertEquals("rootXtitle", root.getFieldValue("title"));
    assertEquals("root other", root.getFieldValue("other_s"));
    assertEquals("childXtext", child.getFieldValue("content"));
    assertEquals("childXtitle", child.getFieldValue("title"));
    assertEquals("child other", child.getFieldValue("other_s"));
    assertEquals("grandXchildXtext", grandChild.getFieldValue("content"));
    assertEquals("grandXchildXtitle", grandChild.getFieldValue("title"));
    assertEquals("grand child other", grandChild.getFieldValue("other_s"));
  }

  public void testFirstValue() throws Exception {
    SolrInputDocument d = null;

    d =
        processAdd(
            "first-value",
            doc(
                f("id", "1111"),
                f("foo_s", "string1", "string222"),
                f("bar_s", "string3"),
                f("yak_t", "string4", "string5")));

    assertNotNull(d);

    assertEquals(List.of("string1"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals(List.of("string3"), List.copyOf(d.getFieldValues("bar_s")));
    assertEquals(List.of("string4", "string5"), List.copyOf(d.getFieldValues("yak_t")));
  }

  public void testLastValue() throws Exception {
    SolrInputDocument d = null;

    // basics

    d =
        processAdd(
            "last-value",
            doc(
                f("id", "1111"),
                f("foo_s", "string1", "string222"),
                f("bar_s", "string3"),
                f("yak_t", "string4", "string5")));

    assertNotNull(d);

    assertEquals(List.of("string222"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals(List.of("string3"), List.copyOf(d.getFieldValues("bar_s")));
    assertEquals(List.of("string4", "string5"), List.copyOf(d.getFieldValues("yak_t")));

    // test optimizations (and force test of defaults)

    SolrInputField special = null;

    // test something that's definitely a SortedSet

    special = new SolrInputField("foo_s");
    special.setValue(new TreeSet<>(List.of("ggg", "first", "last", "hhh")));

    d = processAdd("last-value", doc(f("id", "1111"), special));

    assertNotNull(d);

    assertEquals("last", d.getFieldValue("foo_s"));

    // test something that's definitely a List

    special = new SolrInputField("foo_s");
    special.setValue(List.of("first", "ggg", "hhh", "last"));

    d = processAdd("last-value", doc(f("id", "1111"), special));

    assertNotNull(d);

    assertEquals("last", d.getFieldValue("foo_s"));

    // test something that is definitely not a List or SortedSet
    // (ie: get default behavior of Collection using iterator)

    special = new SolrInputField("foo_s");
    special.setValue(new LinkedHashSet<>(List.of("first", "ggg", "hhh", "last")));

    d = processAdd("last-value", doc(f("id", "1111"), special));

    assertNotNull(d);

    assertEquals("last", d.getFieldValue("foo_s"));
  }

  @SuppressWarnings("try")
  public void testMinValue() throws Exception {
    SolrInputDocument d = null;

    d =
        processAdd(
            "min-value",
            doc(
                f("id", "1111"),
                f("foo_s", "zzz", "aaa", "bbb"),
                f("foo_i", 42, 128, -3),
                f("bar_s", "aaa"),
                f("yak_t", "aaa", "bbb")));

    assertNotNull(d);

    assertEquals(List.of("aaa"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals(List.of(-3), List.copyOf(d.getFieldValues("foo_i")));
    assertEquals(List.of("aaa"), List.copyOf(d.getFieldValues("bar_s")));
    assertEquals(List.of("aaa", "bbb"), List.copyOf(d.getFieldValues("yak_t")));

    // failure when un-comparable

    SolrException error = null;
    try (ErrorLogMuter ignored = ErrorLogMuter.regex(".*Unable to mutate field.*")) {
      d =
          processAdd(
              "min-value",
              doc(
                  f("id", "1111"),
                  f("foo_s", "zzz", 42, "bbb"),
                  f("bar_s", "aaa"),
                  f("yak_t", "aaa", "bbb")));
    } catch (SolrException e) {
      error = e;
    }
    assertNotNull("no error on un-comparable values", error);
    assertTrue("error doesn't mention field name", error.getMessage().contains("foo_s"));
  }

  @SuppressWarnings("try")
  public void testMaxValue() throws Exception {
    SolrInputDocument d = null;

    d =
        processAdd(
            "max-value",
            doc(
                f("id", "1111"),
                f("foo_s", "zzz", "aaa", "bbb"),
                f("foo_i", 42, 128, -3),
                f("bar_s", "aaa"),
                f("yak_t", "aaa", "bbb")));

    assertNotNull(d);

    assertEquals(List.of("zzz"), List.copyOf(d.getFieldValues("foo_s")));
    assertEquals(List.of(128), List.copyOf(d.getFieldValues("foo_i")));
    assertEquals(List.of("aaa"), List.copyOf(d.getFieldValues("bar_s")));
    assertEquals(List.of("aaa", "bbb"), List.copyOf(d.getFieldValues("yak_t")));

    // failure when un-comparable

    SolrException error = null;
    try (ErrorLogMuter ignored = ErrorLogMuter.regex(".*Unable to mutate field.*")) {
      d =
          processAdd(
              "min-value",
              doc(
                  f("id", "1111"),
                  f("foo_s", "zzz", 42, "bbb"),
                  f("bar_s", "aaa"),
                  f("yak_t", "aaa", "bbb")));
    } catch (SolrException e) {
      error = e;
    }
    assertNotNull("no error on un-comparable values", error);
    assertTrue("error doesn't mention field name", error.getMessage().contains("foo_s"));
  }

  public void testSubsetValueProcessorsRecurseIntoNestedDocuments() throws Exception {
    List<String> ordered = List.of("first", "second");
    List<String> orderedBar = List.of("bar first", "bar second");
    assertSubsetValueAtEveryLevel("first-value", ordered, orderedBar, "first", "bar first", null);
    assertSubsetValueAtEveryLevel("last-value", ordered, orderedBar, "second", "bar second", null);

    List<String> unordered = List.of("zzz", "aaa", "mmm");
    assertSubsetValueAtEveryLevel(
        "min-value", unordered, unordered, "aaa", "aaa", List.of(1, 2, 3));
    assertSubsetValueAtEveryLevel(
        "max-value", unordered, unordered, "zzz", "zzz", List.of(5, 8, 9));
  }

  private static final List<String> SUBSET_LEVELS = List.of("root", "child", "grand");

  /** A root document with a child and a grandchild, each with level-prefixed values. */
  private static List<SolrInputDocument> subsetTree(
      List<String> fooValues, List<String> barValues) {
    List<List<Integer>> ints = List.of(List.of(4, 1, 5), List.of(6, 2, 8), List.of(9, 3, 7));
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < SUBSET_LEVELS.size(); i++) {
      String level = SUBSET_LEVELS.get(i);
      SolrInputDocument doc = new SolrInputDocument();
      fooValues.forEach(v -> doc.addField("foo_s", level + " " + v));
      ints.get(i).forEach(n -> doc.addField("foo_i", n));
      barValues.forEach(v -> doc.addField("bar_s", level + " " + v));
      doc.addField("other_s", level + " untouched");
      docs.add(doc);
    }
    docs.get(0).addField("id", "subset-root");
    docs.get(0).addChildDocument(docs.get(1));
    docs.get(1).addChildDocument(docs.get(2));
    return docs;
  }

  private void assertSubsetValueAtEveryLevel(
      String chain,
      List<String> fooValues,
      List<String> barValues,
      String expectedFoo,
      String expectedBar,
      List<Integer> expectedInts)
      throws Exception {
    List<SolrInputDocument> docs = subsetTree(fooValues, barValues);
    assertNotNull(processAdd(chain, docs.get(0)));
    for (int i = 0; i < docs.size(); i++) {
      String level = SUBSET_LEVELS.get(i);
      SolrInputDocument doc = docs.get(i);
      assertEquals(List.of(level + " " + expectedFoo), List.copyOf(doc.getFieldValues("foo_s")));
      assertEquals(List.of(level + " " + expectedBar), List.copyOf(doc.getFieldValues("bar_s")));
      assertEquals(List.of(level + " untouched"), List.copyOf(doc.getFieldValues("other_s")));
      if (expectedInts != null) {
        assertEquals(List.of(expectedInts.get(i)), List.copyOf(doc.getFieldValues("foo_i")));
      }
    }
  }

  public void testHtmlStrip() throws Exception {
    SolrInputDocument d = null;

    d =
        processAdd(
            "html-strip",
            doc(
                f("id", "1111"),
                f("html_s", "<body>hi &amp; bye", "aaa", "bbb"),
                f("bar_s", "<body>hi &amp; bye")));

    assertNotNull(d);

    assertEquals(List.of("hi & bye", "aaa", "bbb"), List.copyOf(d.getFieldValues("html_s")));
    assertEquals("<body>hi &amp; bye", d.getFieldValue("bar_s"));
  }

  public void testHtmlStripRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("html_s", "<i>grand</i> child");
    grandChild.addField("bar_s", "<i>grand</i> untouched");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("html_s", "<p>child</p>");
    child.addField("bar_s", "<p>child untouched</p>");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "html-root");
    root.addField("html_s", "<b>root</b>");
    root.addField("bar_s", "<b>root untouched</b>");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("html-strip", root);

    assertNotNull(d);
    assertEquals("root", root.getFieldValue("html_s"));
    assertEquals("<b>root untouched</b>", root.getFieldValue("bar_s"));
    assertEquals("child", child.getFieldValue("html_s"));
    assertEquals("<p>child untouched</p>", child.getFieldValue("bar_s"));
    assertEquals("grand child", grandChild.getFieldValue("html_s"));
    assertEquals("<i>grand</i> untouched", grandChild.getFieldValue("bar_s"));
  }

  public void testTruncate() throws Exception {
    SolrInputDocument d = null;

    d = processAdd("truncate", doc(f("id", "1111"), f("trunc", "123456789", "", 42, "abcd")));

    assertNotNull(d);

    assertEquals(List.of("12345", "", 42, "abcd"), List.copyOf(d.getFieldValues("trunc")));
  }

  public void testTruncateRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("trunc", "grandchild");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("trunc", "child");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "trunc-root");
    root.addField("trunc", "root-value");
    root.addField("other_s", "root-value");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("truncate", root);

    assertNotNull(d);
    assertEquals("root-", root.getFieldValue("trunc"));
    assertEquals("root-value", root.getFieldValue("other_s"));
    assertEquals("child", child.getFieldValue("trunc"));
    assertEquals("grand", grandChild.getFieldValue("trunc"));
  }

  public void testStrLengthRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("foo_s", "grandchild");
    grandChild.addField("yak_t", "grand yak");
    grandChild.addField("bar_dt", "grand bar");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("foo_s", "child");
    child.addField("yak_t", "");
    child.addField("bar_dt", "child bar");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "length-root");
    root.addField("foo_s", "root");
    root.addField("yak_t", "yak");
    root.addField("bar_dt", "root bar");
    root.addField("foo_d", 42);
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("length-some", root);

    assertNotNull(d);
    assertEquals(List.of(4), List.copyOf(root.getFieldValues("foo_s")));
    assertEquals(List.of(3), List.copyOf(root.getFieldValues("yak_t")));
    assertEquals("root bar", root.getFieldValue("bar_dt"));
    assertEquals(42, root.getFieldValue("foo_d"));
    assertEquals(List.of(5), List.copyOf(child.getFieldValues("foo_s")));
    assertEquals(List.of(0), List.copyOf(child.getFieldValues("yak_t")));
    assertEquals("child bar", child.getFieldValue("bar_dt"));
    assertEquals(List.of(10), List.copyOf(grandChild.getFieldValues("foo_s")));
    assertEquals(List.of(9), List.copyOf(grandChild.getFieldValues("yak_t")));
    assertEquals("grand bar", grandChild.getFieldValue("bar_dt"));
  }

  public void testIgnore() throws Exception {

    IndexSchema schema = h.getCore().getLatestSchema();
    assertNull(
        "test expects 'foo_giberish' to not be a valid field, looks like schema was changed out from under us",
        schema.getFieldTypeNoEx("foo_giberish"));
    assertNull(
        "test expects 'bar_giberish' to not be a valid field, looks like schema was changed out from under us",
        schema.getFieldTypeNoEx("bar_giberish"));
    assertNotNull(
        "test expects 't_raw' to be a valid field, looks like schema was changed out from under us",
        schema.getFieldTypeNoEx("t_raw"));
    assertNotNull(
        "test expects 'foo_s' to be a valid field, looks like schema was changed out from under us",
        schema.getFieldTypeNoEx("foo_s"));

    SolrInputDocument d = null;

    d =
        processAdd(
            "ignore-not-in-schema",
            doc(
                f("id", "1111"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));

    assertNotNull(d);
    assertFalse(d.containsKey("bar_giberish"));
    assertFalse(d.containsKey("foo_giberish"));
    assertEquals(List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("t_raw")));
    assertEquals("hoss", d.getFieldValue("foo_s"));

    d =
        processAdd(
            "ignore-some",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));

    assertNotNull(d);
    assertEquals(
        List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("foo_giberish")));
    assertEquals(
        List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("bar_giberish")));
    assertFalse(d.containsKey("t_raw"));
    assertEquals("hoss", d.getFieldValue("foo_s"));

    d =
        processAdd(
            "ignore-not-in-schema-explicit-selector",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertFalse(d.containsKey("foo_giberish"));
    assertFalse(d.containsKey("bar_giberish"));
    assertEquals(List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("t_raw")));
    assertEquals("hoss", d.getFieldValue("foo_s"));

    d =
        processAdd(
            "ignore-not-in-schema-and-foo-name-prefix",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertFalse(d.containsKey("foo_giberish"));
    assertEquals(
        List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("bar_giberish")));
    assertEquals(List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("t_raw")));
    assertEquals("hoss", d.getFieldValue("foo_s"));

    d =
        processAdd(
            "ignore-foo-name-prefix-except-not-schema",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertEquals(
        List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("foo_giberish")));
    assertEquals(
        List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("bar_giberish")));
    assertEquals(List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("t_raw")));
    assertFalse(d.containsKey("foo_s"));

    d =
        processAdd(
            "ignore-in-schema",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertTrue(d.containsKey("foo_giberish"));
    assertTrue(d.containsKey("bar_giberish"));
    assertFalse(d.containsKey("id"));
    assertFalse(d.containsKey("t_raw"));
    assertFalse(d.containsKey("foo_s"));

    d =
        processAdd(
            "ignore-not-in-schema-explicit-str-selector",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertFalse(d.containsKey("foo_giberish"));
    assertFalse(d.containsKey("bar_giberish"));
    assertEquals(List.of("123456789", "", 42, "abcd"), List.copyOf(d.getFieldValues("t_raw")));
    assertEquals("hoss", d.getFieldValue("foo_s"));

    d =
        processAdd(
            "ignore-in-schema-str-selector",
            doc(
                f("id", "1111"),
                f("foo_giberish", "123456789", "", 42, "abcd"),
                f("bar_giberish", "123456789", "", 42, "abcd"),
                f("t_raw", "123456789", "", 42, "abcd"),
                f("foo_s", "hoss")));
    assertNotNull(d);
    assertTrue(d.containsKey("foo_giberish"));
    assertTrue(d.containsKey("bar_giberish"));
    assertFalse(d.containsKey("id"));
    assertFalse(d.containsKey("t_raw"));
    assertFalse(d.containsKey("foo_s"));
  }

  public void testIgnoreRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("grand_giberish", "ignore me");
    grandChild.addField("foo_s", "grandchild");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("child_giberish", "ignore me too");
    child.addField("foo_s", "child");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "1111");
    root.addField("foo_s", "root");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("ignore-not-in-schema", root);

    assertNotNull(d);
    assertEquals("root", root.getFieldValue("foo_s"));
    assertEquals("child", child.getFieldValue("foo_s"));
    assertEquals("grandchild", grandChild.getFieldValue("foo_s"));
    assertFalse(child.containsKey("child_giberish"));
    assertFalse(grandChild.containsKey("grand_giberish"));
  }

  public void testCountValues() throws Exception {

    SolrInputDocument d = null;

    // trivial
    d = processAdd("count", doc(f("id", "1111"), f("count_field", "aaa", "bbb", "ccc")));

    assertNotNull(d);
    assertEquals(3, d.getFieldValue("count_field"));

    // edge case: no values to count, means no count
    // (use default if you want one)
    d = processAdd("count", doc(f("id", "1111")));

    assertNotNull(d);
    assertFalse(d.containsKey("count_field"));

    // typical usecase: clone and count
    d =
        processAdd(
            "clone-then-count",
            doc(
                f("id", "1111"),
                f("category", "scifi", "war", "space"),
                f("editors", "John W. Campbell"),
                f("list_price", 1000)));
    assertNotNull(d);
    assertEquals(List.of("scifi", "war", "space"), List.copyOf(d.getFieldValues("category")));
    assertEquals(3, d.getFieldValue("category_count"));
    assertEquals(List.of("John W. Campbell"), List.copyOf(d.getFieldValues("editors")));
    assertEquals(1000, d.getFieldValue("list_price"));

    // typical use case: clone and count demonstrating default
    d =
        processAdd(
            "clone-then-count",
            doc(f("id", "1111"), f("editors", "Anonymous"), f("list_price", 1000)));
    assertNotNull(d);
    assertEquals(0, d.getFieldValue("category_count"));
    assertEquals(List.of("Anonymous"), List.copyOf(d.getFieldValues("editors")));
    assertEquals(1000, d.getFieldValue("list_price"));
  }

  public void testAtomicOperandsOptOut() throws Exception {
    Function<SolrInputField, SolrInputField> upperCaseValues =
        src -> {
          SolrInputField result = new SolrInputField(src.getName());
          List<Object> values = new ArrayList<>();
          for (Object value : src.getValues()) {
            values.add(value instanceof String ? ((String) value).toUpperCase(Locale.ROOT) : value);
          }
          result.setValue(values.size() == 1 ? values.get(0) : values);
          return result;
        };

    UpdateRequestProcessor optOut =
        FieldMutatingUpdateProcessor.mutator(fieldName -> true, null, upperCaseValues, false);

    SolrInputDocument d;
    for (Map<String, ?> ops :
        List.of(
            Map.of("add", "aaa"), Map.of("remove", "aaa"), Map.of("set", List.of("aaa", "bbb")))) {
      d = runProcessor(optOut, doc(f("id", "1111"), f("ops", ops)));
      assertEquals(ops, d.getFieldValue("ops"));
    }

    // plain values are still mutated as a whole field
    d = runProcessor(optOut, doc(f("id", "1111"), f("name", "aaa", "bbb")));
    assertEquals(List.of("AAA", "BBB"), List.copyOf(d.getFieldValues("name")));

    // with the opt-in, the same function mutates the operands instead
    UpdateRequestProcessor optIn =
        FieldMutatingUpdateProcessor.mutator(fieldName -> true, null, upperCaseValues, true);
    d = runProcessor(optIn, doc(f("id", "1111"), f("ops", Map.of("add", "aaa"))));
    assertEquals(Map.of("add", "AAA"), d.getFieldValue("ops"));
  }

  public void testAtomicSetOfBlankClearsField() throws Exception {
    SolrInputDocument d =
        processAdd(
            "remove-all-blanks",
            doc(
                f("id", "1111"),
                f("empty_list", Map.of("set", List.of())),
                f("blank_string", Map.of("set", "")),
                f("mixed", Map.of("add", List.of("", "x")))));
    for (String field : List.of("empty_list", "blank_string")) {
      Map<?, ?> ops = (Map<?, ?>) d.getFieldValue(field);
      assertTrue(field + " should keep its set operation", ops.containsKey("set"));
      assertNull(field + " should be cleared", ops.get("set"));
    }
    assertEquals(Map.of("add", "x"), d.getFieldValue("mixed"));
  }

  public void testAtomicAddOfBlankStaysAtomic() throws Exception {
    // if the only atomic field were removed, the update would overwrite the stored document
    for (String op : List.of("add", "add-distinct")) {
      SolrInputDocument d =
          processAdd("remove-all-blanks", doc(f("id", "1111"), f("blank", Map.of(op, ""))));
      assertEquals(op, Map.of(op, List.of()), d.getFieldValue("blank"));
      try (SolrQueryRequest req = req()) {
        AddUpdateCommand cmd = new AddUpdateCommand(req);
        cmd.solrDoc = d;
        assertTrue(op, AtomicUpdateDocumentMerger.isAtomicUpdate(cmd));
      }
    }
  }

  public void testAtomicRemoveOfBlankKeepsOriginalOperand() throws Exception {
    SolrInputDocument d =
        processAdd(
            "remove-all-blanks", doc(f("id", "1111"), f("blank_remove", Map.of("remove", ""))));
    assertEquals(Map.of("remove", ""), d.getFieldValue("blank_remove"));

    d =
        processAdd(
            "remove-all-blanks",
            doc(f("id", "1111"), f("mixed_remove", Map.of("remove", List.of("", "x")))));
    assertEquals(Map.of("remove", List.of("", "x")), d.getFieldValue("mixed_remove"));
  }

  public void testAtomicOperandRenameRejected() {
    UpdateRequestProcessor rename =
        FieldMutatingUpdateProcessor.mutator(
            fieldName -> true,
            null,
            src -> {
              SolrInputField renamed = new SolrInputField("other");
              renamed.setValue(src.getValue());
              return renamed;
            },
            true);
    SolrException e =
        expectThrows(
            SolrException.class,
            () -> runProcessor(rename, doc(f("id", "1111"), f("ops", Map.of("add", "x")))));
    assertEquals(SolrException.ErrorCode.SERVER_ERROR.code, e.code());
  }

  public void testAtomicOperationsWithoutValuesNotPassedToMutate() throws Exception {
    UpdateRequestProcessor rejectMaps =
        FieldMutatingUpdateProcessor.mutator(
            fieldName -> true,
            null,
            src -> {
              for (Object value : src.getValues()) {
                assertFalse("mutate got an atomic update map", value instanceof Map);
              }
              return src;
            },
            true);
    Map<String, Object> ops = Map.of("inc", 1, "removeregex", "x.*");
    SolrInputDocument d = runProcessor(rejectMaps, doc(f("id", "1111"), f("ops", ops)));
    assertEquals(ops, d.getFieldValue("ops"));
  }

  public void testChildDocumentInAtomicOperationMutated() throws Exception {
    SolrInputDocument child = doc(f("id", "2222"), f("blank", ""), f("name", "x"));
    SolrInputDocument d =
        processAdd("remove-all-blanks", doc(f("id", "1111"), f("reviews", Map.of("add", child))));
    assertSame(child, ((Map<?, ?>) d.getFieldValue("reviews")).get("add"));
    assertNull(child.getField("blank"));
    assertEquals("x", child.getFieldValue("name"));
  }

  public void testAtomicOperandsOfChildDocumentNotMutated() throws Exception {
    SolrInputDocument child = doc(f("id", "2222"), f("set", ""), f("add", "x"));
    SolrInputDocument d = processAdd("remove-all-blanks", doc(f("id", "1111"), f("review", child)));
    assertSame(child, d.getFieldValue("review"));
  }

  public void testAtomicOperandsOfWholeFieldProcessorsNotMutated() throws Exception {
    Map<String, List<String>> remove = Map.of("remove", List.of("aaa", "bbb"));
    Map<String, String> fieldByChain =
        Map.of("first-value", "foo_s", "last-value", "foo_s", "concat-defaults", "foo_s1");
    for (Map.Entry<String, String> chainAndField : fieldByChain.entrySet()) {
      String field = chainAndField.getValue();
      SolrInputDocument d =
          processAdd(chainAndField.getKey(), doc(f("id", "1111"), f(field, remove)));
      assertEquals(chainAndField.getKey(), remove, d.getFieldValue(field));
    }

    SolrInputDocument d =
        processAdd(
            "ignore-not-in-schema",
            doc(f("id", "1111"), f("not_in_schema", Map.of("add", "x", "removeregex", "y.*"))));
    assertNull(d.getField("not_in_schema"));

    // a child document inside an atomic operation is a whole document, so it is still processed
    SolrInputDocument child = doc(f("id", "2222"), f("not_in_schema", "x"), f("name", "y"));
    processAdd("ignore-not-in-schema", doc(f("id", "1111"), f("reviews_s", Map.of("add", child))));
    assertNull(child.getField("not_in_schema"));
    assertEquals("y", child.getFieldValue("name"));
  }

  private static SolrInputDocument runProcessor(
      UpdateRequestProcessor processor, SolrInputDocument doc) throws Exception {
    AddUpdateCommand cmd = new AddUpdateCommand(null);
    cmd.solrDoc = doc;
    processor.processAdd(cmd);
    return doc;
  }

  public void testConcatDefaults() throws Exception {
    SolrInputDocument d = null;
    d =
        processAdd(
            "concat-defaults",
            doc(
                f("id", "1111", "222"),
                f("attr_foo", "string1", "string2"),
                f("foo_s1", "string3", "string4"),
                f("bar_dt", "string5", "string6"),
                f("bar_HOSS_s", "string7", "string8"),
                f("foo_d", 42)));

    assertNotNull(d);

    assertEquals("1111, 222", d.getFieldValue("id"));
    assertEquals(List.of("string1", "string2"), List.copyOf(d.getFieldValues("attr_foo")));
    assertEquals("string3, string4", d.getFieldValue("foo_s1"));
    assertEquals(List.of("string5", "string6"), List.copyOf(d.getFieldValues("bar_dt")));
    assertEquals(List.of("string7", "string8"), List.copyOf(d.getFieldValues("bar_HOSS_s")));
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));
  }

  public void testConcatExplicit() throws Exception {
    doSimpleDelimTest("concat-field", ", ");
  }

  public void testConcatExplicitWithDelim() throws Exception {
    doSimpleDelimTest("concat-type-delim", "; ");
  }

  public void testConcatFieldRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("foo_s", "grandchild-a");
    grandChild.addField("foo_s", "grandchild-b");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("foo_s", "child-a");
    child.addField("foo_s", "child-b");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("foo_s", "root-a");
    root.addField("foo_s", "root-b");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("concat-field", root);

    assertNotNull(d);
    assertEquals("root-a, root-b", root.getFieldValue("foo_s"));
    assertEquals("child-a, child-b", child.getFieldValue("foo_s"));
    assertEquals("grandchild-a, grandchild-b", grandChild.getFieldValue("foo_s"));
  }

  public void testCountRecurseIntoNestedDocuments() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("count_field", "grandchild-a");
    grandChild.addField("count_field", "grandchild-b");
    grandChild.addField("count_field", "grandchild-c");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("count_field", "child-a");
    child.addField("count_field", "child-b");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("id", "1111");
    root.addField("count_field", "root-a");
    root.addField("count_field", "root-b");
    root.addField("count_field", "root-c");
    root.addField("count_field", "root-d");
    root.addChildDocument(child);

    final SolrInputDocument d = processAdd("count", root);

    assertNotNull(d);
    assertEquals(4, root.getFieldValue("count_field"));
    assertEquals(2, child.getFieldValue("count_field"));
    assertEquals(3, grandChild.getFieldValue("count_field"));
  }

  public void testMutatingProcessorsVisitSharedNestedDocumentsOnce() throws Exception {
    final SolrInputDocument grandChild = new SolrInputDocument();
    grandChild.addField("child_s", "grandchild");

    final SolrInputDocument child = new SolrInputDocument();
    child.addField("child_s", "child");
    child.addChildDocument(grandChild);

    final SolrInputDocument root = new SolrInputDocument();
    root.addField("root_s", "root");
    root.addField("children", child);
    root.addField("other_children", child);
    root.addChildDocument(child);

    final FieldMutatingUpdateProcessor processor =
        new FieldMutatingUpdateProcessor(fname -> fname.endsWith("_s"), null) {
          @Override
          protected SolrInputField mutate(SolrInputField src) {
            final SolrInputField dest = new SolrInputField(src.getName());
            for (Object value : src.getValues()) {
              dest.addValue("mutated-" + value);
            }
            return dest;
          }
        };

    addWith(processor, root);

    assertEquals("mutated-root", root.getFieldValue("root_s"));
    assertEquals("mutated-child", child.getFieldValue("child_s"));
    assertEquals("mutated-grandchild", grandChild.getFieldValue("child_s"));
  }

  public void testRemovedChildFieldIsNotTraversed() throws Exception {
    final SolrInputDocument child = doc(f("child_s", "unchanged"));
    final SolrInputDocument root = doc(f("children", child));
    final FieldMutatingUpdateProcessor processor =
        new FieldMutatingUpdateProcessor(
            fname -> fname.equals("children") || fname.endsWith("_s"), null) {
          @Override
          protected SolrInputField mutate(SolrInputField src) {
            if (src.getName().equals("children")) {
              return null;
            }
            final SolrInputField dest = new SolrInputField(src.getName());
            dest.setValue("mutated");
            return dest;
          }
        };
    addWith(processor, root);

    assertFalse(root.containsKey("children"));
    assertEquals("unchanged", child.getFieldValue("child_s"));
  }

  private static void addWith(UpdateRequestProcessor processor, SolrInputDocument doc)
      throws IOException {
    try (SolrQueryRequest req = req()) {
      final AddUpdateCommand cmd = new AddUpdateCommand(req);
      cmd.solrDoc = doc;
      processor.processAdd(cmd);
    }
  }

  private void doSimpleDelimTest(final String chain, final String delim) throws Exception {

    SolrInputDocument d = null;
    d =
        processAdd(
            chain,
            doc(
                f("id", "1111"),
                f("foo_t", "string1", "string2"),
                f("foo_d", 42),
                field("foo_s", "string3", "string4")));

    assertNotNull(d);

    assertEquals(List.of("string1", "string2"), List.copyOf(d.getFieldValues("foo_t")));
    assertEquals("string3" + delim + "string4", d.getFieldValue("foo_s"));

    // slightly more interesting
    assertEquals("processor borked non string value", 42, d.getFieldValue("foo_d"));
  }
}
