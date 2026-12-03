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

  public void testTruncate() throws Exception {
    SolrInputDocument d = null;

    d = processAdd("truncate", doc(f("id", "1111"), f("trunc", "123456789", "", 42, "abcd")));

    assertNotNull(d);

    assertEquals(List.of("12345", "", 42, "abcd"), List.copyOf(d.getFieldValues("trunc")));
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

    // A processor that considers the values of a field as a whole (the way
    // CountFieldValuesUpdateProcessorFactory does) opts out of the
    // atomic-operand path: mutate is called on the field as it stands, so an
    // operation map is seen as one plain value and its operands are never
    // mutated on their own. What a counted field itself makes of an atomic
    // update is CountFieldValuesUpdateProcessorFactory's own behavior, and
    // is not asserted here.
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

    // the operation maps pass through untouched: their operands are not
    // values of the field, so the upper-casing never reaches them
    SolrInputDocument d = null;

    d = runProcessor(optOut, doc(f("id", "1111"), f("ops", Map.of("add", "aaa"))));
    assertEquals(Map.of("add", "aaa"), d.getFieldValue("ops"));

    d = runProcessor(optOut, doc(f("id", "1111"), f("ops", Map.of("remove", "aaa"))));
    assertEquals(Map.of("remove", "aaa"), d.getFieldValue("ops"));

    d = runProcessor(optOut, doc(f("id", "1111"), f("ops", Map.of("set", List.of("aaa", "bbb")))));
    assertEquals(Map.of("set", List.of("aaa", "bbb")), d.getFieldValue("ops"));

    // plain values are still mutated as a whole field
    d = runProcessor(optOut, doc(f("id", "1111"), f("name", "aaa", "bbb")));
    assertEquals(List.of("AAA", "BBB"), List.copyOf(d.getFieldValues("name")));

    // without the opt-out, the same function mutates the operands instead
    UpdateRequestProcessor optIn =
        FieldMutatingUpdateProcessor.mutator(fieldName -> true, null, upperCaseValues);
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
                f("blank_add", Map.of("add", "")),
                f("mixed", Map.of("add", List.of("", "x")))));
    for (String field : List.of("empty_list", "blank_string")) {
      Map<?, ?> ops = (Map<?, ?>) d.getFieldValue(field);
      assertTrue(field + " should keep its set operation", ops.containsKey("set"));
      assertNull(field + " should be cleared", ops.get("set"));
    }
    assertNull("an add with nothing left is dropped", d.getField("blank_add"));
    assertEquals(Map.of("add", "x"), d.getFieldValue("mixed"));
  }

  public void testAtomicOperandsOfChildDocumentNotMutated() throws Exception {
    SolrInputDocument child = doc(f("id", "2222"), f("set", ""), f("add", "x"));
    SolrInputDocument d = processAdd("remove-all-blanks", doc(f("id", "1111"), f("review", child)));
    assertSame(child, d.getFieldValue("review"));
  }

  public void testAtomicOperandsOfWholeFieldProcessorsNotMutated() throws Exception {
    Map<String, List<String>> remove = Map.of("remove", List.of("aaa", "bbb"));
    for (List<String> chainAndField :
        List.of(
            List.of("first-value", "foo_s"),
            List.of("last-value", "foo_s"),
            List.of("concat-defaults", "foo_s1"))) {
      String chain = chainAndField.get(0);
      String field = chainAndField.get(1);
      SolrInputDocument d = processAdd(chain, doc(f("id", "1111"), f(field, remove)));
      assertEquals(chain, remove, d.getFieldValue(field));
    }

    SolrInputDocument d =
        processAdd(
            "ignore-not-in-schema",
            doc(f("id", "1111"), f("not_in_schema", Map.of("add", "x", "removeregex", "y.*"))));
    assertNull(d.getField("not_in_schema"));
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
