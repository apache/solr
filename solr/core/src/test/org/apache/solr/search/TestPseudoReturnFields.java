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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.cloud.TestCloudPseudoReturnFields;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.response.transform.DocTransformer;
import org.apache.solr.schema.SchemaField;
import org.junit.Before;
import org.junit.BeforeClass;

/**
 * @see TestCloudPseudoReturnFields
 */
public class TestPseudoReturnFields extends SolrTestCaseJ4 {

  // :TODO: datatypes produced by the functions used may change

  /** values of the fl param that mean all real fields */
  public static String[] ALL_REAL_FIELDS = new String[] {"", "*"};

  /** values of the fl param that mean all real fields and score */
  public static String[] SCORE_AND_REAL_FIELDS = new String[] {"score,*", "*,score"};

  @BeforeClass
  public static void beforeTests() throws Exception {
    initCore("solrconfig-tlog.xml", "schema-pseudo-fields.xml");

    assertU(adoc("id", "42", "newid", "420", "val_i", "1", "ssto", "X", "subject", "aaa"));
    assertU(adoc("id", "43", "newid", "430", "val_i", "9", "ssto", "X", "subject", "bbb"));
    assertU(adoc("id", "44", "newid", "440", "val_i", "4", "ssto", "X", "subject", "aaa"));
    assertU(adoc("id", "45", "newid", "450", "val_i", "6", "ssto", "X", "subject", "aaa"));
    assertU(adoc("id", "46", "newid", "460", "val_i", "3", "ssto", "X", "subject", "ggg"));
    assertU(commit());
  }

  @Before
  public void addUncommittedDoc99() {
    // uncommitted doc in transaction log at start of every test
    // Even if an RTG causes ulog to re-open realtime searcher, next test method
    // will get another copy of doc 99 in the ulog
    assertU(adoc("id", "99", "newid", "990", "val_i", "1", "ssto", "X", "subject", "uncommitted"));
  }

  public void testMultiValued() throws Exception {
    // the response writers used to consult isMultiValued on the field
    // but this doesn't work when you alias a single valued field to
    // a multivalued field (the field value is copied first, then
    // if the type lookup is done again later, we get the wrong thing). SOLR-4036

    // score as pseudo field - precondition checks
    for (String name : new String[] {"score", "val_ss"}) {
      SchemaField sf = h.getCore().getLatestSchema().getFieldOrNull(name);
      assertNotNull(
          "Test depends on a (dynamic) field mtching '"
              + name
              + "', schema was changed out from under us!",
          sf);
      assertTrue(
          "Test depends on a multivalued dynamic field matching '"
              + name
              + "', schema was changed out from under us!",
          sf.multiValued());
    }

    // score as pseudo field
    assertJQ(
        req("q", "*:*", "fq", "id:42", "fl", "id,score"),
        "/response/docs==[{'id':'42','score':1.0}]");

    // single value int using alias that matches multivalued dynamic field
    assertJQ(
        req("q", "id:42", "fl", "val_ss:val_i, val2_ss:10"),
        "/response/docs==[{'val2_ss':10,'val_ss':1}]");

    assertJQ(
        reqWithPath("/get", "id", "42", "fl", "val_ss:val_i, val2_ss:10"),
        "/doc=={'val2_ss':10,'val_ss':1}");
  }

  public void testMultiValuedRTG() throws Exception {

    // single value int using alias that matches multivalued dynamic field - via RTG
    assertJQ(
        reqWithPath("/get", "id", "42", "fl", "val_ss:val_i, val2_ss:10, subject"),
        "/doc=={'val2_ss':10,'val_ss':1, 'subject':'aaa'}");

    // also check real-time-get from transaction log
    assertJQ(
        reqWithPath("/get", "id", "99", "fl", "val_ss:val_i, val2_ss:10, subject"),
        "/doc=={'val2_ss':10,'val_ss':1,'subject':'uncommitted'}");
  }

  public void testMovePk() {

    for (String fl : new String[] {"oldid:id,id:newid,val_i,subject,ssto"}) {
      assertQ(
          "fl=" + fl + " ... all real fields",
          req("q", "*:*", "rows", "1", "fl", fl),
          "//result[@numFound='5']",
          "//result/doc/str[@name='id'][.='420' or .='430' or .='440' or .='450' or .='460']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='ssto']",
          "//result/doc/str[@name='subject']");
    }
  }

  public void testAllRealFields() {

    for (String fl : ALL_REAL_FIELDS) {
      assertQ(
          "fl=" + fl + " ... all real fields",
          req("q", "*:*", "rows", "1", "fl", fl),
          "//result[@numFound='5']",
          "//result/doc/str[@name='id']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='ssto']",
          "//result/doc/str[@name='subject']",
          "//result/doc[count(*)=6]");
    }
  }

  public void testAllRealFieldsRTG() {
    // shouldn't matter if we use RTG (committed or otherwise)
    for (String fl : ALL_REAL_FIELDS) {
      for (String id : Arrays.asList("42", "99")) {
        assertQ(
            "id=" + id + ", fl=" + fl + " ... all real fields",
            reqWithPath("/get", "id", id, "wt", "xml", "fl", fl),
            "count(//doc)=1",
            "//doc/str[@name='id']",
            "//doc/int[@name='val_i']",
            "//doc/str[@name='ssto']",
            "//doc/str[@name='subject']",
            "//doc[count(*)=6]");
      }
    }
  }

  public void testFilterAndOneRealFieldRTG() {
    // shouldn't matter if we use RTG (committed or otherwise)
    // only one of these docs should match...
    assertQ(
        "RTG w/ 2 ids & fq that only matches 1 uncommitted doc",
        reqWithPath(
            "/get",
            "ids",
            "42,99",
            "wt",
            "xml",
            "fl",
            "id,val_i",
            "fq",
            "{!field f='subject' v=$my_var}",
            "my_var",
            "uncommitted"),
        "//result[@numFound='1']",
        "//result/doc/str[@name='id'][.='99']",
        "//result/doc/int[@name='val_i'][.='1']",
        "//result/doc[count(*)=2]");
  }

  public void testScoreAndAllRealFields() {

    for (String fl : SCORE_AND_REAL_FIELDS) {
      assertQ(
          "fl=" + fl + " ... score and real fields",
          req("q", "*:*", "rows", "1", "fl", fl),
          "//result[@numFound='5']",
          "//result/doc/str[@name='id']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='ssto']",
          "//result/doc/str[@name='subject']",
          "//result/doc/float[@name='score']",
          "//result/doc[count(*)=7]");
    }
  }

  public void testScoreAndAllRealFieldsRTG() {

    // if we use RTG (committed or otherwise) score should be ignored
    for (String fl : SCORE_AND_REAL_FIELDS) {
      for (String id : Arrays.asList("42", "99")) {
        assertQ(
            "id=" + id + ", fl=" + fl + " ... score real fields",
            reqWithPath("/get", "id", id, "wt", "xml", "fl", fl),
            "count(//doc)=1",
            "//doc/str[@name='id']",
            "//doc/int[@name='val_i']",
            "//doc/str[@name='ssto']",
            "//doc/str[@name='subject']",
            "//doc[count(*)=6]");
      }
    }
  }

  public void testScoreAndExplicitRealFields() {

    assertQ(
        "fl=score,val_i",
        req("q", "*:*", "rows", "1", "fl", "score,val_i"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc/float[@name='score']",
        "//result/doc[count(*)=2]");
    assertQ(
        "fl=score&fl=val_i",
        req("q", "*:*", "rows", "1", "fl", "score", "fl", "val_i"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc/float[@name='score']",
        "//result/doc[count(*)=2]");

    assertQ(
        "fl=val_i",
        req("q", "*:*", "rows", "1", "fl", "val_i"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc[count(*)=1]");
  }

  public void testScoreAndExplicitRealFieldsRTG() {
    // if we use RTG (committed or otherwise) score should be ignored
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          "id=" + id + ", fl=score,val_i",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "score,val_i"),
          "count(//doc)=1",
          "//doc/int[@name='val_i']",
          "//doc[count(*)=1]");
    }
  }

  public void testFunctions() {
    assertQ(
        "fl=log(val_i)",
        req("q", "*:*", "rows", "1", "fl", "log(val_i)"),
        "//result[@numFound='5']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc[count(*)=1]");

    assertQ(
        "fl=log(val_i),abs(val_i)",
        req("q", "*:*", "rows", "1", "fl", "log(val_i),abs(val_i)"),
        "//result[@numFound='5']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/float[@name='abs(val_i)']",
        "//result/doc[count(*)=2]");
    assertQ(
        "fl=log(val_i)&fl=abs(val_i)",
        req("q", "*:*", "rows", "1", "fl", "log(val_i)", "fl", "abs(val_i)"),
        "//result[@numFound='5']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/float[@name='abs(val_i)']",
        "//result/doc[count(*)=2]");
  }

  public void testFunctionsRTG() {
    // if we use RTG (committed or otherwise) functions should behave the same
    for (String id : Arrays.asList("42", "99")) {
      for (SolrParams p :
          Arrays.asList(
              params("id", id, "wt", "xml", "fl", "log(val_i),abs(val_i)"),
              params("id", id, "wt", "xml", "fl", "log(val_i)", "fl", "abs(val_i)"))) {
        assertQ(
            "id=" + id + ", params=" + p,
            reqWithPath("/get", p),
            "count(//doc)=1",
            // true for both these specific docs
            "//doc/double[@name='log(val_i)'][.='0.0']",
            "//doc/float[@name='abs(val_i)'][.='1.0']",
            "//doc[count(*)=2]");
      }
    }
  }

  public void testFunctionsAndExplicit() {
    assertQ(
        "fl=log(val_i),val_i",
        req("q", "*:*", "rows", "1", "fl", "log(val_i),val_i"),
        "//result[@numFound='5']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/int[@name='val_i']",
        "//result/doc[count(*)=2]");

    assertQ(
        "fl=log(val_i)&fl=val_i",
        req("q", "*:*", "rows", "1", "fl", "log(val_i)", "fl", "val_i"),
        "//result[@numFound='5']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/int[@name='val_i']",
        "//result/doc[count(*)=2]");
  }

  public void testFunctionsAndExplicitRTG() {
    // shouldn't matter if we use RTG (committed or otherwise)
    for (String id : Arrays.asList("42", "99")) {
      for (SolrParams p :
          Arrays.asList(
              params("fl", "log(val_i),val_i"), params("fl", "log(val_i)", "fl", "val_i"))) {
        assertQ(
            id + " " + p,
            reqWithPath("/get", p, "wt", "xml", "id", id),
            "count(//doc)=1",
            // true for both these specific docs
            "//doc/double[@name='log(val_i)'][.='0.0']",
            "//doc/int[@name='val_i'][.='1']",
            "//doc[count(*)=2]");
      }
    }
  }

  public void testFunctionsAndScore() {

    assertQ(
        "fl=log(val_i),score",
        req("q", "*:*", "rows", "1", "fl", "log(val_i),score"),
        "//result[@numFound='5']",
        "//result/doc/float[@name='score']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc[count(*)=2]");
    assertQ(
        "fl=log(val_i)&fl=score",
        req("q", "*:*", "rows", "1", "fl", "log(val_i)", "fl", "score"),
        "//result[@numFound='5']",
        "//result/doc/float[@name='score']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc[count(*)=2]");

    assertQ(
        "fl=score,log(val_i),abs(val_i)",
        req("q", "*:*", "rows", "1", "fl", "score,log(val_i),abs(val_i)"),
        "//result[@numFound='5']",
        "//result/doc/float[@name='score']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/float[@name='abs(val_i)']",
        "//result/doc[count(*)=3]");
    assertQ(
        "fl=score&fl=log(val_i)&fl=abs(val_i)",
        req("q", "*:*", "rows", "1", "fl", "score", "fl", "log(val_i)", "fl", "abs(val_i)"),
        "//result[@numFound='5']",
        "//result/doc/float[@name='score']",
        "//result/doc/double[@name='log(val_i)']",
        "//result/doc/float[@name='abs(val_i)']",
        "//result/doc[count(*)=3]");
  }

  public void testFunctionsAndScoreRTG() {
    // if we use RTG (committed or otherwise) score should be ignored
    for (String id : Arrays.asList("42", "99")) {
      for (SolrParams p :
          Arrays.asList(
              params("fl", "score", "fl", "log(val_i)", "fl", "abs(val_i)"),
              params("fl", "score", "fl", "log(val_i),abs(val_i)"),
              params("fl", "score,log(val_i)", "fl", "abs(val_i)"),
              params("fl", "score,log(val_i),abs(val_i)"))) {
        assertQ(
            "id=" + id + ", p=" + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/double[@name='log(val_i)']",
            "//doc/float[@name='abs(val_i)'][.='1.0']",
            "//doc[count(*)=2]");
      }
    }
  }

  public void testGlobs() {
    assertQ(
        "fl=val_*",
        req("q", "*:*", "rows", "1", "fl", "val_*"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc[count(*)=1]");
    for (SolrParams p :
        Arrays.asList(
            params("q", "*:*", "rows", "1", "fl", "val_*,subj*,ss*"),
            params("q", "*:*", "rows", "1", "fl", "val_*", "fl", "subj*,ss*"),
            params("q", "*:*", "rows", "1", "fl", "val_*", "fl", "subj*", "fl", "ss*"))) {

      assertQ(
          p.toString(),
          req(p),
          "//result[@numFound='5']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='subject']",
          "//result/doc/str[@name='ssto'][.='X']",
          "//result/doc[count(*)=3]");
    }
  }

  public void testGlobsRTG() {
    // behavior shouldn't matter if we are committed or uncommitted
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id + ": fl=val_*",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "val_*"),
          "count(//doc)=1",
          "//doc/int[@name='val_i'][.=1]",
          "//doc[count(*)=1]");
      for (SolrParams p :
          Arrays.asList(
              params("fl", "val_*,subj*,ss*"), params("fl", "val_*", "fl", "subj*,ss*"))) {
        assertQ(
            id + ": " + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/int[@name='val_i'][.=1]",
            "//doc/str[@name='subject']", // value differs between docs
            "//doc/str[@name='ssto'][.='X']",
            "//doc[count(*)=3]");
      }
    }
  }

  public void testGlobsAndExplicit() {
    assertQ(
        "fl=val_*,id",
        req("q", "*:*", "rows", "1", "fl", "val_*,id"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc/str[@name='id']",
        "//result/doc[count(*)=2]");

    for (SolrParams p :
        Arrays.asList(
            params("fl", "val_*,subj*,id"),
            params("fl", "val_*", "fl", "subj*", "fl", "id"),
            params("fl", "val_*", "fl", "subj*,id"))) {
      assertQ(
          "" + p,
          req(p, "q", "*:*", "rows", "1"),
          "//result[@numFound='5']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='subject']",
          "//result/doc/str[@name='id']",
          "//result/doc[count(*)=3]");
    }
  }

  public void testGlobsAndExplicitRTG() {
    // behavior shouldn't matter if we are committed or uncommitted
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id + " + fl=val_*,id",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "val_*,id"),
          "count(//doc)=1",
          "//doc/int[@name='val_i'][.=1]",
          "//doc/str[@name='id']",
          "//doc[count(*)=2]");

      for (SolrParams p :
          Arrays.asList(
              params("fl", "val_*,subj*,id"),
              params("fl", "val_*", "fl", "subj*", "fl", "id"),
              params("fl", "val_*", "fl", "subj*,id"))) {
        assertQ(
            id + " + " + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/int[@name='val_i'][.=1]",
            "//doc/str[@name='subject']",
            "//doc/str[@name='id']",
            "//doc[count(*)=3]");
      }
    }
  }

  public void testGlobsAndExplicitNonStoredDocValues() {
    // _version_ is useDocValuesAsStored=false, so only returned when named explicitly
    assertQ(
        req("q", "*:*", "rows", "1", "fl", "val_*,_version_"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc/long[@name='_version_']",
        "//result/doc[count(*)=2]");
  }

  public void testGlobsAndTransformerField() {
    // the field read by the transformer is fetched, though the glob doesn't match it
    assertQ(
        req("q", "*:*", "rows", "1", "fl", "val_*,x:[json f=ssto]"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='val_i']",
        "//result/doc/str[@name='x'][.='X']",
        "//result/doc[count(*)=2]");
  }

  public void testGlobRTGUncommittedFields() {
    assertU(delI("7782"));
    assertU(
        adoc(
            "id", "7782",
            "title", "keyword",
            "source_s", "source",
            "unrelated_s", "unrelated"));
    try {
      assertQ(req("q", "id:7782"), "//result[@numFound='0']");
      for (String fq : new String[] {"", "id:7782"}) {
        for (String selection : new String[] {"title", "tit*"}) {
          assertQ(
              reqWithPath(
                  "/get",
                  "id",
                  "7782",
                  "fq",
                  fq,
                  "wt",
                  "xml",
                  "fl",
                  selection + ",x:[json f=source_s],unrelated_s:[value v=synthetic]"),
              "//doc/*[@name='title'][normalize-space(.)='keyword']",
              "//doc/*[@name='x'][normalize-space(.)='source']",
              "//doc/*[@name='unrelated_s'][normalize-space(.)='synthetic']",
              "//doc[count(*)=3]");
        }
      }
      assertQ(req("q", "id:7782"), "//result[@numFound='0']");
    } finally {
      assertU(delI("7782"));
    }
  }

  public void testBatchedGlobRTGAcrossCommittedAndUncommittedDocs() throws Exception {
    assertJQ(
        reqWithPath("/get", "ids", "42,44,99", "fl", "id,val_*,subj*"),
        "/response/docs==[{'id':'42','val_i':1,'subject':'aaa'},"
            + "{'id':'44','val_i':4,'subject':'aaa'},"
            + "{'id':'99','val_i':1,'subject':'uncommitted'}]");
  }

  public void testGlobRTGSubqueryUsesUnrequestedStoredField() {
    // Do not hard-commit the shared fixture that other tests expect to stay in the tlog.
    assertU(delI("99"));
    assertU(adoc("id", "7783", "val_i", "4", "subject", "aaa"));
    try {
      for (boolean committed : new boolean[] {false, true}) {
        if (committed) {
          assertU(commit());
        }
        assertQ(
            "committed=" + committed,
            reqWithPath(
                "/get",
                "id",
                "7783",
                "wt",
                "xml",
                "fl",
                "val_*,related:[subquery],marker:[value v=ok]",
                "related.q",
                "{!terms f=subject v=$row.subject}",
                "related.fq",
                "id:44",
                "related.fl",
                "id"),
            "/response/doc/int[@name='val_i'][.=4]",
            "/response/doc/str[@name='marker'][.='ok']",
            "/response/doc/result[@name='related'][@numFound='1']/doc/str[@name='id'][.='44']",
            "count(/response/doc/*[@name='subject'])=0");
      }
    } finally {
      assertU(delI("7783"));
      assertU(commit());
    }
  }

  public void testGlobsAndTransformerFieldRTG() {
    // behavior shouldn't matter if we are committed or uncommitted
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id + ": fl=val_*,x:[json f=ssto]",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "val_*,x:[json f=ssto]"),
          "count(//doc)=1",
          "//doc/int[@name='val_i'][.=1]",
          "//doc/str[@name='x'][.='X']",
          "//doc[count(*)=2]");
    }
  }

  public void testGlobsAndScore() {
    assertQ(
        "fl=val_*,score",
        req("q", "*:*", "rows", "1", "fl", "val_*,score", "indent", "true"),
        "//result[@numFound='5']",
        "//result/doc/float[@name='score']",
        "//result/doc/int[@name='val_i']",
        "//result/doc[count(*)=2]");
    for (SolrParams p :
        Arrays.asList(
            params("fl", "val_*,subj*,score"),
            params("fl", "val_*", "fl", "subj*", "fl", "score"),
            params("fl", "val_*", "fl", "subj*,score"))) {
      assertQ(
          "" + p,
          req(p, "q", "*:*", "rows", "1"),
          "//result[@numFound='5']",
          "//result/doc/float[@name='score']",
          "//result/doc/int[@name='val_i']",
          "//result/doc/str[@name='subject']",
          "//result/doc[count(*)=3]");
    }
  }

  public void testGlobsAndScoreRTG() {
    // behavior shouldn't matter if we are committed or uncommitted, score should be ignored
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id + ": fl=val_*,score",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "val_*,score"),
          "count(//doc)=1",
          "//doc/int[@name='val_i']",
          "//doc[count(*)=1]");
      for (SolrParams p :
          Arrays.asList(
              params("fl", "val_*,subj*,score"),
              params("fl", "val_*", "fl", "subj*", "fl", "score"),
              params("fl", "val_*", "fl", "subj*,score"))) {
        assertQ(
            "" + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/int[@name='val_i']",
            "//doc/str[@name='subject']",
            "//doc[count(*)=2]");
      }
    }
  }

  public void testAugmenters() {
    assertQ(
        "fl=[docid]",
        req("q", "*:*", "rows", "1", "fl", "[docid]"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='[docid]']",
        "//result/doc[count(*)=1]");
    for (SolrParams p :
        Arrays.asList(
            params("fl", "[docid],[shard],[explain],x_alias:[value v=10 t=int]"),
            params("fl", "[docid],[shard]", "fl", "[explain],x_alias:[value v=10 t=int]"),
            params(
                "fl",
                "[docid]",
                "fl",
                "[shard]",
                "fl",
                "[explain]",
                "fl",
                "x_alias:[value v=10 t=int]"))) {
      assertQ(
          "" + p,
          req(p, "q", "*:*", "rows", "1"),
          "//result[@numFound='5']",
          "//result/doc/int[@name='[docid]']",
          "//result/doc/str[@name='[shard]'][.='[not a shard request]']",
          "//result/doc/str[@name='[explain]']",
          "//result/doc/int[@name='x_alias'][.=10]",
          "//result/doc[count(*)=4]");
    }
  }

  public void testDocIdAugmenterRTG() {
    // for an uncommitted doc, we should get -1
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id + ": fl=[docid]",
          reqWithPath("/get", "id", id, "wt", "xml", "fl", "[docid]"),
          "count(//doc)=1",
          "//doc/int[@name='[docid]'][.>=-1]",
          "//doc[count(*)=1]");
    }
  }

  public void testAugmentersRTG() {
    // behavior shouldn't matter if we are committed or uncommitted
    for (String id : Arrays.asList("42", "99")) {
      for (SolrParams p :
          Arrays.asList(
              params("fl", "[docid],[shard],[explain],x_alias:[value v=10 t=int],abs(val_i)"),
              params(
                  "fl", "[docid],[shard],abs(val_i)", "fl", "[explain],x_alias:[value v=10 t=int]"),
              params(
                  "fl",
                  "[docid],[shard]",
                  "fl",
                  "[explain],x_alias:[value v=10 t=int]",
                  "fl",
                  "abs(val_i)"),
              params(
                  "fl",
                  "[docid]",
                  "fl",
                  "[shard]",
                  "fl",
                  "[explain]",
                  "fl",
                  "x_alias:[value v=10 t=int]",
                  "fl",
                  "abs(val_i)"))) {
        assertQ(
            id + ": " + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/int[@name='[docid]'][.>=-1]",
            "//doc/float[@name='abs(val_i)'][.='1.0']",
            "//doc/str[@name='[shard]'][.='[not a shard request]']",
            // RTG: [explain] should be missing (ignored)
            "//doc/int[@name='x_alias'][.=10]",
            "//doc[count(*)=4]");
      }
    }
  }

  public void testAugmentersAndExplicit() {
    for (SolrParams p :
        Arrays.asList(
            params("fl", "id,[docid],[explain],x_alias:[value v=10 t=int]"),
            params("fl", "id", "fl", "[docid],[explain],x_alias:[value v=10 t=int]"),
            params(
                "fl",
                "id",
                "fl",
                "[docid]",
                "fl",
                "[explain]",
                "fl",
                "x_alias:[value v=10 t=int]"))) {
      assertQ(
          p.toString(),
          req(p, "q", "*:*", "rows", "1"),
          "//result[@numFound='5']",
          "//result/doc/str[@name='id']",
          "//result/doc/int[@name='[docid]']",
          "//result/doc/str[@name='[explain]']",
          "//result/doc/int[@name='x_alias'][.=10]",
          "//result/doc[count(*)=4]");
    }
  }

  public void testAugmentersAndExplicitRTG() {
    // behavior shouldn't matter if we are committed or uncommitted
    for (String id : Arrays.asList("42", "99")) {
      for (SolrParams p :
          Arrays.asList(
              params("fl", "id,[docid],[explain],x_alias:[value v=10 t=int],abs(val_i)"),
              params("fl", "id,[docid],abs(val_i)", "fl", "[explain],x_alias:[value v=10 t=int]"),
              params(
                  "fl",
                  "id",
                  "fl",
                  "[docid]",
                  "fl",
                  "[explain]",
                  "fl",
                  "x_alias:[value v=10 t=int]",
                  "fl",
                  "abs(val_i)"))) {
        assertQ(
            id + ": " + p,
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "count(//doc)=1",
            "//doc/str[@name='id']",
            "//doc/int[@name='[docid]'][.>=-1]",
            "//doc/float[@name='abs(val_i)'][.='1.0']",
            // RTG: [explain] should be missing (ignored)
            "//doc/int[@name='x_alias'][.=10]",
            "//doc[count(*)=4]");
      }
    }
  }

  public void testAugmentersAndScore() {
    assertQ(
        req(
            "q",
            "*:*",
            "rows",
            "1",
            "fl",
            "[docid],x_alias:[value v=10 t=int],score,s_alias:score"),
        "//result[@numFound='5']",
        "//result/doc/int[@name='[docid]']",
        "//result/doc/int[@name='x_alias'][.=10]",
        "//result/doc/float[@name='score']",
        "//result/doc/float[@name='s_alias']",
        "//result/doc[count(*)=4]");
    for (SolrParams p :
        Arrays.asList(
            params("fl", "[docid],x_alias:[value v=10 t=int],[explain],score"),
            params("fl", "[docid]", "fl", "x_alias:[value v=10 t=int],[explain]", "fl", "score"),
            params(
                "fl",
                "[docid]",
                "fl",
                "x_alias:[value v=10 t=int]",
                "fl",
                "[explain]",
                "fl",
                "score"))) {

      assertQ(
          p.toString(),
          req(p, "q", "*:*", "rows", "1"),
          "//result[@numFound='5']",
          "//result/doc/int[@name='[docid]']",
          "//result/doc/int[@name='x_alias'][.=10]",
          "//result/doc/str[@name='[explain]']",
          "//result/doc/float[@name='score']",
          "//result/doc[count(*)=4]");
    }
  }

  public void testAugmentersAndScoreRTG() {
    // if we use RTG (committed or otherwise) score should be ignored
    for (String id : Arrays.asList("42", "99")) {
      assertQ(
          id,
          reqWithPath(
              "/get",
              "id",
              id,
              "wt",
              "xml",
              "fl",
              "x_alias:[value v=10 t=int],score,abs(val_i),[docid]"),
          "//doc/int[@name='[docid]'][.>=-1]",
          "//doc/float[@name='abs(val_i)'][.='1.0']",
          "//doc/int[@name='x_alias'][.=10]",
          "//doc[count(*)=3]");
      for (SolrParams p :
          Arrays.asList(
              params("fl", "[docid],x_alias:[value v=10 t=int],[explain],score,abs(val_i)"),
              params(
                  "fl", "x_alias:[value v=10 t=int],[explain]", "fl", "[docid],score,abs(val_i)"),
              params(
                  "fl",
                  "[docid]",
                  "fl",
                  "x_alias:[value v=10 t=int]",
                  "fl",
                  "[explain]",
                  "fl",
                  "score",
                  "fl",
                  "abs(val_i)"))) {

        assertQ(
            p.toString(),
            reqWithPath("/get", p, "id", id, "wt", "xml"),
            "//doc/int[@name='[docid]']", // TODO
            "//doc/float[@name='abs(val_i)'][.='1.0']",
            "//doc/int[@name='x_alias'][.=10]",
            // RTG: [explain] and score should be missing (ignored)
            "//doc[count(*)=3]");
      }
    }
  }

  public void testAugmentersGlobsExplicitAndScoreOhMy() {
    Random random = random();

    // NOTE: 'ssto' is the missing one
    final List<String> fl = Arrays.asList("id", "[docid]", "[explain]", "score", "val_*", "subj*");

    final int iters = atLeast(random, 10);
    for (int i = 0; i < iters; i++) {

      Collections.shuffle(fl, random);

      final SolrParams singleFl = params("q", "*:*", "rows", "1", "fl", String.join(",", fl));
      final ModifiableSolrParams multiFl = params("q", "*:*", "rows", "1");
      for (String item : fl) {
        multiFl.add("fl", item);
      }
      for (SolrParams p : Arrays.asList(singleFl, multiFl)) {
        assertQ(
            p.toString(),
            req(p),
            "//result[@numFound='5']",
            "//result/doc/str[@name='id']",
            "//result/doc/float[@name='score']",
            "//result/doc/str[@name='subject']",
            "//result/doc/int[@name='val_i']",
            "//result/doc/int[@name='[docid]']",
            "//result/doc/str[@name='[explain]']",
            "//result/doc[count(*)=6]");
      }
    }
  }

  public void testAugmentersGlobsExplicitAndScoreOhMyRTG() {
    Random random = random();

    // NOTE: 'ssto' is the missing one
    final List<String> fl =
        Arrays.asList("id", "[explain]", "score", "val_*", "subj*", "abs(val_i)", "[docid]");

    final int iters = atLeast(random, 10);
    for (int i = 0; i < iters; i++) {

      Collections.shuffle(fl, random);

      final SolrParams singleFl = params("fl", String.join(",", fl));
      final ModifiableSolrParams multiFl = params();
      for (String item : fl) {
        multiFl.add("fl", item);
      }

      // RTG behavior should be consistent, (committed or otherwise)
      for (String id : Arrays.asList("42", "99")) {
        for (SolrParams p : Arrays.asList(singleFl, multiFl)) {
          assertQ(
              id + ": " + p,
              reqWithPath("/get", p, "id", id, "wt", "xml"),
              "count(//doc)=1",
              "//doc/str[@name='id']",
              "//doc/int[@name='[docid]'][.>=-1]",
              "//doc/float[@name='abs(val_i)'][.='1.0']",
              // RTG: [explain] and score should be missing (ignored)
              "//doc/int[@name='val_i'][.=1]",
              "//doc/str[@name='subject']",
              "//doc[count(*)=5]");
        }
      }
    }
  }

  public void testLoadsAllFields() {
    // no field restriction at all
    assertTrue(new SolrReturnFields().loadsAllFields());
    assertTrue(new SolrReturnFields((List<String>) null, null).loadsAllFields());

    // an explicit field list loads only those fields
    SolrReturnFields explicit = new SolrReturnFields(Arrays.asList("id", "subject"), null);
    assertFalse(explicit.loadsAllFields());
    assertTrue(explicit.loadsField("id"));
    assertFalse(explicit.loadsField("val_i"));

    // a transformer that needs the full document makes every field load
    DocTransformer needsFullDocument =
        new DocTransformer() {
          @Override
          public String getName() {
            return "needsFullDocument";
          }

          @Override
          public void transform(SolrDocument doc, int docid, DocIterationInfo docInfo) {}

          @Override
          public String[] getExtraRequestFields() {
            return ALL_FIELDS;
          }
        };
    SolrReturnFields withTransformer = new SolrReturnFields(Arrays.asList("id"), needsFullDocument);
    assertTrue(withTransformer.loadsAllFields());
    assertTrue(withTransformer.loadsField("val_i"));
  }
}
