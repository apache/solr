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
package org.apache.solr.handler.export;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.io.function.IOConsumer;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.tests.util.TimeUnits;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.stream.StreamContext;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpression;
import org.apache.solr.client.solrj.io.stream.expr.StreamFactory;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.StreamParams;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.common.util.Utils;
import org.apache.solr.handler.ExportHandler;
import org.apache.solr.handler.export.ExportWriter.MergeIterator;
import org.apache.solr.index.LogDocMergePolicyFactory;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.CallerSpecificQueryLimit;
import org.apache.solr.util.ErrorLogMuter;
import org.apache.solr.util.TestInjection;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

// Slow in nightly runs.
@TimeoutSuite(millis = 10 * TimeUnits.MINUTE)
public class TestExportWriter extends SolrTestCaseJ4 {

  private ObjectMapper mapper = new ObjectMapper();

  @BeforeClass
  public static void beforeClass() throws Exception {
    // force LogDocMergePolicy so that we get a predictable doc order
    // when testing index order results
    systemSetPropertySolrTestsMergePolicyFactory(LogDocMergePolicyFactory.class.getName());
    initCore("solrconfig-sortingresponse.xml", "schema-sortingresponse.xml");
  }

  @Before
  @Override
  public void setUp() throws Exception {
    super.setUp();
    assertU(delQ("*:*"));
    assertU(commit());
  }

  @Test
  public void testEmptyValues() throws Exception {
    // Index 2 document with one document that doesn't have field2_i_p
    // Sort and return field2_i_p
    // Test SOLR-12572 for potential NPEs
    assertU(delQ("*:*"));
    assertU(commit());

    assertU(adoc("id", "1", "field2_i_p", "1"));
    assertU(adoc("id", "2"));
    assertU(commit());

    String resp =
        h.query(
            reqWithPath("/export", "q", "*:*", "fl", "id,field2_i_p", "sort", "field2_i_p asc"));
    assertJsonEquals(
        resp,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":2,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"2\"}\n"
            + "      ,{\n"
            + "        \"id\":\"1\",\n"
            + "        \"field2_i_p\":1}]}}");
  }

  @Test
  public void testSortingOnFieldWithNoValues() throws Exception {
    assertU(delQ("*:*"));
    assertU(commit());

    assertU(adoc("id", "1"));
    assertU(commit());

    // 10 fields
    List<String> fieldNames =
        new ArrayList<>(
            Arrays.asList(
                "floatdv",
                "intdv",
                "stringdv",
                "longdv",
                "doubledv",
                "datedv",
                "booleandv",
                "field1_s_dv",
                "field2_i_p",
                "field3_l_p"));
    for (String sortField : fieldNames) {
      String resp =
          h.query(
              reqWithPath(
                  "/export", "q", "*:*", "fl", "id," + sortField, "sort", sortField + " desc"));
      assertJsonEquals(
          resp,
          "{\n"
              + "  \"responseHeader\":{\"status\":0},\n"
              + "  \"response\":{\n"
              + "    \"numFound\":1,\n"
              + "    \"docs\":[{\n"
              + "        \"id\":\"1\"}]}}");
    }
  }

  public static void createIndex() {
    assertU(
        adoc(
            "id", "1",
            "floatdv", "2.1",
            "intdv", "1",
            "stringdv", "hello world",
            "longdv", "323223232323",
            "doubledv", "2344.345",
            "intdv_m", "100",
            "intdv_m", "250",
            "floatdv_m", "123.321",
            "floatdv_m", "345.123",
            "doubledv_m", "3444.222",
            "doubledv_m", "23232.2",
            "longdv_m", "43434343434",
            "longdv_m", "343332",
            "stringdv_m", "manchester \"city\"",
            "stringdv_m", "liverpool",
            "stringdv_m", "Everton",
            "datedv", "2017-06-16T07:00:00Z",
            "datedv_m", "2017-06-16T01:00:00Z",
            "datedv_m", "2017-06-16T02:00:00Z",
            "datedv_m", "2017-06-16T03:00:00Z",
            "datedv_m", "2017-06-16T04:00:00Z",
            "sortabledv_m", "this is some text one_1",
            "sortabledv_m", "this is some text two_1",
            "sortabledv_m", "this is some text three_1",
            "sortabledv_m_udvas", "this is some text one_1",
            "sortabledv_m_udvas", "this is some text two_1",
            "sortabledv_m_udvas", "this is some text three_1"));

    assertU(
        adoc(
            "id",
            "7",
            "floatdv",
            "2.1",
            "intdv",
            "7",
            "longdv",
            "323223232323",
            "doubledv",
            "2344.345",
            "floatdv_m",
            "123.321",
            "floatdv_m",
            "345.123",
            "doubledv_m",
            "3444.222",
            "doubledv_m",
            "23232.2",
            "longdv_m",
            "43434343434",
            "longdv_m",
            "343332"));

    assertU(commit());
    assertU(
        adoc(
            "id",
            "2",
            "floatdv",
            "2.1",
            "intdv",
            "2",
            "stringdv",
            "hello world",
            "longdv",
            "323223232323",
            "doubledv",
            "2344.344"));
    assertU(commit());
    assertU(
        adoc(
            "id",
            "3",
            "floatdv",
            "2.1",
            "intdv",
            "3",
            "stringdv",
            "chello world",
            "longdv",
            "323223232323",
            "doubledv",
            "2344.346",
            "intdv_m",
            "100",
            "intdv_m",
            "250",
            "floatdv_m",
            "123.321",
            "floatdv_m",
            "345.123",
            "doubledv_m",
            "3444.222",
            "doubledv_m",
            "23232.2",
            "longdv_m",
            "43434343434",
            "longdv_m",
            "343332",
            "stringdv_m",
            "manchester \"city\"",
            "stringdv_m",
            "liverpool",
            "stringdv_m",
            "everton",
            "int_is_t",
            "1",
            "int_is_t",
            "1",
            "int_is_t",
            "1",
            "int_is_t",
            "1",
            "sortabledv",
            "this is some text_1",
            "sortabledv_udvas",
            "this is some text_1"));
    assertU(commit());
    assertU(
        adoc(
            "id",
            "8",
            "floatdv",
            "2.1",
            "intdv",
            "10000000",
            "stringdv",
            "chello \"world\"",
            "longdv",
            "323223232323",
            "doubledv",
            "2344.346",
            "intdv_m",
            "100",
            "intdv_m",
            "250",
            "floatdv_m",
            "123.321",
            "floatdv_m",
            "345.123",
            "doubledv_m",
            "3444.222",
            "doubledv_m",
            "23232.2",
            "longdv_m",
            "43434343434",
            "longdv_m",
            "343332",
            "stringdv_m",
            "manchester \"city\"",
            "stringdv_m",
            "liverpool",
            "stringdv_m",
            "everton",
            "datedv",
            "2017-01-01T00:00:00Z",
            "datedv_m",
            "2017-01-01T01:00:00Z",
            "datedv_m",
            "2017-01-01T02:00:00Z",
            "int_is_p",
            "1",
            "int_is_p",
            "1",
            "int_is_p",
            "1",
            "int_is_p",
            "1",
            "sortabledv",
            "this is some text_2",
            "sortabledv_udvas",
            "this is some text_2",
            "sortabledv_m",
            "this is some text one_2",
            "sortabledv_m",
            "this is some text two_2",
            "sortabledv_m",
            "this is some text three_2",
            "sortabledv_m_udvas",
            "this is some text one_2",
            "sortabledv_m_udvas",
            "this is some text two_2",
            "sortabledv_m_udvas",
            "this is some text three_2"));
    assertU(commit());
  }

  @Test
  public void test() throws Exception {
    clearIndex();
    createIndex();

    testSortingOutput();
    testExportRequiredParams();
    testDates();
    testDuplicates();

    clearIndex();
  }

  @Test
  public void testSmallChains() throws Exception {
    clearIndex();

    assertU(adoc("id", "1", "field1_i_p", Integer.toString(Integer.MIN_VALUE), "field2_i_p", "1"));
    assertU(commit());

    assertU(
        adoc(
            "id",
            "2",
            "field1_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field2_i_p",
            Integer.toString(Integer.MIN_VALUE + 1)));
    assertU(commit());

    assertU(
        adoc(
            "id",
            "3",
            "field1_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field2_i_p",
            Integer.toString(Integer.MIN_VALUE)));
    assertU(commit());

    // Test single value DocValue output
    // Expected for asc sort doc3 -> doc2 -> doc1
    String s =
        h.query(
            reqWithPath(
                "/export", "q", "*:*", "fl", "id", "sort", "field1_i_p asc,field2_i_p asc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":3,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"3\"}\n"
            + "      ,{\n"
            + "        \"id\":\"2\"}\n"
            + "      ,{\n"
            + "        \"id\":\"1\"}]}}");

    clearIndex();
    // Adding 3 docs of integers with the following values
    //  doc1: Integer.MIN_VALUE,1,2,Integer.MAX_VALUE,3,4,5,6
    //  doc2: Integer.MIN_VALUE,Integer.MIN_VALUE,2,Integer.MAX_VALUE,4,4,5,6
    //  doc3: Integer.MIN_VALUE,Integer.MIN_VALUE,2,Integer.MAX_VALUE,3,4,5,6

    assertU(
        adoc(
            "id",
            "1",
            "field1_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field2_i_p",
            "1",
            "field3_i_p",
            "2",
            "field4_i_p",
            Integer.toString(Integer.MAX_VALUE),
            "field5_i_p",
            "3",
            "field6_i_p",
            "4",
            "field7_i_p",
            "5",
            "field8_i_p",
            "6"));
    assertU(commit());

    assertU(
        adoc(
            "id",
            "2",
            "field1_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field2_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field3_i_p",
            "2",
            "field4_i_p",
            Integer.toString(Integer.MAX_VALUE),
            "field5_i_p",
            "4",
            "field6_i_p",
            "4",
            "field7_i_p",
            "5",
            "field8_i_p",
            "6"));
    assertU(commit());

    assertU(
        adoc(
            "id",
            "3",
            "field1_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field2_i_p",
            Integer.toString(Integer.MIN_VALUE),
            "field3_i_p",
            "2",
            "field4_i_p",
            Integer.toString(Integer.MAX_VALUE),
            "field5_i_p",
            "3",
            "field6_i_p",
            "4",
            "field7_i_p",
            "5",
            "field8_i_p",
            "6"));
    assertU(commit());

    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "id",
                "sort",
                "field1_i_p asc,field2_i_p asc,field3_i_p asc,field4_i_p asc,field5_i_p desc,field6_i_p desc,field7_i_p desc,field8_i_p asc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":3,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"2\"}\n"
            + "      ,{\n"
            + "        \"id\":\"3\"}\n"
            + "      ,{\n"
            + "        \"id\":\"1\"}]}}");
  }

  @Test
  public void testIndexOrder() throws Exception {
    clearIndex();

    assertU(adoc("id", "1", "stringdv", "a"));
    assertU(adoc("id", "2", "stringdv", "a"));

    assertU(commit());

    assertU(adoc("id", "3", "stringdv", "a"));
    assertU(adoc("id", "4", "stringdv", "a"));

    assertU(commit());

    String expectedResult =
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":4,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"1\"}\n"
            + "      ,{\n"
            + "        \"id\":\"2\"}\n"
            + "      ,{\n"
            + "        \"id\":\"3\"}\n"
            + "      ,{\n"
            + "        \"id\":\"4\"}]}}";

    String s = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "stringdv asc"));
    assertJsonEquals(s, expectedResult);

    s = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "stringdv desc"));
    assertJsonEquals(s, expectedResult);
  }

  @Test
  public void testStringWithCase() throws Exception {
    clearIndex();

    assertU(adoc("id", "1", "stringdv", "a"));
    assertU(adoc("id", "2", "stringdv", "ABC"));

    assertU(commit());

    assertU(adoc("id", "3", "stringdv", "xyz"));
    assertU(adoc("id", "4", "stringdv", "a"));

    assertU(commit());

    String s = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "stringdv desc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":4,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"3\"}\n"
            + "      ,{\n"
            + "        \"id\":\"1\"}\n"
            + "      ,{\n"
            + "        \"id\":\"4\"}\n"
            + "      ,{\n"
            + "        \"id\":\"2\"}]}}");
  }

  @Test
  public void testBooleanField() throws Exception {
    clearIndex();

    assertU(adoc("id", "1", "booleandv", "true"));
    assertU(commit());

    assertU(adoc("id", "2", "booleandv", "false"));
    assertU(commit());

    String s = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "booleandv asc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":2,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"2\"}\n"
            + "      ,{\n"
            + "        \"id\":\"1\"}]}}");

    s = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "booleandv desc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":2,\n"
            + "    \"docs\":[{\n"
            + "        \"id\":\"1\"}\n"
            + "      ,{\n"
            + "        \"id\":\"2\"}]}}");
  }

  private void testSortingOutput() throws Exception {

    // Test single value DocValue output
    String s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:1",
                "fl",
                "floatdv,intdv,stringdv,longdv,doubledv",
                "sort",
                "intdv asc"));

    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"floatdv\":2.1,\"intdv\":1,\"stringdv\":\"hello world\",\"longdv\":323223232323,\"doubledv\":2344.345}]}}");

    // Test null value string:
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:7",
                "fl",
                "floatdv,intdv,stringdv,longdv,doubledv",
                "sort",
                "intdv asc"));

    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"floatdv\":2.1,\"intdv\":7,\"longdv\":323223232323,\"doubledv\":2344.345}]}}");

    // Test multiValue docValues output
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:1",
                "fl",
                "intdv_m,floatdv_m,doubledv_m,longdv_m,stringdv_m",
                "sort",
                "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"intdv_m\":[100,250],\"floatdv_m\":[123.321,345.123],\"doubledv_m\":[3444.222,23232.2],\"longdv_m\":[343332,43434343434],\"stringdv_m\":[\"Everton\",\"liverpool\",\"manchester \\\"city\\\"\"]}]}}");

    // Test multiValues docValues output with nulls
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:7",
                "fl",
                "intdv_m,floatdv_m,doubledv_m,longdv_m,stringdv_m",
                "sort",
                "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"floatdv_m\":[123.321,345.123],\"doubledv_m\":[3444.222,23232.2],\"longdv_m\":[343332,43434343434]}]}}");

    // Test single sort param is working
    s = h.query(reqWithPath("/export", "q", "id:(1 2)", "fl", "intdv", "sort", "intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":2},{\"intdv\":1}]}}");

    s = h.query(reqWithPath("/export", "q", "id:(1 2)", "fl", "intdv", "sort", "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":1},{\"intdv\":2}]}}");

    // Test sort on String will null value. Null value should sort last on desc and first on asc.

    s = h.query(reqWithPath("/export", "q", "id:(1 7)", "fl", "intdv", "sort", "stringdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":1},{\"intdv\":7}]}}");

    s = h.query(reqWithPath("/export", "q", "id:(1 7)", "fl", "intdv", "sort", "stringdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":7},{\"intdv\":1}]}}");

    // Test multi-sort params
    s =
        h.query(
            reqWithPath(
                "/export", "q", "id:(1 2)", "fl", "intdv", "sort", "floatdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":2},{\"intdv\":1}]}}");

    s =
        h.query(
            reqWithPath(
                "/export", "q", "id:(1 2)", "fl", "intdv", "sort", "floatdv desc,intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":2, \"docs\":[{\"intdv\":1},{\"intdv\":2}]}}");

    // Test three sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,stringdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");

    // Test three sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,stringdv desc,intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");

    // Test four sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,floatdv desc,floatdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");

    // Test five sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "intdv desc,floatdv asc,floatdv desc,floatdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv desc,intdv asc,floatdv desc,floatdv desc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");

    // Test six sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,intdv desc,floatdv asc,floatdv desc,floatdv asc,intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");

    // Test seven sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv desc,intdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");

    // Test eight sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,intdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "intdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,intdv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");

    // Test nine sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "intdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,intdv asc,intdv desc,floatdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,intdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,intdv desc,intdv asc,floatdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");

    // Test ten sort fields
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "intdv asc,floatdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,intdv asc,intdv desc,floatdv desc,floatdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":1},{\"intdv\":2},{\"intdv\":3}]}}");
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 2 3)",
                "fl",
                "intdv",
                "sort",
                "floatdv asc,intdv desc,floatdv asc,floatdv desc,floatdv asc,floatdv desc,intdv desc,intdv asc,floatdv desc,floatdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":2},{\"intdv\":1}]}}");

    s = h.query(reqWithPath("/export", "q", "id:(1 2 3)", "fl", "intdv", "sort", "doubledv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":1},{\"intdv\":2}]}}");

    s =
        h.query(
            reqWithPath(
                "/export", "q", "intdv:[2 TO 1000]", "fl", "intdv", "sort", "doubledv desc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":3, \"docs\":[{\"intdv\":3},{\"intdv\":7},{\"intdv\":2}]}}");

    s =
        h.query(
            reqWithPath("/export", "q", "stringdv:blah", "fl", "intdv", "sort", "doubledv desc"));
    assertJsonEquals(
        s, "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":0, \"docs\":[]}}");

    s = h.query(reqWithPath("/export", "q", "id:8", "fl", "stringdv", "sort", "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"stringdv\":\"chello \\\"world\\\"\"}]}}");

    // Test sortable text fields:
    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 OR 3 OR 8)",
                "fl",
                "sortabledv_m_udvas,sortabledv_udvas",
                "sort",
                "sortabledv_udvas asc"));
    assertJsonEquals(
        s,
        "{\n"
            + "  \"responseHeader\":{\"status\":0},\n"
            + "  \"response\":{\n"
            + "    \"numFound\":3,\n"
            + "    \"docs\":[{\n"
            + "        \"sortabledv_m_udvas\":[\"this is some text one_1\"\n"
            + "          ,\"this is some text three_1\"\n"
            + "          ,\"this is some text two_1\"]}\n"
            + "      ,{\n"
            + "        \"sortabledv_udvas\":\"this is some text_1\"}\n"
            + "      ,{\n"
            + "        \"sortabledv_m_udvas\":[\"this is some text one_2\"\n"
            + "          ,\"this is some text three_2\"\n"
            + "          ,\"this is some text two_2\"],\n"
            + "        \"sortabledv_udvas\":\"this is some text_2\"}]}}");

    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 OR 3 OR 8)",
                "fl",
                "sortabledv_m",
                "sort",
                "sortabledv_udvas asc"));
    assertTrue(
        "Should have 400 status when exporting sortabledv_m, it does not have useDocValuesAsStored='true'",
        s.contains("\"status\":400"));
    assertTrue(
        "Should have a cause when exporting sortabledv_m, it does not have useDocValuesAsStored='true'",
        s.contains("includeStoredFields=true"));

    s =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "id:(1 OR 3 OR 8)",
                "fl",
                "sortabledv",
                "sort",
                "sortabledv_udvas asc"));
    assertTrue(
        "Should have 400 status when exporting sortabledv, it does not have useDocValuesAsStored='true'",
        s.contains("\"status\":400"));
    assertTrue(
        "Should have a cause when exporting sortabledv, it does not have useDocValuesAsStored='true'",
        s.contains("includeStoredFields=true"));
  }

  private void assertJsonEquals(String actual, String expected) {
    assertEquals(
        Utils.toJSONString(Utils.fromJSONString(expected)),
        Utils.toJSONString(Utils.fromJSONString(actual)));
  }

  private void testExportRequiredParams() throws Exception {

    // Test whether missing required parameters returns expected errors.

    // String s =  h.query(req("q", "id:1", "qt", "/export", "fl",
    // "floatdv,intdv,stringdv,longdv,doubledv", "sort", "intdv asc"));
    String s;
    s = h.query(reqWithPath("/export"));
    assertTrue("Should have had a sort error", s.contains("No sort criteria"));
    s = h.query(reqWithPath("/export", "sort", "intdv asc"));
    assertTrue("Should have had fl error", s.contains("export field list (fl) must be specified"));
    s = h.query(reqWithPath("/export", "sort", "intdv asc", "fl", "stringdv"));
    // Interesting you don't even need to specify a "q" parameter.

  }

  private void testDates() throws Exception {
    String s = h.query(reqWithPath("/export", "q", "id:1", "fl", "datedv", "sort", "datedv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"datedv\":\"2017-06-16T07:00:00Z\"}]}}");
    s = h.query(reqWithPath("/export", "q", "id:1", "fl", "datedv_m", "sort", "datedv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"datedv_m\":[\"2017-06-16T01:00:00Z\",\"2017-06-16T02:00:00Z\",\"2017-06-16T03:00:00Z\",\"2017-06-16T04:00:00Z\"]}]}}");
  }

  private void testDuplicates() throws Exception {
    // see SOLR-10924
    String expected =
        h.getCore().getLatestSchema().getField("int_is_t").getType().isPointField()
            ? "1,1,1,1"
            : "1";
    String s = h.query(reqWithPath("/export", "q", "id:3", "fl", "int_is_t", "sort", "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"int_is_t\":["
            + expected
            + "]}]}}");
    expected =
        h.getCore().getLatestSchema().getField("int_is_p").getType().isPointField()
            ? "1,1,1,1"
            : "1";
    s = h.query(reqWithPath("/export", "q", "id:8", "fl", "int_is_p", "sort", "intdv asc"));
    assertJsonEquals(
        s,
        "{\"responseHeader\": {\"status\": 0}, \"response\":{\"numFound\":1, \"docs\":[{\"int_is_p\":[1,1,1,1]}]}}");
  }

  /**
   * This test doesn't validate the correctness of results, it just compares the response of the
   * same request when asking for Trie fields vs Point fields. Can be removed once Trie fields are
   * no longer supported
   */
  @Test
  @SuppressForbidden(reason = "using new Date(time) to create random dates")
  public void testRandomNumerics() throws Exception {
    SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.ROOT);
    assertU(delQ("*:*"));
    assertU(commit());
    List<String> trieFields = new ArrayList<String>();
    List<String> pointFields = new ArrayList<String>();
    for (String mv : new String[] {"s", ""}) {
      for (String indexed : new String[] {"_ni", ""}) {
        for (String type : new String[] {"i", "l", "f", "d", "dt"}) {
          String field = "number_" + type + mv + indexed;
          SchemaField sf = h.getCore().getLatestSchema().getField(field + "_t");
          assertTrue(sf.hasDocValues());
          assertNotNull(sf.getType().getNumberType());

          sf = h.getCore().getLatestSchema().getField(field + "_p");
          assertTrue(sf.hasDocValues());
          assertNotNull(sf.getType().getNumberType());
          assertTrue(sf.getType().isPointField());

          trieFields.add(field + "_t");
          pointFields.add(field + "_p");
        }
      }
    }
    for (int i = 0; i < atLeast(100); i++) {
      if (random().nextInt(20) == 0) {
        // have some empty docs
        assertU(adoc("id", String.valueOf(i)));
        continue;
      }

      if (random().nextInt(20) == 0 && i > 0) {
        // delete some docs
        assertU(delI(String.valueOf(i - 1)));
      }

      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", String.valueOf(i));
      addInt(doc, random().nextInt(), false);
      addLong(doc, random().nextLong(), false);
      addFloat(doc, random().nextFloat() * 3000 * (random().nextBoolean() ? 1 : -1), false);
      addDouble(doc, random().nextDouble() * 3000 * (random().nextBoolean() ? 1 : -1), false);
      addDate(doc, dateFormat.format(new Date()), false);

      // MV needs to be unique in order to be the same in Trie vs Points
      Set<Integer> ints = new HashSet<>();
      Set<Long> longs = new HashSet<>();
      Set<Float> floats = new HashSet<>();
      Set<Double> doubles = new HashSet<>();
      Set<String> dates = new HashSet<>();
      for (int j = 0; j < random().nextInt(20); j++) {
        ints.add(random().nextInt());
        longs.add(random().nextLong());
        floats.add(random().nextFloat() * 3000 * (random().nextBoolean() ? 1 : -1));
        doubles.add(random().nextDouble() * 3000 * (random().nextBoolean() ? 1 : -1));
        dates.add(dateFormat.format(new Date(System.currentTimeMillis() + random().nextInt())));
      }
      ints.stream().forEach((val) -> addInt(doc, val, true));
      longs.stream().forEach((val) -> addLong(doc, val, true));
      floats.stream().forEach((val) -> addFloat(doc, val, true));
      doubles.stream().forEach((val) -> addDouble(doc, val, true));
      dates.stream().forEach((val) -> addDate(doc, val, true));

      assertU(adoc(doc));
      if (random().nextInt(20) == 0) {
        assertU(commit());
      }
    }
    assertU(commit());
    doTestQuery("id:1", trieFields, pointFields);
    doTestQuery("*:*", trieFields, pointFields);
    // "id" field is really a string, this is not a numeric range query
    doTestQuery("id:[0 TO 2]", trieFields, pointFields);
    doTestQuery("id:[0 TO 9]", trieFields, pointFields);
    doTestQuery("id:DOES_NOT_EXIST", trieFields, pointFields);
  }

  @Test
  public void testMultipleSorts() throws Exception {
    assertU(delQ("*:*"));
    assertU(commit());

    int numDocs = 1000;

    // 10 unique values
    String[] str_vals = new String[10];
    for (int i = 0; i < str_vals.length; i++) {
      str_vals[i] = TestUtil.randomSimpleString(random(), 10);
    }

    float[] float_vals = new float[10];
    float_vals[0] = 0.0f;
    float_vals[1] = +0.0f;
    float_vals[2] = -0.0f;
    float_vals[3] = +0.00001f;
    float_vals[4] = +0.000011f;
    float_vals[5] = Float.MAX_VALUE;
    float_vals[6] = Float.MIN_VALUE;
    float_vals[7] = 1 / 3f; // 0.33333334
    float_vals[8] = 0.3333333f; // max digits before float loses precision
    float_vals[9] = random().nextFloat();

    for (int i = 0; i < numDocs; i++) {
      int number = TestUtil.nextInt(random(), 0, 9);
      assertU(
          adoc(
              "id",
              String.valueOf(i),
              "floatdv",
              String.valueOf(float_vals[number]),
              "intdv",
              String.valueOf(number),
              "stringdv",
              String.valueOf(str_vals[number]),
              "longdv",
              String.valueOf(number),
              "doubledv",
              String.valueOf(number),
              "datedv",
              randomSkewedDate(),
              "booleandv",
              String.valueOf(random().nextBoolean()),
              "field1_s_dv",
              String.valueOf(str_vals[number]),
              "field2_i_p",
              String.valueOf(number),
              "field3_l_p",
              String.valueOf(number)));
      if (numDocs % 300 == 0) {
        assertU(commit());
      }
    }
    assertU(commit());

    validateSort(numDocs);
  }

  private void createLargeIndex() throws Exception {
    int BATCH_SIZE = 5000;
    int NUM_BATCHES = 20;
    SolrInputDocument[] docs = new SolrInputDocument[BATCH_SIZE];
    for (int i = 0; i < NUM_BATCHES; i++) {
      for (int j = 0; j < BATCH_SIZE; j++) {
        docs[j] =
            new SolrInputDocument(
                "id", String.valueOf(i * BATCH_SIZE + j),
                "sortabledv", TestUtil.randomSimpleString(random(), 2, 3),
                "sortabledv_udvas", String.valueOf((i + j) % 101),
                "small_i_p", String.valueOf((i + j) % 37));
      }
      updateJ(jsonAdd(docs), null);
    }
    assertU(commit());
  }

  @SuppressWarnings("unchecked")
  @Test
  public void testExpr() throws Exception {
    assertU(delQ("*:*"));
    assertU(commit());
    createLargeIndex();
    SolrQueryRequest req =
        reqWithPath(
            "/export",
            "q",
            "*:*",
            "fl",
            "id",
            "sort",
            "id asc",
            "expr",
            "top(n=2,input(),sort=\"id desc\")");
    assertJQ(
        req,
        "response/numFound==100000",
        "response/docs/[0]/id=='99999'",
        "response/docs/[1]/id=='99998'");
    req =
        reqWithPath(
            "/export",
            "q",
            "*:*",
            "fl",
            "id,sortabledv_udvas",
            "sort",
            "sortabledv_udvas asc",
            "expr",
            "unique(input(),over=\"sortabledv_udvas\")");
    String rsp = h.query(req);
    Map<String, Object> rspMap = mapper.readValue(rsp, HashMap.class);
    List<Map<String, Object>> docs =
        (List<Map<String, Object>>) Utils.getObjectByPath(rspMap, false, "/response/docs");
    assertNotNull("missing document results: " + rspMap, docs);
    assertEquals("wrong number of unique docs", 101, docs.size());
    for (int i = 0; i < 100; i++) {
      boolean found = false;
      String si = String.valueOf(i);
      for (Map<String, Object> doc : docs) {
        if (doc.get("sortabledv_udvas").equals(si)) {
          found = true;
          break;
        }
      }
      assertTrue("missing value " + i + " in results", found);
    }
    req =
        reqWithPath(
            "/export",
            "q",
            "*:*",
            "fl",
            "id,sortabledv_udvas,small_i_p",
            "sort",
            "sortabledv_udvas asc",
            "expr",
            "rollup(input(),over=\"sortabledv_udvas\", sum(small_i_p),avg(small_i_p),min(small_i_p),count(*))");
    rsp = h.query(req);
    rspMap = mapper.readValue(rsp, HashMap.class);
    docs = (List<Map<String, Object>>) Utils.getObjectByPath(rspMap, false, "/response/docs");
    assertNotNull("missing document results: " + rspMap, docs);
    assertEquals("wrong number of unique docs", 101, docs.size());
    for (Map<String, Object> doc : docs) {
      assertNotNull("missing sum: " + doc, doc.get("sum(small_i_p)"));
      assertEquals(18000.0, ((Number) doc.get("sum(small_i_p)")).doubleValue(), 1000.0);
      assertNotNull("missing avg: " + doc, doc.get("avg(small_i_p)"));
      assertEquals(18.0, ((Number) doc.get("avg(small_i_p)")).doubleValue(), 1.0);
      assertNotNull("missing count: " + doc, doc.get("count(*)"));
      assertEquals(1000.0, ((Number) doc.get("count(*)")).doubleValue(), 100.0);
    }
    // try invalid field types
    req =
        reqWithPath(
            "/export",
            "q",
            "*:*",
            "fl",
            "id,sortabledv,small_i_p",
            "sort",
            "sortabledv asc",
            "expr",
            "unique(input(),over=\"sortabledv\")");
    rsp = h.query(req);
    rspMap = mapper.readValue(rsp, HashMap.class);
    assertEquals(
        "wrong response status",
        400,
        ((Number) Utils.getObjectByPath(rspMap, false, "/responseHeader/status")).intValue());
    docs = (List<Map<String, Object>>) Utils.getObjectByPath(rspMap, false, "/response/docs");
    assertEquals("wrong number of docs", 1, docs.size());
    Map<String, Object> doc = docs.get(0);
    assertTrue("doc doesn't have exception", doc.containsKey(StreamParams.EXCEPTION));
    assertTrue(
        "wrong exception message",
        doc.get(StreamParams.EXCEPTION).toString().contains("includeStoredFields=true"));
  }

  @Test
  public void testGlobFields() throws Exception {
    assertU(delQ("*:*"));
    assertU(commit());
    createLargeIndex();
    SolrQueryRequest req =
        reqWithPath("/export", "q", "*:*", "fl", "id,*_udvas,*_i_p", "sort", "id asc");
    assertJQ(
        req,
        "response/numFound==100000",
        "response/docs/[0]/id=='0'",
        "response/docs/[1]/id=='1'",
        "response/docs/[0]/sortabledv_udvas=='0'",
        "response/docs/[1]/sortabledv_udvas=='1'",
        "response/docs/[0]/small_i_p==0",
        "response/docs/[1]/small_i_p==1");

    assertU(delQ("*:*"));
    assertU(commit());
    createLargeIndex();
    req = reqWithPath("/export", "q", "*:*", "fl", "*", "sort", "id asc");
    assertJQ(
        req,
        "response/numFound==100000",
        "response/docs/[0]/id=='0'",
        "response/docs/[1]/id=='1'",
        "response/docs/[0]/sortabledv_udvas=='0'",
        "response/docs/[1]/sortabledv_udvas=='1'",
        "response/docs/[0]/small_i_p==0",
        "response/docs/[1]/small_i_p==1");

    String jq = JQ(req);
    assertFalse(
        "Fields without docvalues and useDocValuesAsStored should not be returned",
        jq.contains("\"sortabledv\""));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDocTransformers() throws Exception {
    assertU(delQ("*:*"));
    assertU(adoc("id", "1", "intdv", "10", "intdv_m", "1", "intdv_m", "2"));
    assertU(adoc("id", "2", "intdv", "20"));
    assertU(commit());
    assertU(adoc("id", "3", "intdv", "30"));
    assertU(commit());

    Map<String, Object> selectDocIds = new HashMap<>();
    String selectRsp = h.query(req("q", "*:*", "fl", "id,[docid]", "wt", "json"));
    for (Map<String, Object> doc :
        (List<Map<String, Object>>)
            Utils.getObjectByPath(
                mapper.readValue(selectRsp, Map.class), false, "/response/docs")) {
      selectDocIds.put((String) doc.get("id"), doc.get("[docid]"));
    }
    assertEquals(3, selectDocIds.size());

    // [docid] matches /select's, and fields are materialized (incl. multiValued)
    List<Map<String, Object>> docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath("/export", "q", "*:*", "fl", "id,intdv_m,[docid]", "sort", "id asc"));
    assertEquals(3, docs.size());
    for (Map<String, Object> doc : docs) {
      assertEquals(doc.toString(), selectDocIds.get(doc.get("id")), doc.get("[docid]"));
    }
    assertEquals(List.of(1, 2), docs.get(0).get("intdv_m"));

    // alias renames; transformer local params may contain commas
    docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath(
                    "/export", "q", "*:*", "fl", "id,x:intdv,v:[value v='a,b']", "sort", "id asc"));
    assertEquals(3, docs.size());
    assertEquals(Map.of("id", "1", "x", 10, "v", "a,b"), docs.get(0));

    // a pseudo-field named like a non-exportable field doesn't fetch that field
    docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath(
                    "/export", "q", "*:*", "fl", "id,str_s_stored:[value v=a]", "sort", "id asc"));
    assertEquals(3, docs.size());
    assertEquals(Map.of("id", "1", "str_s_stored", "a"), docs.get(0));
    docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath(
                    "/export",
                    "q",
                    "*:*",
                    "fl",
                    "id,*_stored,str_s_stored:[value v=a]",
                    "sort",
                    "id asc"));
    assertEquals(Map.of("id", "1", "str_s_stored", "a"), docs.get(0));

    // transformed fields are visible to streaming expressions
    docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath(
                    "/export",
                    "q",
                    "*:*",
                    "fl",
                    "id,[docid]",
                    "sort",
                    "id asc",
                    "expr",
                    "top(n=2,input(),sort=\"id desc\")"));
    assertEquals(2, docs.size());
    assertEquals("3", docs.get(0).get("id"));
    assertEquals(selectDocIds.get("3"), docs.get(0).get("[docid]"));

    // score is still rejected
    docs =
        (List<Map<String, Object>>)
            queryJsonReturnDocs(
                reqWithPath("/export", "q", "*:*", "fl", "id,score", "sort", "id asc"));
    assertEquals(1, docs.size());
    assertTrue(
        docs.get(0).toString(),
        docs.get(0).get(StreamParams.EXCEPTION).toString().contains("Scoring"));
  }

  @SuppressWarnings("rawtypes")
  private void validateSort(int numDocs) throws Exception {
    // 10 fields
    List<String> fieldNames =
        new ArrayList<>(
            Arrays.asList(
                "floatdv",
                "intdv",
                "stringdv",
                "longdv",
                "doubledv",
                "datedv",
                "booleandv",
                "field1_s_dv",
                "field2_i_p",
                "field3_l_p"));

    SortFields[] fieldSorts = new SortFields[TestUtil.nextInt(random(), 1, fieldNames.size())];
    for (int i = 0; i < fieldSorts.length; i++) {
      fieldSorts[i] =
          new SortFields(fieldNames.get(TestUtil.nextInt(random(), 0, fieldNames.size() - 1)));
      fieldNames.remove(fieldSorts[i].getField());
    }
    String[] fieldWithOrderStrs = new String[fieldSorts.length];
    String[] fieldStrs = new String[fieldSorts.length];
    for (int i = 0; i < fieldSorts.length; i++) {
      fieldWithOrderStrs[i] = fieldSorts[i].getFieldWithOrder();
      fieldStrs[i] = fieldSorts[i].getField();
    }

    String sortStr = String.join(",", fieldWithOrderStrs); // sort : field1 asc, field2 desc
    String fieldsStr = String.join(",", fieldStrs); // fl :  field1, field2

    List<?> exportDocs =
        queryJsonReturnDocs(
            reqWithPath("/export", "q", "*:*", "fl", "id," + fieldsStr, "sort", sortStr));
    assertEquals(exportDocs.size(), numDocs);

    // equivalent for /select
    List<?> selectDocs =
        queryJsonReturnDocs(
            reqWithPath(
                "/select",
                "q",
                "*:*",
                "fl",
                "id," + fieldsStr,
                "sort",
                sortStr,
                "rows",
                Integer.toString(numDocs),
                "wt",
                "json"));

    assertEquals(selectDocs.size(), numDocs);

    // check that both /select and /export return docs with the same values for the sorted fields
    for (int i = 0; i < exportDocs.size(); i++) {
      Map exportDoc = (Map) exportDocs.get(i);
      Map selectDoc = (Map) selectDocs.get(i);
      for (SortFields fieldSort : fieldSorts) {
        String field = fieldSort.fieldName;
        assertEquals(
            "doc " + i + " differs for field " + field, exportDoc.get(field), selectDoc.get(field));
      }
    }
  }

  @SuppressWarnings("rawtypes")
  private List<?> queryJsonReturnDocs(SolrQueryRequest exportReq) throws Exception {
    String respStr = h.query(exportReq);
    Map respMap = mapper.readValue(respStr, Map.class);
    return (List) ((Map) respMap.get("response")).get("docs");
  }

  private static class SortFields {
    String fieldName;
    String sortOrder;
    String[] orders = {"asc", "desc"};

    SortFields(String fn) {
      this.fieldName = fn;
      this.sortOrder = orders[random().nextInt(2)];
    }

    public String getFieldWithOrder() {
      return this.fieldName + " " + this.sortOrder;
    }

    public String getField() {
      return this.fieldName;
    }

    public String getSort() {
      return this.sortOrder;
    }
  }

  private void doTestQuery(String query, List<String> trieFields, List<String> pointFields)
      throws Exception {
    String trieFieldsFl = String.join(",", trieFields);
    String pointFieldsFl = String.join(",", pointFields);
    String sort =
        pickRandom(
                    (String) pickRandom(trieFields.toArray()),
                    (String) pickRandom(pointFields.toArray()))
                .replace("s_", "_")
            + pickRandom(" asc", " desc");
    String resultPoints =
        h.query(reqWithPath("/export", "q", query, "fl", pointFieldsFl, "sort", sort));
    String resultTries =
        h.query(reqWithPath("/export", "q", query, "fl", trieFieldsFl, "sort", sort));
    assertJsonEquals(resultPoints.replace("_p", ""), resultTries.replace("_t", ""));
  }

  private void addFloat(SolrInputDocument doc, float value, boolean mv) {
    addField(doc, "f", String.valueOf(value), mv);
  }

  private void addDouble(SolrInputDocument doc, double value, boolean mv) {
    addField(doc, "d", String.valueOf(value), mv);
  }

  private void addLong(SolrInputDocument doc, long value, boolean mv) {
    addField(doc, "l", String.valueOf(value), mv);
  }

  private void addInt(SolrInputDocument doc, int value, boolean mv) {
    addField(doc, "i", String.valueOf(value), mv);
  }

  private void addDate(SolrInputDocument doc, String value, boolean mv) {
    addField(doc, "dt", value, mv);
  }

  private void addField(SolrInputDocument doc, String type, String value, boolean mv) {
    doc.addField("number_" + type + (mv ? "s" : "") + "_t", value);
    doc.addField("number_" + type + (mv ? "s" : "") + "_p", value);
    doc.addField("number_" + type + (mv ? "s" : "") + "_ni_t", value);
    doc.addField("number_" + type + (mv ? "s" : "") + "_ni_p", value);
  }

  @Test
  public void testIncludeStoredFieldsExplicitRequest() throws Exception {
    // Test that stored-only fields are returned when includeStoredFields=true
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "intdv", "1",
            "str_s_stored", "hello",
            "num_i_stored", "42",
            "num_l_stored", "1234567890123",
            "num_f_stored", "3.14",
            "num_d_stored", "2.71828",
            "date_dt_stored", "2024-01-15T10:30:00Z",
            "bool_b_stored", "true"));
    assertU(commit());

    String resp =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "id,str_s_stored,num_i_stored,num_l_stored,num_f_stored,num_d_stored,date_dt_stored,bool_b_stored",
                "sort",
                "intdv asc",
                "includeStoredFields",
                "true"));

    assertJsonEquals(
        resp,
        """
            {
              "responseHeader":{"status":0},
              "response":{
                "numFound":1,
                "docs":[{
                    "id":"1",
                    "str_s_stored":"hello",
                    "num_i_stored":42,
                    "num_l_stored":1234567890123,
                    "num_f_stored":3.14,
                    "num_d_stored":2.71828,
                    "date_dt_stored":"2024-01-15T10:30:00Z",
                    "bool_b_stored":true}]}}
            """);
  }

  @Test
  public void testIncludeStoredFieldsErrorWithoutParam() throws Exception {
    // Test that error with hint is thrown when requesting stored-only field without
    // includeStoredFields
    clearIndex();

    assertU(adoc("id", "1", "intdv", "1", "str_s_stored", "hello"));
    assertU(commit());

    // Request stored-only field without includeStoredFields=true should error
    String resp =
        h.query(reqWithPath("/export", "q", "*:*", "fl", "id,str_s_stored", "sort", "intdv asc"));

    assertTrue(
        "Expected error message to contain hint about includeStoredFields",
        resp.contains("includeStoredFields=true"));
    assertTrue("Expected error message to mention the field", resp.contains("str_s_stored"));

    // ... even alongside a glob
    resp =
        h.query(
            reqWithPath("/export", "q", "*:*", "fl", "id,int*,str_s_stored", "sort", "intdv asc"));
    assertTrue(resp, resp.contains("includeStoredFields=true"));
  }

  @Test
  public void testIncludeStoredFieldsGlobSkipsWithoutParam() throws Exception {
    // Test that glob pattern silently skips stored-only fields when includeStoredFields=false
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "intdv", "1",
            "stringdv", "docvalue_string",
            "str_s_stored", "stored_string"));
    assertU(commit());

    // Explicit fl with stored-only field should error
    String resp =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "id,intdv,stringdv,str_s_stored",
                "sort",
                "intdv asc"));

    // Should error because str_s_stored is explicitly requested
    assertTrue(
        "Expected error for explicitly requested stored-only field", resp.contains("str_s_stored"));
    assertTrue(
        "Expected hint about includeStoredFields", resp.contains("includeStoredFields=true"));

    // Now test with glob - should silently skip stored-only fields and succeed
    resp = h.query(reqWithPath("/export", "q", "*:*", "fl", "intdv,*", "sort", "intdv asc"));

    assertJsonEquals(
        resp,
        """
            {
              "responseHeader":{"status":0},
              "response":{
                "numFound":1,
                "docs":[{
                    "id":"1",
                    "intdv":1,
                    "stringdv":"docvalue_string"}]}}
            """);
  }

  @Test
  public void testIncludeStoredFieldsGlobIncludesWithParam() throws Exception {
    // Test that glob pattern includes stored-only fields when includeStoredFields=true
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "intdv", "1",
            "stringdv", "docvalue_string",
            "str_s_stored", "stored_string"));
    assertU(commit());

    // Glob fl=* with includeStoredFields=true should include stored-only fields
    String resp =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "*",
                "sort",
                "intdv asc",
                "includeStoredFields",
                "true"));

    assertJsonEquals(
        resp,
        """
            {
              "responseHeader":{"status":0},
              "response":{
                "numFound":1,
                "docs":[{
                    "intdv":1,
                    "stringdv":"docvalue_string",
                    "id":"1",
                    "str_s_stored":"stored_string"}]}}
            """);
  }

  @Test
  public void testIncludeStoredFieldsMultiValued() throws Exception {
    // Test that multi-valued stored-only fields work correctly
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "intdv", "1",
            "strs_ss_stored", "value1",
            "strs_ss_stored", "value2",
            "strs_ss_stored", "value3",
            "nums_is_stored", "10",
            "nums_is_stored", "20",
            "nums_is_stored", "30"));
    assertU(commit());

    String resp =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "id,strs_ss_stored,nums_is_stored",
                "sort",
                "intdv asc",
                "includeStoredFields",
                "true"));

    assertJsonEquals(
        resp,
        """
            {
              "responseHeader":{"status":0},
              "response":{
                "numFound":1,
                "docs":[{
                    "id":"1",
                    "strs_ss_stored":["value1","value2","value3"],
                    "nums_is_stored":[10,20,30]}]}}
            """);
  }

  @Test
  public void testIncludeStoredFieldsAllTypes() throws Exception {
    // Test all supported stored field types including Date
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "intdv", "1",
            "str_s_stored", "test_string",
            "num_i_stored", "123",
            "num_l_stored", "9876543210",
            "num_f_stored", "1.5",
            "num_d_stored", "2.5",
            "date_dt_stored", "2025-12-25T00:00:00Z",
            "bool_b_stored", "false"));
    assertU(
        adoc(
            "id", "2",
            "intdv", "2",
            "str_s_stored", "another_string",
            "num_i_stored", "456",
            "num_l_stored", "1234567890",
            "num_f_stored", "2.5",
            "num_d_stored", "3.5",
            "date_dt_stored", "2025-06-15T12:30:00Z",
            "bool_b_stored", "true"));
    assertU(commit());

    String resp =
        h.query(
            reqWithPath(
                "/export",
                "q",
                "*:*",
                "fl",
                "id,str_s_stored,num_i_stored,num_l_stored,num_f_stored,num_d_stored,date_dt_stored,bool_b_stored",
                "sort",
                "intdv asc",
                "includeStoredFields",
                "true"));

    assertJsonEquals(
        resp,
        """
            {
              "responseHeader":{"status":0},
              "response":{
                "numFound":2,
                "docs":[{
                    "id":"1",
                    "str_s_stored":"test_string",
                    "num_i_stored":123,
                    "num_l_stored":9876543210,
                    "num_f_stored":1.5,
                    "num_d_stored":2.5,
                    "date_dt_stored":"2025-12-25T00:00:00Z",
                    "bool_b_stored":false},
                  {
                    "id":"2",
                    "str_s_stored":"another_string",
                    "num_i_stored":456,
                    "num_l_stored":1234567890,
                    "num_f_stored":2.5,
                    "num_d_stored":3.5,
                    "date_dt_stored":"2025-06-15T12:30:00Z",
                    "bool_b_stored":true}]}}
            """);
  }

  @Test
  public void testSortingWithoutDocValues() throws Exception {
    // Attempting to sort on a field without DocValues should fail
    clearIndex();

    assertU(
        adoc(
            "id", "1",
            "sorted_i_stored", "0"));
    assertU(commit());

    String error = "must have DocValues to use this feature";
    try (ErrorLogMuter errors = ErrorLogMuter.substring(error)) {
      String resp =
          h.query(
              reqWithPath(
                  "/export",
                  "q",
                  "*:*",
                  "fl",
                  "id",
                  "sort",
                  "sorted_i_stored asc",
                  "includeStoredFields",
                  "true"));
      assertExportError(resp, error);
      assertEquals(1, errors.getCount());
    }
  }

  /**
   * SOLR-13217: collapse only replays group heads, so trailing leaves with no heads leave a null
   * export bitset. {@code /export} must skip those leaves instead of NPEing in {@code
   * BitSetIterator}.
   */
  @Test
  public void testCollapseWithTrailingEmptyLeaf() throws Exception {
    assertU(adoc("id", "1", "group_s_dv", "A", "intdv", "10"));
    assertU(commit());
    assertU(adoc("id", "2", "group_s_dv", "A", "intdv", "1"));
    assertU(commit());

    assertJQ(
        req(
            "q",
            "*:*",
            "fq",
            "{!collapse field=group_s_dv sort='intdv desc'}",
            "fl",
            "id",
            "sort",
            "id asc"),
        "/response/numFound==1",
        "/response/docs/[0]/id=='1'");

    String resp =
        h.query(
            req(
                "q",
                "*:*",
                "qt",
                "/export",
                "fq",
                "{!collapse field=group_s_dv sort='intdv desc'}",
                "fl",
                "id,group_s_dv,intdv",
                "sort",
                "id asc"));
    assertJsonEquals(
        resp,
        "{\"responseHeader\":{\"status\":0},\"response\":{\"numFound\":1,\"docs\":[{\"id\":\"1\",\"group_s_dv\":\"A\",\"intdv\":10}]}}");
  }

  @Test
  public void testReaderFailureReachesClient() throws Exception {
    assumeWorkingMockito();
    IOException failure = new IOException("injected export failure");
    MergeIterator iterator = Mockito.mock(MergeIterator.class);
    Mockito.when(iterator.next()).thenThrow(failure);
    IOConsumer<ExportWriter> inject =
        writer ->
            Mockito.doReturn(iterator)
                .when(writer)
                .getMergeIterator(Mockito.any(), Mockito.any(), Mockito.any());
    // The first documents are already read when the iterator is created.
    IOConsumer<ExportWriter> injectAtStart =
        writer ->
            Mockito.doThrow(failure)
                .when(writer)
                .getMergeIterator(Mockito.any(), Mockito.any(), Mockito.any());
    // The first call validates the sort before the response starts.
    IOConsumer<ExportWriter> injectAtSort =
        writer ->
            Mockito.doCallRealMethod()
                .doThrow(failure)
                .when(writer)
                .getSortDoc(Mockito.any(), Mockito.any());
    for (boolean expression : new boolean[] {false, true}) {
      for (IOConsumer<ExportWriter> configure : List.of(inject, injectAtStart, injectAtSort)) {
        String response;
        try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed")) {
          response = export(expression, configure);
          assertEquals(1, errors.getCount());
        }
        var docs = mapper.readTree(response).get("response").get("docs");
        assertEquals(response, 1, docs.size());
        String message = docs.get(0).get(StreamParams.EXCEPTION).asText();
        assertTrue(response, message.contains(failure.getMessage()));
      }
    }
  }

  @Test
  public void testStoppedSegmentScan() throws Exception {
    assumeWorkingMockito();
    createLargeIndex();
    String response;
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed")) {
      response =
          export(
              false,
              writer ->
                  Mockito.doAnswer(
                          call -> {
                            MergeIterator iterator = (MergeIterator) call.callRealMethod();
                            iterator.stop();
                            return iterator;
                          })
                      .when(writer)
                      .getMergeIterator(Mockito.any(), Mockito.any(), Mockito.any()));
      assertEquals(1, errors.getCount());
    }
    // Later scans end early, except for segments with only a few documents left.
    var result = mapper.readTree(response).get("response");
    var docs = result.get("docs");
    assertTrue("Exported " + docs.size(), docs.size() < result.get("numFound").asInt() / 2);
    String message = docs.get(docs.size() - 1).get(StreamParams.EXCEPTION).asText();
    assertTrue(message, message.contains("Export ended after "));
  }

  @Test
  public void testExpressionWithTwoInputs() throws Exception {
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(commit());
    String sorted = "sort(input(),by=\"id asc\")";
    for (String function : new String[] {"list", "plist"}) {
      try (SolrQueryRequest request =
          req(
              "q",
              "*:*",
              "qt",
              "/export",
              "fl",
              "id",
              "sort",
              "intdv asc",
              "expr",
              function + "(" + sorted + "," + sorted + ")")) {
        String response = h.query(request);
        assertTrue(response, response.contains("input() can only be used once"));
      }
    }
  }

  @Test
  public void testFailureWithoutMessageReachesClient() throws Exception {
    assumeWorkingMockito();
    TupleStream stream = Mockito.mock(TupleStream.class);
    Mockito.when(stream.read()).thenThrow(new IllegalStateException());
    String response = exportExpression(stream);
    assertTrue(response, response.contains(IllegalStateException.class.getName()));
  }

  @Test
  public void testFieldReadEofIsNotAClientDisconnect() throws Exception {
    assumeWorkingMockito();
    EOFException failure = new EOFException("read past end of doc values");
    FieldWriter field = Mockito.mock(FieldWriter.class);
    Mockito.doNothing()
        .doThrow(failure)
        .when(field)
        .write(Mockito.any(), Mockito.any(), Mockito.any());
    IOException thrown =
        expectThrows(
            IOException.class,
            () ->
                export(
                    false,
                    writer ->
                        Mockito.doReturn(List.of(field))
                            .when(writer)
                            .getFieldWriters(Mockito.any(), Mockito.any())));
    assertSame(failure, thrown.getCause());
  }

  @Test
  public void testClientDisconnect() throws Exception {
    assumeWorkingMockito();
    OutputStream sink = disconnectedSink();
    FieldWriter field = Mockito.mock(FieldWriter.class);
    Mockito.doAnswer(
            call -> {
              MapWriter.EntryWriter out = call.getArgument(2);
              out.put("large", "x".repeat(65536));
              return null;
            })
        .when(field)
        .write(Mockito.any(), Mockito.any(), Mockito.any());
    export(
        false,
        writer ->
            Mockito.doReturn(List.of(field))
                .when(writer)
                .getFieldWriters(Mockito.any(), Mockito.any()),
        sink);
    Mockito.verify(field, Mockito.times(1)).write(Mockito.any(), Mockito.any(), Mockito.any());
  }

  @Test
  public void testClientDisconnectDuringExpression() throws Exception {
    assumeWorkingMockito();
    OutputStream sink = disconnectedSink();
    TupleStream stream = Mockito.mock(TupleStream.class);
    Mockito.when(stream.read()).thenReturn(new Tuple("large", "x".repeat(65536)));
    export(true, useStream(stream), sink);
    Mockito.verify(stream, Mockito.times(1)).read();
    Mockito.verify(stream).close();
  }

  @Test
  public void testClientDisconnectDuringErrorResponse() throws Exception {
    assumeWorkingMockito();
    OutputStream sink = disconnectedSink();
    export(false, writer -> writer.res.setException(new IOException("x".repeat(65536))), sink);
    Mockito.verify(sink, Mockito.atLeastOnce())
        .write(Mockito.any(byte[].class), Mockito.anyInt(), Mockito.anyInt());
  }

  private static OutputStream disconnectedSink() throws IOException {
    OutputStream sink = Mockito.mock(OutputStream.class);
    Mockito.doThrow(new EOFException("client disconnected"))
        .when(sink)
        .write(Mockito.any(byte[].class), Mockito.anyInt(), Mockito.anyInt());
    return sink;
  }

  /** A failure to close the expression must not leave a response that looks complete. */
  @Test
  public void testFailedCloseReachesClient() throws Exception {
    assumeWorkingMockito();
    TupleStream stream = Mockito.mock(TupleStream.class);
    Mockito.when(stream.read())
        .thenReturn(new Tuple("id", "1"), Tuple.EOF())
        .thenThrow(new IOException("cannot read"));
    Mockito.doThrow(new IOException("cannot close")).when(stream).close();

    var docs = mapper.readTree(exportExpression(stream)).get("response").get("docs");
    assertEquals(docs.toString(), 2, docs.size());
    assertEquals("1", docs.get(0).get("id").asText());
    assertTrue(docs.get(1).get(StreamParams.EXCEPTION).asText().contains("cannot close"));

    // after a read failure, that failure stays the last entry
    docs = mapper.readTree(exportExpression(stream)).get("response").get("docs");
    assertEquals(docs.toString(), 1, docs.size());
    assertTrue(docs.get(0).get(StreamParams.EXCEPTION).asText().contains("cannot read"));
    Mockito.verify(stream, Mockito.times(2)).close();
  }

  @Test
  public void testFailedOpenPreservesOriginalError() throws Exception {
    assumeWorkingMockito();
    TupleStream stream = Mockito.mock(TupleStream.class);
    IOException failure =
        new IOException("cannot open expression", new IllegalStateException("root cause"));
    Mockito.doThrow(failure).when(stream).open();
    Mockito.doThrow(new NullPointerException("partially initialized")).when(stream).close();
    String response = exportExpression(stream);
    assertTrue(response, response.contains("EXCEPTION") && response.contains(failure.getMessage()));
    assertTrue(response, response.contains("root cause"));
    assertEquals(1, failure.getSuppressed().length);
  }

  @Test
  public void testInterruptedExpression() throws Exception {
    assumeWorkingMockito();
    TupleStream stream = Mockito.mock(TupleStream.class);
    Mockito.when(stream.read())
        .thenAnswer(
            call -> {
              Thread.currentThread().interrupt();
              return new Tuple("id", "1");
            })
        .thenReturn(Tuple.EOF());
    try {
      String response = exportExpression(stream);
      assertTrue(
          response,
          response.contains("EXCEPTION") && response.contains("Export expression interrupted"));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    Mockito.verify(stream).close();
  }

  @Test
  public void testExpressionStopsBeforeReadingInput() throws Exception {
    assumeWorkingMockito();
    createLargeIndex();
    TupleStream stream = Mockito.mock(TupleStream.class);
    Mockito.when(stream.read()).thenReturn(Tuple.EOF());
    String response = exportExpression(stream);
    var result = mapper.readTree(response).get("response");
    assertTrue(
        result.get("numFound").asInt() > ExportBuffers.MAX_BATCHES * ExportBuffers.BATCH_SIZE);
    assertTrue(result.get("docs").isEmpty());
    Mockito.verify(stream).close();
  }

  private String exportExpression(TupleStream stream) throws Exception {
    return export(true, useStream(stream));
  }

  private static IOConsumer<ExportWriter> useStream(TupleStream stream) throws IOException {
    StreamFactory factory = Mockito.mock(StreamFactory.class);
    Mockito.when(factory.clone()).thenReturn(factory);
    Mockito.when(factory.constructStream(Mockito.any(StreamExpression.class))).thenReturn(stream);
    return writer -> writer.initialStreamContext.setStreamFactory(factory);
  }

  private String export(boolean expression, IOConsumer<ExportWriter> configure) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    export(expression, configure, out);
    return out.toString(StandardCharsets.UTF_8);
  }

  private void export(boolean expression, IOConsumer<ExportWriter> configure, OutputStream out)
      throws Exception {
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(adoc("id", "2", "intdv", "2"));
    assertU(commit());
    try (SolrQueryRequest request =
        req("q", "*:*", "qt", "/export", "fl", "id", "sort", "intdv asc", "queueSize", "100")) {
      if (expression)
        request.setParams(
            new ModifiableSolrParams(request.getParams()).set(StreamParams.EXPR, "input()"));
      SolrQueryResponse response = new SolrQueryResponse();
      SolrRequestInfo.setRequestInfo(new SolrRequestInfo(request, response));
      try {
        h.getCore().execute(h.getCore().getRequestHandler("/export"), request, response);
        StreamContext context = new StreamContext();
        context.setStreamFactory(new ExportHandler.ExportHandlerStreamFactory());
        try (ExportWriter writer =
            Mockito.spy(new ExportWriter(request, response, "json", context, null, null))) {
          configure.accept(writer);
          writer.write(out);
        }
      } finally {
        SolrRequestInfo.clearRequestInfo();
      }
    }
  }

  @Test
  public void testUnsupportedSortField() throws Exception {
    assertU(adoc("id", "1", "sortabledv", "some text", "field_i_stored", "1"));
    assertU(commit());
    Map<String, String> expectedErrors =
        Map.of(
            "sortabledv", "Must have useDocValuesAsStored='true'",
            "field_i_stored", "must have DocValues to use this feature");
    for (var expected : expectedErrors.entrySet()) {
      SolrParams plain = params("q", "*:*", "fl", "id", "sort", expected.getKey() + " asc");
      SolrParams withExpr = SolrParams.wrapDefaults(params(StreamParams.EXPR, "input()"), plain);
      for (SolrParams params : List.of(plain, withExpr)) {
        try (ErrorLogMuter errors = ErrorLogMuter.substring(expected.getValue())) {
          String resp = h.query(reqWithPath("/export", params));
          assertExportError(resp, expected.getValue());
          assertEquals(1, errors.getCount());
        }
      }
    }
  }

  /** The rows parameter is ignored, also if it is 0 and the core has no queryResultCache. */
  @Test
  public void testZeroRows() throws Exception {
    assertNull(h.getCore().getSolrConfig().queryResultCacheConfig);
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(adoc("id", "2", "intdv", "2"));
    assertU(commit());
    String expected =
        "{\"responseHeader\":{\"status\":0},\"response\":{\"numFound\":2,\"docs\":[{\"id\":\"2\"},{\"id\":\"1\"}]}}";
    for (String rows : new String[] {"0", "1"}) {
      assertJsonEquals(
          h.query(
              reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "intdv desc", "rows", rows)),
          expected);
      String localParamsQuery = "{!lucene rows=" + rows + " sort='intdv desc'}*:*";
      assertJsonEquals(
          h.query(reqWithPath("/export", "q", localParamsQuery, "fl", "id")), expected);
    }
  }

  /** The request has the xport query, but its collector did not run. */
  @Test
  public void testSearchStoppedByQueryLimit() throws Exception {
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(commit());
    String error = "No documents were collected for export";
    TestInjection.queryTimeout =
        new CallerSpecificQueryLimit(Set.of("SearchHandler.processComponentsLocal"));
    try (ErrorLogMuter errors = ErrorLogMuter.substring(error)) {
      String resp = h.query(reqWithPath("/export", "q", "*:*", "fl", "id", "sort", "intdv asc"));
      assertExportError(resp, error);
      assertEquals(1, errors.getCount());
    } finally {
      TestInjection.queryTimeout = null;
    }
  }

  /** For example, if the handler is configured without {@code rq={!xport}}. */
  @Test
  public void testMissingExportQuery() throws Exception {
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(commit());
    SolrQueryRequest req = req("q", "*:*", "qt", "/export", "fl", "id", "sort", "intdv asc");
    SolrQueryResponse rsp = new SolrQueryResponse();
    SolrRequestInfo.setRequestInfo(new SolrRequestInfo(req, rsp));
    try (ErrorLogMuter errors = ErrorLogMuter.substring("xport RankQuery is required")) {
      h.getCore().execute(h.getCore().getRequestHandler("/export"), req, rsp);
      SolrRequestInfo.getRequestInfo().getResponseBuilder().setRankQuery(null);
      req.getContext().remove("export");
      req.getContext().remove("totalHits");
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (ExportWriter writer = new ExportWriter(req, rsp, "json", null, null, null)) {
        writer.write(out);
      }
      assertExportError(out.toString(StandardCharsets.UTF_8), "xport RankQuery is required");
      assertEquals(1, errors.getCount());
    } finally {
      SolrRequestInfo.clearRequestInfo();
      req.close();
    }
  }

  private void assertExportError(String resp, String message) throws Exception {
    var json = mapper.readTree(resp);
    assertEquals(resp, 400, json.at("/responseHeader/status").asInt());
    assertEquals(resp, 1, json.at("/response/docs").size());
    assertTrue(resp, json.at("/response/docs/0/EXCEPTION").asText().contains(message));
  }

  /** The export must fail instead of waiting forever for documents that don't exist. */
  @Test
  public void testFewerDocsThanTotalHits() throws Exception {
    assertU(adoc("id", "1", "intdv", "1"));
    assertU(adoc("id", "2", "intdv", "2"));
    assertU(commit());
    SolrQueryRequest req = req("q", "*:*", "qt", "/export", "fl", "id", "sort", "intdv asc");
    SolrQueryResponse rsp = new SolrQueryResponse();
    SolrRequestInfo.setRequestInfo(new SolrRequestInfo(req, rsp));
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed")) {
      h.getCore().execute(h.getCore().getRequestHandler("/export"), req, rsp);
      req.getContext().put("totalHits", 3);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (ExportWriter writer = new ExportWriter(req, rsp, "json", null, null, null)) {
        writer.write(out);
      }
      String resp = out.toString(StandardCharsets.UTF_8);
      assertTrue(resp, resp.contains("Export ended after 2 of 3 documents"));
      assertEquals(1, errors.getCount());
    } finally {
      SolrRequestInfo.clearRequestInfo();
      req.close();
    }
  }
}
