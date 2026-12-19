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
package org.apache.solr.search.vector;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.ByteVectorSimilarityQuery;
import org.apache.lucene.search.FloatVectorSimilarityQuery;
import org.apache.lucene.search.Query;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.search.QParser;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class VectorSimilarityQParserTest extends SolrTestCaseJ4 {
  String IDField = "id";
  String vectorField = "vector";
  String vectorField2 = "vector2";
  String vectorFieldByteEncoding = "vector_byte_encoding";

  @Before
  public void prepareIndex() throws Exception {
    /* vectorDimension="4" similarityFunction="cosine" */
    initCore("solrconfig_codec.xml", "schema-densevector.xml");

    List<SolrInputDocument> docsToIndex = this.prepareDocs();
    for (SolrInputDocument doc : docsToIndex) {
      assertU(adoc(doc));
    }

    assertU(commit());
  }

  private List<SolrInputDocument> prepareDocs() {
    int docsCount = 13;
    List<SolrInputDocument> docs = new ArrayList<>(docsCount);
    for (int i = 1; i < docsCount + 1; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField(IDField, i);
      docs.add(doc);
    }

    docs.get(0)
        .addField(vectorField, Arrays.asList(1f, 2f, 3f, 4f)); // cosine distance vector1= 1.0
    docs.get(1)
        .addField(
            vectorField, Arrays.asList(1.5f, 2.5f, 3.5f, 4.5f)); // cosine distance vector1= 0.998
    docs.get(2)
        .addField(
            vectorField,
            Arrays.asList(7.5f, 15.5f, 17.5f, 22.5f)); // cosine distance vector1= 0.992
    docs.get(3)
        .addField(
            vectorField, Arrays.asList(1.4f, 2.4f, 3.4f, 4.4f)); // cosine distance vector1= 0.999
    docs.get(4)
        .addField(vectorField, Arrays.asList(30f, 22f, 35f, 20f)); // cosine distance vector1= 0.862
    docs.get(5)
        .addField(vectorField, Arrays.asList(40f, 1f, 1f, 200f)); // cosine distance vector1= 0.756
    docs.get(6)
        .addField(vectorField, Arrays.asList(5f, 10f, 20f, 40f)); // cosine distance vector1= 0.970
    docs.get(7)
        .addField(
            vectorField, Arrays.asList(120f, 60f, 30f, 15f)); // cosine distance vector1= 0.515
    docs.get(8)
        .addField(
            vectorField, Arrays.asList(200f, 50f, 100f, 25f)); // cosine distance vector1= 0.554
    docs.get(9)
        .addField(
            vectorField, Arrays.asList(1.8f, 2.5f, 3.7f, 4.9f)); // cosine distance vector1= 0.997
    docs.get(10)
        .addField(vectorField2, Arrays.asList(1f, 2f, 3f, 4f)); // cosine distance vector2= 1
    docs.get(11)
        .addField(
            vectorField2,
            Arrays.asList(7.5f, 15.5f, 17.5f, 22.5f)); // cosine distance vector2= 0.992
    docs.get(12)
        .addField(
            vectorField2, Arrays.asList(1.5f, 2.5f, 3.5f, 4.5f)); // cosine distance vector2= 0.998

    docs.get(0).addField(vectorFieldByteEncoding, Arrays.asList(1, 2, 3, 4));
    docs.get(1).addField(vectorFieldByteEncoding, Arrays.asList(2, 2, 1, 4));
    docs.get(2).addField(vectorFieldByteEncoding, Arrays.asList(1, 2, 1, 2));
    docs.get(3).addField(vectorFieldByteEncoding, Arrays.asList(7, 2, 1, 3));
    docs.get(4).addField(vectorFieldByteEncoding, Arrays.asList(19, 2, 4, 4));
    docs.get(5).addField(vectorFieldByteEncoding, Arrays.asList(19, 2, 4, 4));
    docs.get(6).addField(vectorFieldByteEncoding, Arrays.asList(18, 2, 4, 4));
    docs.get(7).addField(vectorFieldByteEncoding, Arrays.asList(8, 3, 2, 4));

    return docs;
  }

  @After
  public void cleanUp() {
    clearIndex();
    deleteCore();
  }

  @Test
  public void retrievalOnlyField_shouldRejectVectorSimilarityWithAndWithoutPreFilter() {
    for (String filter : new String[] {"", " preFilter='id:1'"}) {
      assertQEx(
          "Vector similarity queries should reject retrieval-only fields",
          "Vector query parsers require indexed=true for field 'vector_raw_only'",
          req(
              CommonParams.Q,
              "{!vectorSimilarity f=vector_raw_only minReturn=0.8" + filter + "}[1,2,3,4]"),
          SolrException.ErrorCode.BAD_REQUEST);
    }
  }

  @Test
  public void incorrectVectorFieldType_shouldThrowException() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQEx(
        "Incorrect vector field type should throw Exception",
        "only DenseVectorField is compatible with ",
        req(CommonParams.Q, "{!vectorSimilarity f=id}" + vectorToSearch, "fl", "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void undefinedVectorField_shouldThrowException() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQEx(
        "Undefined vector field should throw Exception",
        "undefined field: \"notExistent\"",
        req(CommonParams.Q, "{!vectorSimilarity f=notExistent}" + vectorToSearch, "fl", "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void missingVectorField_shouldThrowException() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQEx(
        "missing vector field should throw Exception",
        "the Dense Vector field 'f' is missing",
        req(CommonParams.Q, "{!vectorSimilarity}" + vectorToSearch, "fl", "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void correctVectorField_shouldSearchOnThatField() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector2 minReturn=0.8}" + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='3']",
        "//result/doc[1]/str[@name='id'][.='11']",
        "//result/doc[2]/str[@name='id'][.='13']",
        "//result/doc[3]/str[@name='id'][.='12']");
  }

  @Test
  public void vectorByteEncodingField_shouldSearchOnThatField() {
    String vectorToSearch = "[2, 2, 1, 3]";

    float minR =
        VectorSimilarityFunction.COSINE.compare(new byte[] {2, 2, 1, 3}, new byte[] {1, 2, 1, 2});
    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding minReturn=" + minR + "}" + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='2']",
        "//result/doc[2]/str[@name='id'][.='3']");

    vectorToSearch = "[8, 3, 2, 4]";
    minR =
        VectorSimilarityFunction.COSINE.compare(new byte[] {8, 3, 2, 4}, new byte[] {7, 2, 1, 3});

    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding minReturn=" + minR + "}" + vectorToSearch,
            "fl",
            "id,score,vector_byte_encoding",
            "indent",
            "true"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='8']",
        "//result/doc[2]/str[@name='id'][.='4']");
  }

  @Test
  public void vectorByteEncodingField_shouldRaiseExceptionIfQueryUsesFloatVectors() {
    String vectorToSearch = "[8.3, 4.3, 2.1, 4.1]";

    assertQEx(
        "incorrect vector element: '8.3'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        "incorrect vector element: '8.3'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void
      vectorByteEncodingField_shouldRaiseExceptionWhenQueryContainsValuesOutsideByteValueRange() {
    String vectorToSearch = "[1, -129, 3, 5]";

    assertQEx(
        "incorrect vector element: ' -129'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        "incorrect vector element: ' -129'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "[1, 3, 156, 5]";

    assertQEx(
        "incorrect vector element: ' 156'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        "incorrect vector element: ' 156'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void missingVectorToSearch_shouldThrowException() {
    assertQEx(
        "missing vector to search should throw Exception",
        "the Dense Vector value 'v' to search is missing",
        req(CommonParams.Q, "{!vectorSimilarity f=vector minReturn=0.0}", "fl", "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void incorrectVectorToSearchDimension_shouldThrowException() {
    String vectorToSearch = "[2.0, 4.4, 3.]";
    assertQEx(
        "missing vector to search should throw Exception",
        "incorrect vector dimension. The vector value has size 3 while it is expected a vector with size 4",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "[2.0, 4.4,,]";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector dimension. The vector value has size 2 while it is expected a vector with size 4",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void incorrectVectorToSearch_shouldThrowException() {
    String vectorToSearch = "2.0, 4.4, 3.5, 6.4";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "[2.0, 4.4, 3.5, 6.4";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "2.0, 4.4, 3.5, 6.4]";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "[2.0, 4.4, 3.5, stringElement]";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector element: ' stringElement'. The expected format is:'[f1,f2..f3]' where each element f is a float",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);

    vectorToSearch = "[2.0, 4.4, , ]";
    assertQEx(
        "incorrect vector to search should throw Exception",
        "incorrect vector element: ' '. The expected format is:'[f1,f2..f3]' where each element f is a float",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.0}" + vectorToSearch,
            "fl",
            "id"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void correctQuery_shouldRankBySimilarityFunction() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.8}" + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='8']",
        "//result/doc[1]/str[@name='id'][.='1']",
        "//result/doc[2]/str[@name='id'][.='4']",
        "//result/doc[3]/str[@name='id'][.='2']",
        "//result/doc[4]/str[@name='id'][.='10']",
        "//result/doc[5]/str[@name='id'][.='3']",
        "//result/doc[6]/str[@name='id'][.='7']",
        "//result/doc[7]/str[@name='id'][.='5']",
        "//result/doc[8]/str[@name='id'][.='6']");
  }

  @Test
  public void vecSimQueryUsedInFilters_shouldFilterResultsBeforeTheQueryExecution() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    // minReturn=0.8 -> 1,4,2,10,3,7,5,6
    assertQ(
        req(
            CommonParams.Q,
            "id:(3 4 9 2)",
            "fq",
            "{!vectorSimilarity f=vector minReturn=0.8}" + vectorToSearch,
            "fq",
            "id:(4 20 9)",
            "fl",
            "id"),
        "//result[@numFound='1']",
        "//result/doc[1]/str[@name='id'][.='4']");
  }

  @Test
  public void vecSimQueryUsedInFiltersWithPreFilter_shouldFilterResultsBeforeTheQueryExecution() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    // minReturn=0.8 w/localparam preFilter -> 1,4,7
    assertQ(
        req(
            CommonParams.Q,
            "id:(3 4 7 2)",
            "fq",
            "{!vectorSimilarity f=vector minReturn=0.8 preFilter='id:(1 4 7 8 9)'}"
                + vectorToSearch,
            "fq",
            "id:(4 20 7)",
            "fl",
            "id"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='7']");
  }

  @Test
  public void vecSimQueryUsedInFilters_rejectIncludeExclude() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    for (String fq :
        Arrays.asList(
            "{!vectorSimilarity f=vector minReturn=0.8 includeTags=xxx}" + vectorToSearch,
            "{!vectorSimilarity f=vector minReturn=0.8 excludeTags=xxx}" + vectorToSearch)) {
      assertQEx(
          "fq={!vectorSimilarity...} incompatible with include/exclude localparams",
          "used as a filter does not support",
          req("q", "*:*", "fq", fq),
          SolrException.ErrorCode.BAD_REQUEST);
    }
  }

  @Test
  public void vecSimQueryAsSubQuery() {
    final SolrParams common = params("fl", "id", "vec", "[1.0, 2.0, 3.0, 4.0]");
    final String filt = "id:(2 4 7 9 8 20)";

    // When vecSim parser is a subquery, it should not pre-filter on any global fq params
    // minReturn -> 1,4,2,10,3,7,5,6 -> fq -> 4,2,7
    assertQ(
        req(common, "fq", filt, "q", "*:* AND {!vectorSimilarity f=vector minReturn=0.8 v=$vec}"),
        "//result[@numFound='3']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='2']",
        "//result/doc[3]/str[@name='id'][.='7']");
    // minReturn -> 1,4,2,10,3,7,5,6 + '8' -> fq -> 4,2,7,8
    assertQ(
        req(
            common,
            "fq",
            filt,
            "q",
            "id:8^=0.01 OR {!vectorSimilarity f=vector minReturn=0.8 v=$vec}"),
        "//result[@numFound='4']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='2']",
        "//result/doc[3]/str[@name='id'][.='7']",
        "//result/doc[4]/str[@name='id'][.='8']");
  }

  @Test
  public void vecSimQueryAsSubQuery_withPreFilter() {
    final SolrParams common = params("fl", "id", "vec", "[1.0, 2.0, 3.0, 4.0]");
    final String filt = "id:(2 4 7 9 8 20 3)";

    // vecSim subquery should still accept `preFilter` local param
    // filt -> minReturn -> 4,2,3,7
    assertQ(
        req(
            common,
            "q",
            "*:* AND {!vectorSimilarity f=vector minReturn=0.8 preFilter='" + filt + "' v=$vec}"),
        "//result[@numFound='4']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='2']",
        "//result/doc[3]/str[@name='id'][.='3']",
        "//result/doc[4]/str[@name='id'][.='7']");

    // it should not pre-filter on any global fq params
    // filt -> minReturn -> 4,2,3,7 -> fq -> 3,7
    assertQ(
        req(
            common,
            "fq",
            "id:(1 9 20 3 5 7 8)",
            "q",
            "*:* AND {!vectorSimilarity f=vector minReturn=0.8 preFilter='" + filt + "' v=$vec}"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='3']",
        "//result/doc[2]/str[@name='id'][.='7']");
    // filt -> minReturn -> 4,2,3,7 + '8' -> fq -> 8,3,7
    assertQ(
        req(
            common,
            "fq",
            "id:(1 9 20 3 5 7 8)",
            "q",
            "id:8^=100 OR {!vectorSimilarity f=vector minReturn=0.8 preFilter='"
                + filt
                + "' v=$vec}"),
        "//result[@numFound='3']",
        "//result/doc[1]/str[@name='id'][.='8']",
        "//result/doc[2]/str[@name='id'][.='3']",
        "//result/doc[3]/str[@name='id'][.='7']");
  }

  @Test
  public void vecSimQueryAsSubQuery_rejectIncludeExclude() {
    final SolrParams common = params("fl", "id", "vec", "[1.0, 2.0, 3.0, 4.0]");

    for (String subq :
        Arrays.asList(
            "{!vectorSimilarity f=vector minReturn=0.8 includeTags=xxx v=$vec}",
            "{!vectorSimilarity f=vector minReturn=0.8 excludeTags=xxx v=$vec}")) {
      assertQEx(
          "vecSim as subquery incompatible with include/exclude localparams",
          "used as a sub-query does not support",
          req(common, "q", "*:* OR " + subq),
          SolrException.ErrorCode.BAD_REQUEST);
    }
  }

  @Test
  public void vecSimQueryWithFilterQuery_singlePreFilterEquivilence() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";
    final SolrParams common = params("fl", "id");

    // these requests should be equivalent
    final String filt = "id:(1 2 7 20)";
    for (SolrQueryRequest req :
        Arrays.asList(
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector minReturn=0.8}" + vectorToSearch,
                "fq",
                filt),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter=\""
                    + filt
                    + "\" minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter=$my_filt minReturn=0.8}" + vectorToSearch,
                "my_filt",
                filt))) {
      assertQ(
          req,
          "//result[@numFound='3']",
          "//result/doc[1]/str[@name='id'][.='1']",
          "//result/doc[2]/str[@name='id'][.='2']",
          "//result/doc[3]/str[@name='id'][.='7']");
    }
  }

  @Test
  public void vecSimQueryWithFilterQuery_multiPreFilterEquivilence() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";
    final SolrParams common = params("fl", "id");

    // these requests should be equivalent
    final String fx = "id:(3 4 9 2 1 )"; // 1 & 10 dropped from intersection
    final String fy = "id:(3 4 9 2 10)";
    final String minR = "minReturn=0.8"; // should exclude 9
    for (SolrQueryRequest req :
        Arrays.asList(
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector " + minR + "}" + vectorToSearch,
                "fq",
                fx,
                "fq",
                fy),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter=\""
                    + fx
                    + "\" preFilter=\""
                    + fy
                    + "\" "
                    + minR
                    + "}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter=$fx preFilter=$fy "
                    + minR
                    + "}"
                    + vectorToSearch,
                "fx",
                fx,
                "fy",
                fy),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter=$multi_filt " + minR + "}" + vectorToSearch,
                "multi_filt",
                fx,
                "multi_filt",
                fy))) {
      assertQ(
          req,
          "//result[@numFound='3']",
          "//result/doc[1]/str[@name='id'][.='4']",
          "//result/doc[2]/str[@name='id'][.='2']",
          "//result/doc[3]/str[@name='id'][.='3']");
    }
  }

  @Test
  public void vecSimQueryWithPreFilter_rejectIncludeExclude() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQEx(
        "vecSim preFilter localparm incompatible with include/exclude localparams",
        "does not support combining preFilter localparam with either",
        // shouldn't matter if global fq w/tag even exists, usage is an error
        req(
            "q",
            "{!vectorSimilarity f=vector minReturn=0.8 preFilter='id:1' includeTags=xxx}"
                + vectorToSearch),
        SolrException.ErrorCode.BAD_REQUEST);
    assertQEx(
        "vecSim preFilter localparm incompatible with include/exclude localparams",
        "does not support combining preFilter localparam with either",
        // shouldn't matter if global fq w/tag even exists, usage is an error
        req(
            "q",
            "{!vectorSimilarity f=vector minReturn=0.8 preFilter='id:1' excludeTags=xxx}"
                + vectorToSearch),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void vecSimQueryWithFilterQuery_preFilterLocalParamOverridesGlobalFilters() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    // trivial case: empty preFilter localparam means no pre-filtering
    assertQ(
        req(
            "q", "{!vectorSimilarity f=vector preFilter='' minReturn=0.8}" + vectorToSearch,
            "fq", "-id:4",
            "fl", "id"),
        "//result[@numFound='7']",
        "//result/doc[1]/str[@name='id'][.='1']",
        "//result/doc[2]/str[@name='id'][.='2']",
        "//result/doc[3]/str[@name='id'][.='10']",
        "//result/doc[4]/str[@name='id'][.='3']");

    // localparam prefiltering, global fqs applied independently
    assertQ(
        req(
            "q",
                "{!vectorSimilarity f=vector preFilter='id:(3 4 9 2 7 8)' minReturn=0.8}"
                    + vectorToSearch,
            "fq", "-id:4",
            "fl", "id"),
        "//result[@numFound='3']",
        "//result/doc[1]/str[@name='id'][.='2']",
        "//result/doc[2]/str[@name='id'][.='3']",
        "//result/doc[3]/str[@name='id'][.='7']");
  }

  @Test
  public void vecSimQueryWithFilterQuery_localParamIncludeExcludeTags() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";
    final SolrParams common =
        params(
            "fl", "id",
            "fq", "{!tag=xx,aa}id:(5 6 7 8 9 10)",
            "fq", "{!tag=yy,aa}id:(1 2 3 4 5 6 7)");

    // These req's are equivalent: pre-filter everything
    // So only 7,6,5 are viable for minReturn=0.8
    for (SolrQueryRequest req :
        Arrays.asList(
            // default behavior is all fq's pre-filter,
            req(common, "q", "{!vectorSimilarity f=vector minReturn=0.8}" + vectorToSearch),
            // diff ways of explicitly requesting both fq params
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa excludeTags='' minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa excludeTags=bogus minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=xx includeTags=yy minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=xx,yy,bogus minReturn=0.8}"
                    + vectorToSearch))) {
      assertQ(
          req,
          "//result[@numFound='3']",
          "//result/doc[1]/str[@name='id'][.='7']",
          "//result/doc[2]/str[@name='id'][.='5']",
          "//result/doc[3]/str[@name='id'][.='6']");
    }
  }

  @Test
  public void vecSimQueryWithFilterQuery_localParamsDisablesAllPreFiltering() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";
    final SolrParams common =
        params(
            "fl", "id",
            "fq", "{!tag=xx,aa}id:(11 7 8 9 10)",
            "fq", "{!tag=yy,aa}id:(1 2 3 4 12 7)");

    // These req's are equivalent: pre-filter nothing
    // So 1,4,2,10,3,7,5,6 are the minReturn=0.8
    // Only 7 matches both of the regular fq params
    for (SolrQueryRequest req :
        Arrays.asList(
            // explicit local empty preFilter
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector preFilter='' minReturn=0.8}" + vectorToSearch),
            // diff ways of explicitly including none of the global fq params
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags='' minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=bogus minReturn=0.8}" + vectorToSearch),
            // diff ways of explicitly excluding all of the global fq params
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=aa minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa excludeTags=aa minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa excludeTags=xx,yy minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=xx,yy excludeTags=aa minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=xx,yy minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=aa minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=xx excludeTags=yy minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=xx excludeTags=yy,bogus minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=xx,yy,bogus minReturn=0.8}"
                    + vectorToSearch))) {
      assertQ(req, "//result[@numFound='1']", "//result/doc[1]/str[@name='id'][.='7']");
    }
  }

  @Test
  public void vecSimQueryWithFilterQuery_localParamCombinedIncludeExcludeTags() {
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";
    final SolrParams common =
        params(
            "fl", "id",
            "fq", "{!tag=xx,aa}id:(11 7 8 9 10)",
            "fq", "{!tag=yy,aa}id:(1 2 3 4 12 7)");

    // These req's are equivalent: prefilter only the 'yy' fq
    // So 1,4,2,3,7 are in the minReturn=0.8
    // Only 7 matches the regular 'xx' fq param
    for (SolrQueryRequest req :
        Arrays.asList(
            // diff ways of only using the 'yy' filter
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=yy,bogus minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=yy excludeTags='' minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector excludeTags=xx,bogus minReturn=0.8}" + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=yy excludeTags=xx minReturn=0.8}"
                    + vectorToSearch),
            req(
                common,
                "q",
                "{!vectorSimilarity f=vector includeTags=aa excludeTags=xx minReturn=0.8}"
                    + vectorToSearch))) {
      assertQ(req, "//result[@numFound='1']", "//result/doc[1]/str[@name='id'][.='7']");
    }
  }

  @Test
  public void vecSimQueryWithMultiSelectFaceting_excludeTags() {
    // NOTE: faceting on id is not very realistic,
    // but it confirms what we care about re:filters w/o needing extra fields.
    final String facet_xpath = "//lst[@name='facet_fields']/lst[@name='id']/int";
    final String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    final SolrParams common =
        params(
            "fl", "id",
            "indent", "true",
            "q", "{!vectorSimilarity f=vector minReturn=0.9 excludeTags=facet_click v=$vec}",
            "vec", vectorToSearch,
            // mimicing "inStock:true"
            "fq", "-id:(2 3)",
            "facet", "true",
            "facet.mincount", "1",
            "facet.field", "{!ex=facet_click}id");

    // initial query, with basic pre-filter and facet counts
    assertQ(
        req(common),
        "//result[@numFound='5']",
        "//result/doc[1]/str[@name='id'][.='1']",
        "//result/doc[2]/str[@name='id'][.='4']",
        "//result/doc[3]/str[@name='id'][.='10']",
        "//result/doc[4]/str[@name='id'][.='7']",
        "//result/doc[5]/str[@name='id'][.='5']",
        "*[count(" + facet_xpath + ")=5]",
        facet_xpath + "[@name='1'][.='1']",
        facet_xpath + "[@name='4'][.='1']",
        facet_xpath + "[@name='10'][.='1']",
        facet_xpath + "[@name='7'][.='1']",
        facet_xpath + "[@name='5'][.='1']");

    // drill down on a single facet constraint
    // multi-select means facet counts shouldn't change
    assertQ(
        req(common, "fq", "{!tag=facet_click}id:(4)"),
        "//result[@numFound='1']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "*[count(" + facet_xpath + ")=5]",
        facet_xpath + "[@name='1'][.='1']",
        facet_xpath + "[@name='4'][.='1']",
        facet_xpath + "[@name='10'][.='1']",
        facet_xpath + "[@name='7'][.='1']",
        facet_xpath + "[@name='5'][.='1']");

    // drill down on an additional facet constraint
    // multi-select means facet counts shouldn't change
    assertQ(
        req(common, "fq", "{!tag=facet_click}id:(4 5)"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='5']",
        "*[count(" + facet_xpath + ")=5]",
        facet_xpath + "[@name='1'][.='1']",
        facet_xpath + "[@name='4'][.='1']",
        facet_xpath + "[@name='10'][.='1']",
        facet_xpath + "[@name='7'][.='1']",
        facet_xpath + "[@name='5'][.='1']");
  }

  /**
   * See {@link org.apache.solr.search.ReRankQParserPlugin.ReRankQueryRescorer#combine(float,
   * boolean, float)}} for more details.
   */
  @Test
  public void vecSimQueryAsRerank_shouldAddSimilarityFunctionScore() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    assertQ(
        req(
            CommonParams.Q,
            "id:(3 4 9 2)",
            "rq",
            "{!rerank reRankQuery=$rqq reRankDocs=4 reRankWeight=1}",
            "rqq",
            "{!vectorSimilarity f=vector minReturn=0.8}" + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='4']",
        "//result/doc[1]/str[@name='id'][.='4']",
        "//result/doc[2]/str[@name='id'][.='2']",
        "//result/doc[3]/str[@name='id'][.='3']",
        "//result/doc[4]/str[@name='id'][.='9']");
  }

  @Test
  public void decay_shouldBuildAdaptiveQuery() throws Exception {
    assertParsedQueryClass(
        "{!vectorSimilarity f=vector minReturn=0.8}[1.0, 2.0, 3.0, 4.0]",
        FloatVectorSimilarityQuery.Explicit.class);
    assertParsedQueryClass(
        "{!vectorSimilarity f=vector minReturn=0.8 decay=0.5}[1.0, 2.0, 3.0, 4.0]",
        FloatVectorSimilarityQuery.Adaptive.class);
    assertParsedQueryClass(
        "{!vectorSimilarity f=vector_byte_encoding minReturn=0.8}[2, 2, 1, 3]",
        ByteVectorSimilarityQuery.Explicit.class);
    assertParsedQueryClass(
        "{!vectorSimilarity f=vector_byte_encoding minReturn=0.8 decay=0.5}[2, 2, 1, 3]",
        ByteVectorSimilarityQuery.Adaptive.class);
  }

  private void assertParsedQueryClass(String qstr, Class<? extends Query> expected)
      throws Exception {
    try (SolrQueryRequest req = req()) {
      assertEquals(expected, QParser.getParser(qstr, req).getQuery().getClass());
    }
  }

  @Test
  public void decay_shouldRankBySimilarityFunction() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    for (String decay : new String[] {"0.5", "1.0"}) {
      assertQ(
          req(
              CommonParams.Q,
              "{!vectorSimilarity f=vector minReturn=0.8 decay=" + decay + "}" + vectorToSearch,
              "fl",
              "id"),
          "//result[@numFound='8']",
          "//result/doc[1]/str[@name='id'][.='1']",
          "//result/doc[2]/str[@name='id'][.='4']",
          "//result/doc[3]/str[@name='id'][.='2']",
          "//result/doc[4]/str[@name='id'][.='10']",
          "//result/doc[5]/str[@name='id'][.='3']",
          "//result/doc[6]/str[@name='id'][.='7']",
          "//result/doc[7]/str[@name='id'][.='5']",
          "//result/doc[8]/str[@name='id'][.='6']");
    }
  }

  @Test
  public void decay_vectorByteEncodingField_shouldSearchOnThatField() {
    String vectorToSearch = "[2, 2, 1, 3]";
    float minR =
        VectorSimilarityFunction.COSINE.compare(new byte[] {2, 2, 1, 3}, new byte[] {1, 2, 1, 2});

    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector_byte_encoding decay=0.5 minReturn="
                + minR
                + "}"
                + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='2']",
        "//result/doc[1]/str[@name='id'][.='2']",
        "//result/doc[2]/str[@name='id'][.='3']");
  }

  @Test
  public void decay_withPreFilter_shouldFilterResultsBeforeTheQueryExecution() {
    String vectorToSearch = "[1.0, 2.0, 3.0, 4.0]";

    // minReturn=0.8 w/localparam preFilter -> 1,4,7
    assertQ(
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.8 decay=0.5 preFilter='id:(1 4 7 8 9)'}"
                + vectorToSearch,
            "fl",
            "id"),
        "//result[@numFound='3']",
        "//result/doc[1]/str[@name='id'][.='1']",
        "//result/doc[2]/str[@name='id'][.='4']",
        "//result/doc[3]/str[@name='id'][.='7']");
  }

  @Test
  public void decay_withMinTraverse_shouldThrowException() {
    assertQEx(
        "decay and minTraverse are mutually exclusive",
        "decay and minTraverse cannot be used together",
        req(
            CommonParams.Q,
            "{!vectorSimilarity f=vector minReturn=0.8 minTraverse=0.7 decay=0.5}[1,2,3,4]"),
        SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void decayOutOfRange_shouldThrowException() {
    for (String decay : new String[] {"-0.1", "1.5", "NaN"}) {
      assertQEx(
          "decay must be in [0, 1]",
          "decay must be between 0 and 1",
          req(
              CommonParams.Q,
              "{!vectorSimilarity f=vector minReturn=0.8 decay=" + decay + "}[1,2,3,4]"),
          SolrException.ErrorCode.BAD_REQUEST);
    }
  }
}
