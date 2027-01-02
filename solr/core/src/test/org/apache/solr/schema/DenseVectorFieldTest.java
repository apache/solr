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

import static org.hamcrest.core.Is.is;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FullPrecisionFloatVectorSimilarityValuesSource;
import org.apache.lucene.search.KnnByteVectorQuery;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.PatienceKnnVectorQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SeededKnnVectorQuery;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.apache.solr.client.solrj.request.JavaBinUpdateRequestCodec;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.AbstractBadConfigTestBase;
import org.apache.solr.handler.loader.JavabinLoader;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.search.vector.KnnQParser;
import org.apache.solr.search.vector.SolrKnnFloatVectorQuery;
import org.apache.solr.search.vector.SolrRescoreTopNQuery;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessorChain;
import org.apache.solr.util.ContentStreamBase;
import org.apache.solr.util.vector.DenseVectorParser;
import org.junit.Before;
import org.junit.Test;

public class DenseVectorFieldTest extends AbstractBadConfigTestBase {

  private DenseVectorField toTestFloatEncoding;
  private DenseVectorField toTestByteEncoding;

  @Before
  public void init() {
    toTestFloatEncoding = new DenseVectorField(3, VectorEncoding.FLOAT32);
    toTestByteEncoding = new DenseVectorField(3, VectorEncoding.BYTE);
  }

  @Test
  public void fieldTypeDefinition_badVectorDimension_shouldThrowException() throws Exception {
    assertConfigs(
        "solrconfig-basic.xml",
        "bad-schema-densevector-dimension.xml",
        "For input string: \"4.6\"");
  }

  @Test
  public void fieldTypeDefinition_nullVectorDimension_shouldThrowException() throws Exception {
    assertConfigs(
        "solrconfig-basic.xml",
        "bad-schema-densevector-dimension-null.xml",
        "the vector dimension is a mandatory parameter");
  }

  @Test
  public void fieldTypeDefinition_badSimilarityDistance_shouldThrowException() throws Exception {
    assertConfigs(
        "solrconfig-basic.xml",
        "bad-schema-densevector-similarity.xml",
        "No enum constant org.apache.lucene.index.VectorSimilarityFunction.NOT_EXISTENT");
  }

  @Test
  public void fieldDefinition_docValues_shouldThrowException() throws Exception {
    assertConfigs(
        "solrconfig-basic.xml",
        "bad-schema-densevector-docvalues.xml",
        "DenseVectorField fields can not have docValues: vector");
  }

  @Test
  public void fieldTypeDefinition_nullSimilarityDistance_shouldUseDefaultSimilarityEuclidean()
      throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector-similarity-null.xml");
      IndexSchema schema = h.getCore().getLatestSchema();

      SchemaField vector = schema.getField("vector");
      assertNotNull(vector);

      DenseVectorField type = (DenseVectorField) vector.getType();
      assertThat(type.getSimilarityFunction(), is(VectorSimilarityFunction.EUCLIDEAN));
      assertThat(type.getDimension(), is(4));

      assertTrue(vector.indexed());
      assertTrue(vector.stored());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void fieldDefinition_correctConfiguration_shouldLoadSchemaField() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();

      SchemaField vector = schema.getField("vector");
      assertNotNull(vector);

      DenseVectorField type = (DenseVectorField) vector.getType();
      assertThat(type.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));
      assertThat(type.getDimension(), is(4));

      assertTrue(vector.indexed());
      assertTrue(vector.stored());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void fieldDefinition_advancedCodecHyperParameter_shouldLoadSchemaField() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-codec-hyperparameter.xml");
      IndexSchema schema = h.getCore().getLatestSchema();

      SchemaField vector = schema.getField("vector");
      assertNotNull(vector);

      DenseVectorField type1 = (DenseVectorField) vector.getType();
      assertThat(type1.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));
      assertThat(type1.getDimension(), is(4));
      assertThat(type1.getKnnAlgorithm(), is("hnsw"));
      assertThat(type1.getHnswM(), is(10));
      assertThat(type1.getHnswEfConstruction(), is(40));

      SchemaField vector2 = schema.getField("vector2");
      assertNotNull(vector2);

      DenseVectorField type2 = (DenseVectorField) vector2.getType();
      assertThat(type2.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));
      assertThat(type2.getDimension(), is(4));
      assertThat(type2.getKnnAlgorithm(), is("hnsw"));
      assertThat(type2.getHnswM(), is(6));
      assertThat(type2.getHnswEfConstruction(), is(60));

      SchemaField vector3 = schema.getField("vector3");
      assertNotNull(vector3);

      DenseVectorField type3 = (DenseVectorField) vector3.getType();
      assertThat(type3.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));
      assertThat(type3.getDimension(), is(5));

      assertThat(type3.getKnnAlgorithm(), is("hnsw"));
      assertThat(type3.getHnswM(), is(8));
      assertThat(type3.getHnswEfConstruction(), is(46));

      SchemaField vectorDefault = schema.getField("vector_default");
      assertNotNull(vectorDefault);

      DenseVectorField typeDefault = (DenseVectorField) vectorDefault.getType();
      assertThat(typeDefault.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));
      assertThat(typeDefault.getKnnAlgorithm(), is("hnsw"));
      assertThat(typeDefault.getDimension(), is(4));
      assertThat(typeDefault.getHnswM(), is(16));
      assertThat(typeDefault.getHnswEfConstruction(), is(100));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void parseVector_NotAList_shouldThrowException() {
    RuntimeException thrown =
        assertThrows(
            "Single string value should throw an exception",
            SolrException.class,
            () -> {
              toTestFloatEncoding
                  .getVectorBuilder("string", DenseVectorParser.BuilderPhase.INDEX)
                  .getFloatVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float"));

    thrown =
        assertThrows(
            "Single string value should throw an exception",
            SolrException.class,
            () -> {
              toTestByteEncoding
                  .getVectorBuilder("string", DenseVectorParser.BuilderPhase.INDEX)
                  .getByteVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)"));

    thrown =
        assertThrows(
            "Single float value should throw an exception",
            SolrException.class,
            () -> {
              toTestFloatEncoding
                  .getVectorBuilder(1.5f, DenseVectorParser.BuilderPhase.INDEX)
                  .getFloatVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float"));

    thrown =
        assertThrows(
            "Single string value should throw an exception",
            SolrException.class,
            () -> {
              toTestByteEncoding
                  .getVectorBuilder("1", DenseVectorParser.BuilderPhase.INDEX)
                  .getByteVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)"));
  }

  @Test
  public void parseVector_notNumericList_shouldThrowException() {
    RuntimeException thrown =
        assertThrows(
            "Incorrect elements should throw an exception",
            SolrException.class,
            () -> {
              toTestFloatEncoding
                  .getVectorBuilder(
                      Arrays.asList(
                          new DenseVectorField(3),
                          new DenseVectorField(4),
                          new DenseVectorField(5)),
                      DenseVectorParser.BuilderPhase.INDEX)
                  .getFloatVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[f1,f2..f3]' where each element f is a float"));

    thrown =
        assertThrows(
            "Incorrect elements should throw an exception",
            SolrException.class,
            () -> {
              toTestByteEncoding
                  .getVectorBuilder(
                      Arrays.asList(
                          new DenseVectorField(3),
                          new DenseVectorField(4),
                          new DenseVectorField(5)),
                      DenseVectorParser.BuilderPhase.INDEX)
                  .getByteVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector format. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)"));
  }

  @Test
  public void parseVector_incorrectVectorDimension_shouldThrowException() {
    toTestFloatEncoding = new DenseVectorField(3);

    RuntimeException thrown =
        assertThrows(
            "Incorrect vector dimension should throw an exception",
            SolrException.class,
            () -> {
              toTestFloatEncoding
                  .getVectorBuilder(Arrays.asList(1.0f, 1.5f), DenseVectorParser.BuilderPhase.INDEX)
                  .getFloatVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector dimension. The vector value has size 2 while it is expected a vector with size 3"));

    thrown =
        assertThrows(
            "Incorrect vector dimension should throw an exception",
            SolrException.class,
            () -> {
              toTestByteEncoding
                  .getVectorBuilder(Arrays.asList(2, 1), DenseVectorParser.BuilderPhase.INDEX)
                  .getByteVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector dimension. The vector value has size 2 while it is expected a vector with size 3"));
  }

  @Test
  public void parseVector_incorrectElement_shouldThrowException() {
    RuntimeException thrown =
        assertThrows(
            "Incorrect elements should throw an exception",
            SolrException.class,
            () -> {
              toTestFloatEncoding
                  .getVectorBuilder(
                      Arrays.asList("1.0f", "string", "string2"),
                      DenseVectorParser.BuilderPhase.INDEX)
                  .getFloatVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector element: 'string'. The expected format is:'[f1,f2..f3]' where each element f is a float"));

    thrown =
        assertThrows(
            "Incorrect elements should throw an exception",
            SolrException.class,
            () -> {
              toTestByteEncoding
                  .getVectorBuilder(
                      Arrays.asList("1", "string", "string2"), DenseVectorParser.BuilderPhase.INDEX)
                  .getByteVector();
            });
    assertThat(
        thrown.getMessage(),
        is(
            "incorrect vector element: 'string'. The expected format is:'[b1,b2..b3]' where each element b is a byte (-128 to 127)"));
  }

  /**
   * The inputValue is an ArrayList with a type that depends on the loader used: - {@link
   * org.apache.solr.handler.loader.XMLLoader}, {@link org.apache.solr.handler.loader.CSVLoader}
   * produces an ArrayList of String
   */
  @Test
  public void parseVector_StringArrayList_shouldParseFloatArray() {
    float[] expected = new float[] {1.1f, 2.2f, 3.3f};
    assertThat(
        toTestFloatEncoding
            .getVectorBuilder(
                Arrays.asList("1.1", "2.2", "3.3"), DenseVectorParser.BuilderPhase.INDEX)
            .getFloatVector(),
        is(expected));
  }

  @Test
  public void parseVector_StringArrayList_shouldParseByteArray() {
    byte[] expected = new byte[] {1, 2, 3};
    assertThat(
        toTestByteEncoding
            .getVectorBuilder(Arrays.asList("1", "2", "3"), DenseVectorParser.BuilderPhase.INDEX)
            .getByteVector(),
        is(expected));
  }

  /**
   * The inputValue is an ArrayList with a type that depends on the loader used: - {@link
   * org.apache.solr.handler.loader.JsonLoader} produces an ArrayList of Double
   */
  @Test
  public void parseVector_DoubleArrayList_shouldParseFloatArray() {
    float[] expected = new float[] {1.7f, 5.4f, 6.6f};
    assertThat(
        toTestFloatEncoding
            .getVectorBuilder(Arrays.asList(1.7d, 5.4d, 6.6d), DenseVectorParser.BuilderPhase.INDEX)
            .getFloatVector(),
        is(expected));
  }

  /**
   * The inputValue is an ArrayList with a type that depends on the loader used: - {@link
   * org.apache.solr.handler.loader.JavabinLoader} produces an ArrayList of Float
   */
  @Test
  public void parseVector_FloatArrayList_shouldParseFloatArray() {
    toTestFloatEncoding = new DenseVectorField(3);
    float[] expected = new float[] {5.5f, 7.7f, 9.8f};

    assertThat(
        toTestFloatEncoding
            .getVectorBuilder(Arrays.asList(5.5f, 7.7f, 9.8f), DenseVectorParser.BuilderPhase.INDEX)
            .getFloatVector(),
        is(expected));
  }

  @Test
  public void parseVector_IntArrayList_shouldParseByteArray() {
    byte[] expected = new byte[] {5, 7, 9};
    assertThat(
        toTestByteEncoding
            .getVectorBuilder(Arrays.asList(5, 7, 9), DenseVectorParser.BuilderPhase.INDEX)
            .getByteVector(),
        is(expected));
  }

  @Test
  public void indexing_notAVectorValue_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      assertFailedU(adoc("id", "0", "vector", "5.4"));
      assertFailedU(adoc("id", "0", "vector", "string"));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void indexing_inconsistentVectorDimension_shouldThrowException() throws Exception {
    try {
      // vectorDimension = 4
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      SolrInputDocument toFailDoc1 = new SolrInputDocument();
      toFailDoc1.addField("id", "0");
      toFailDoc1.addField("vector", Arrays.asList(1, 2, 3));

      SolrInputDocument toFailDoc2 = new SolrInputDocument();
      toFailDoc2.addField("id", "0");
      toFailDoc2.addField("vector", Arrays.asList(1, 2, 3, 4, 5));

      assertFailedU(adoc(toFailDoc1));
      assertFailedU(adoc(toFailDoc2));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void indexing_correctDocument_shouldBeIndexed() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      SolrInputDocument correctDoc = new SolrInputDocument();
      correctDoc.addField("id", "0");
      correctDoc.addField("vector", Arrays.asList(1, 2, 3, 4));

      assertU(adoc(correctDoc));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void indexing_highDimensionalityVectorDocument_shouldBeIndexed() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-high-dimensionality.xml");

      List<Float> highDimensionalityVector = new ArrayList<>();
      for (float i = 0; i < 2048f; i++) {
        highDimensionalityVector.add(i);
      }
      SolrInputDocument correctDoc = new SolrInputDocument();
      correctDoc.addField("id", "0");
      correctDoc.addField("vector", highDimensionalityVector);

      assertU(adoc(correctDoc));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void query_vectorFloatEncoded_storedField_shouldBeReturnedInResults() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "0");
      doc1.addField("vector", Arrays.asList(1.1f, 2.1f, 3.1f, 4.1f));
      assertU(adoc(doc1));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "vector"), "/response/docs/[0]=={'vector':[1.1,2.1,3.1,4.1]}");

    } finally {
      deleteCore();
    }
  }

  @Test
  public void query_vectorByteEncoded_storedField_shouldBeReturnedInResults() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "0");
      doc1.addField("vector_byte_encoding", Arrays.asList(1, 2, 3, 4));

      assertU(adoc(doc1));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "vector_byte_encoding"),
          "/response/docs/[0]=={'vector_byte_encoding':[1,2,3,4]}");

    } finally {
      deleteCore();
    }
  }

  /** Not Supported */
  @Test
  public void query_rangeSearch_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      assertQEx(
          "Running Range queries on a dense vector field should raise an Exception",
          "Cannot parse 'vector:[[1.0 2.0] TO [1.5 2.5]]'",
          req("q", "vector:[[1.0 2.0] TO [1.5 2.5]]", "fl", "vector"),
          SolrException.ErrorCode.BAD_REQUEST);

      assertQEx(
          "Running Range queries on a dense vector field should raise an Exception",
          "Range Queries are not supported for Dense Vector fields."
              + " Please use the {!knn} query parser to run K nearest neighbors search queries.",
          req("q", "vector:[1 TO 5]", "fl", "vector"),
          SolrException.ErrorCode.BAD_REQUEST);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void query_existenceSearch_shouldMatchDocumentsWithVector() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "1");
      doc1.addField("vector", List.of(1.0f, 2.0f, 3.0f, 4.0f));
      assertU(adoc(doc1));

      SolrInputDocument doc2 = new SolrInputDocument();
      doc2.addField("id", "2");
      assertU(adoc(doc2));

      assertU(commit());

      assertJQ(
          req("q", "vector:[* TO *]", "fl", "id", "sort", "id asc"),
          "/response/numFound==1",
          "/response/docs/[0]/id=='1'");

      assertJQ(
          req("q", "vector:*", "fl", "id", "sort", "id asc"),
          "/response/numFound==1",
          "/response/docs/[0]/id=='1'");

      assertJQ(
          req("q", "-vector:*", "fl", "id", "sort", "id asc"),
          "/response/numFound==1",
          "/response/docs/[0]/id=='2'");
    } finally {
      deleteCore();
    }
  }

  /** Not Supported */
  @Test
  public void query_fieldQuery_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      assertQEx(
          "Running Field queries on a dense vector field should raise an Exception",
          "Cannot parse 'vector:[1.0, 2.0, 3.0, 4.0]",
          req("q", "vector:[1.0, 2.0, 3.0, 4.0]", "fl", "vector"),
          SolrException.ErrorCode.BAD_REQUEST);

      assertQEx(
          "Running Field queries on a dense vector field should raise an Exception",
          "Field Queries are not supported for Dense Vector fields."
              + " Please use the {!knn} query parser to run K nearest neighbors search queries.",
          req("q", "vector:\"[1.0, 2.0, 3.0, 4.0]\"", "fl", "vector"),
          SolrException.ErrorCode.BAD_REQUEST);

      assertQEx(
          "Running Field queries on a dense vector field should raise an Exception",
          "Field Queries are not supported for Dense Vector fields."
              + " Please use the {!knn} query parser to run K nearest neighbors search queries.",
          req("q", "vector:2.0", "fl", "vector"),
          SolrException.ErrorCode.BAD_REQUEST);
    } finally {
      deleteCore();
    }
  }

  /** Not Supported */
  @Test
  public void query_sortByVectorField_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      assertQEx(
          "Sort over vectors should raise an Exception",
          "Cannot sort on a Dense Vector field",
          req("q", "*:*", "sort", "vector desc"),
          SolrException.ErrorCode.BAD_REQUEST);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void denseVectorField_shouldBePresentAfterAtomicUpdate() throws Exception {
    assumeTrue(
        "update log must be enabled for atomic update",
        Boolean.getBoolean(System.getProperty("solr.index.updatelog.enabled")));
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "0");
      doc.addField("vector", Arrays.asList(1.1, 2.2, 3.3, 4.4));
      doc.addField("vector_byte_encoding", Arrays.asList(5, 6, 7, 8));
      doc.addField("string_field", "test");

      assertU(adoc(doc));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "*"),
          "/response/docs/[0]/vector==[1.1,2.2,3.3,4.4]",
          "/response/docs/[0]/vector_byte_encoding==[5,6,7,8]",
          "/response/docs/[0]/string_field==test");

      SolrInputDocument updateDoc = new SolrInputDocument();
      updateDoc.addField("id", "0");
      updateDoc.addField("string_field", Map.of("set", "other test"));
      assertU(adoc(updateDoc));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "*"),
          "/response/docs/[0]/vector==[1.1,2.2,3.3,4.4]",
          "/response/docs/[0]/vector_byte_encoding==[5,6,7,8]",
          "/response/docs/[0]/string_field=='other test'");

    } finally {
      deleteCore();
    }
  }

  @Test
  public void denseVectorFieldOnAtomicUpdate_shouldBeUpdatedCorrectly() throws Exception {
    assumeTrue(
        "update log must be enabled for atomic update",
        Boolean.getBoolean(System.getProperty("solr.index.updatelog.enabled")));
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "0");
      doc.addField("vector", Arrays.asList(1.1, 2.2, 3.3, 4.4));
      doc.addField("vector_byte_encoding", Arrays.asList(5, 6, 7, 8));
      doc.addField("string_field", "test");

      assertU(adoc(doc));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "*"),
          "/response/docs/[0]/vector==[1.1,2.2,3.3,4.4]",
          "/response/docs/[0]/vector_byte_encoding==[5,6,7,8]",
          "/response/docs/[0]/string_field==test");

      SolrInputDocument updateDoc = new SolrInputDocument();
      updateDoc.addField("id", "0");
      updateDoc.addField("vector", Map.of("set", Arrays.asList(9.2, 2.2, 3.3, 5.2)));
      updateDoc.addField("vector_byte_encoding", Map.of("set", Arrays.asList(8, 3, 1, 3)));
      assertU(adoc(updateDoc));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "*"),
          "/response/docs/[0]/vector==[9.2,2.2,3.3,5.2]",
          "/response/docs/[0]/vector_byte_encoding==[8,3,1,3]",
          "/response/docs/[0]/string_field=='test'");

    } finally {
      deleteCore();
    }
  }

  @Test
  public void denseVectorByteEncoding_shouldRaiseExceptionWithValuesOutsideBoundaries()
      throws Exception {
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "0");
      doc.addField("vector_byte_encoding", Arrays.asList(128, 6, 7, 8));

      RuntimeException thrown =
          assertThrows(
              "Incorrect elements should throw an exception",
              SolrException.class,
              () -> {
                assertU(adoc(doc));
              });

      assertThat(
          thrown.getMessage(), is("ERROR: [doc=0] Error adding field 'vector_byte_encoding'"));
      assertNull(thrown.getCause());

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "1");
      doc1.addField("vector_byte_encoding", Arrays.asList(1, -129, 7, 8));

      thrown =
          assertThrows(
              "Incorrect elements should throw an exception",
              SolrException.class,
              () -> {
                assertU(adoc(doc1));
              });

      assertThat(
          thrown.getMessage(), is("ERROR: [doc=1] Error adding field 'vector_byte_encoding'"));
      assertNull(thrown.getCause());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void fieldTypeCreateFieldErrorDoesNotLeakFieldValue() throws Exception {
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      // A field type whose conversion fails with a RuntimeException, so the failure surfaces
      // through FieldType.createField's error wrapping.
      FieldType failingType =
          new StrField() {
            @Override
            public String toInternal(String val) {
              throw new IllegalArgumentException("cannot convert: " + val);
            }
          };
      failingType.init(schema, new HashMap<>());
      SchemaField field =
          new SchemaField(
              "failing_field", failingType, FieldProperties.INDEXED | FieldProperties.STORED, null);
      SolrException thrown =
          assertThrows(
              "A failing conversion should throw an exception",
              SolrException.class,
              () -> failingType.createField(field, "secret-value"));
      assertTrue(thrown.getMessage().contains("Error while creating field"));
      assertFalse(thrown.getMessage().contains("secret-value"));
      assertEquals(500, thrown.code());
      assertNull(thrown.getCause());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void denseVectorCreateFieldsErrorDoesNotLeakFieldValue() throws Exception {
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "0");
      doc.addField("vector_byte_encoding", Arrays.asList(128, 6, 7, 8));
      RuntimeException thrown =
          assertThrows(
              "Incorrect elements should throw an exception",
              SolrException.class,
              () -> {
                assertU(adoc(doc));
              });
      assertThat(
          thrown.getMessage(), is("ERROR: [doc=0] Error adding field 'vector_byte_encoding'"));
      assertNull(thrown.getCause());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void denseVectorByteEncoding_shouldRaiseExceptionWithFloatValues() throws Exception {
    try {
      initCore("solrconfig.xml", "schema-densevector.xml");
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "0");
      doc.addField("vector_byte_encoding", Arrays.asList(14.3, 6.2, 7.2, 8.1));

      RuntimeException thrown =
          assertThrows(
              "Incorrect elements should throw an exception",
              SolrException.class,
              () -> {
                assertU(adoc(doc));
              });

      assertThat(
          thrown.getMessage(), is("ERROR: [doc=0] Error adding field 'vector_byte_encoding'"));
      assertNull(thrown.getCause());
    } finally {
      deleteCore();
    }
  }

  private void addDocWithJavaBin(SolrInputDocument doc) throws Exception {
    UpdateRequest ur = new UpdateRequest();
    ur.add(doc);

    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    JavaBinUpdateRequestCodec codec = new JavaBinUpdateRequestCodec();
    codec.marshal(ur, bos);

    byte[] payload = bos.toByteArray();

    ContentStreamBase.ByteArrayStream cs =
        new ContentStreamBase.ByteArrayStream(payload, "application/javabin");

    try (SolrQueryRequest sreq = req()) {
      SolrQueryResponse srsp = new SolrQueryResponse();
      UpdateRequestProcessorChain chain =
          h.getCore().getUpdateProcessorChain(new ModifiableSolrParams());
      try (UpdateRequestProcessor proc = chain.createProcessor(sreq, srsp)) {
        new JavabinLoader().load(sreq, srsp, cs, proc);
        proc.finish();
      }
      h.getCore().getUpdateHandler().commit(new CommitUpdateCommand(sreq, false));
    }
  }

  @Test
  public void testIndexingViaJavaBin() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");

      int variant = random().nextInt(3);
      Object vector;
      String id;

      switch (variant) {
        case 0:
          vector = new float[] {1.1f, 2.2f, 3.3f, 4.4f};
          id = "pf_jb";
          break;
        case 1:
          vector = new double[] {1.1d, 2.2d, 3.3d, 4.4d};
          id = "pd_jb";
          break;
        default:
          vector = Arrays.asList(1.1f, 2.2f, 3.3f, 4.4f);
          id = "lf_jb";
          break;
      }

      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", id);
      doc.addField("vector", vector);

      addDocWithJavaBin(doc);

      assertJQ(
          req("q", "id:" + id, "fl", "vector"), "/response/docs/[0]/vector==[1.1,2.2,3.3,4.4]");

      assertJQ(
          req("q", "{!knn f=vector topK=1}[1.1,2.2,3.3,4.4]", "fl", "id"),
          "/response/numFound==1",
          "/response/docs/[0]/id==\"" + id + "\"");
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_floatNoThresholdInInput_shouldSetDefaultThreshold()
      throws Exception {
    try {
      Integer expectedThreshold = KnnSearchStrategy.DEFAULT_FILTERED_SEARCH_THRESHOLD;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      KnnFloatVectorQuery vectorQuery =
          (KnnFloatVectorQuery)
              type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 3, null, null, null, null);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_floatThresholdInInput_shouldSetCustomThreshold()
      throws Exception {
    try {
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      KnnFloatVectorQuery vectorQuery =
          (KnnFloatVectorQuery)
              type.getKnnVectorQuery(
                  "vector", "[2, 1, 3, 4]", 3, 3, null, null, null, expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_seededFloatThresholdInInput_shouldSetCustomThreshold()
      throws Exception {
    try {
      Query seedQuery = new BooleanQuery.Builder().build();
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      SeededKnnVectorQuery vectorQuery =
          (SeededKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector", "[2, 1, 3, 4]", 3, 3, null, seedQuery, null, expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void
      testFilteredSearchThreshold_earlyTerminationFloatThresholdInInput_shouldSetCustomThreshold()
          throws Exception {
    try {
      KnnQParser.EarlyTerminationParams earlyTermination =
          new KnnQParser.EarlyTerminationParams(true, 0.995, 7);
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      PatienceKnnVectorQuery vectorQuery =
          (PatienceKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector", "[2, 1, 3, 4]", 3, 3, null, null, earlyTermination, expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void
      testFilteredSearchThreshold_seededAndEarlyTerminationFloatThresholdInInput_shouldSetCustomThreshold()
          throws Exception {
    try {
      Query seedQuery = new BooleanQuery.Builder().build();
      KnnQParser.EarlyTerminationParams earlyTermination =
          new KnnQParser.EarlyTerminationParams(true, 0.995, 7);
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      PatienceKnnVectorQuery vectorQuery =
          (PatienceKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector",
                  "[2, 1, 3, 4]",
                  3,
                  3,
                  null,
                  seedQuery,
                  earlyTermination,
                  expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_byteNoThresholdInInput_shouldSetDefaultThreshold()
      throws Exception {
    try {
      Integer expectedThreshold = KnnSearchStrategy.DEFAULT_FILTERED_SEARCH_THRESHOLD;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_byte_encoding");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      KnnByteVectorQuery vectorQuery =
          (KnnByteVectorQuery)
              type.getKnnVectorQuery(
                  "vector_byte_encoding", "[2, 1, 3, 4]", 3, 3, null, null, null, null);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_byteThresholdInInput_shouldSetCustomThreshold()
      throws Exception {
    try {
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_byte_encoding");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      KnnByteVectorQuery vectorQuery =
          (KnnByteVectorQuery)
              type.getKnnVectorQuery(
                  "vector_byte_encoding",
                  "[2, 1, 3, 4]",
                  3,
                  3,
                  null,
                  null,
                  null,
                  expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void testFilteredSearchThreshold_seededByteThresholdInInput_shouldSetCustomThreshold()
      throws Exception {
    try {
      Query seedQuery = new BooleanQuery.Builder().build();
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_byte_encoding");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      SeededKnnVectorQuery vectorQuery =
          (SeededKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector_byte_encoding",
                  "[2, 1, 3, 4]",
                  3,
                  3,
                  null,
                  seedQuery,
                  null,
                  expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void
      testFilteredSearchThreshold_earlyTerminationByteThresholdInInput_shouldSetCustomThreshold()
          throws Exception {
    try {
      KnnQParser.EarlyTerminationParams earlyTermination =
          new KnnQParser.EarlyTerminationParams(true, 0.995, 7);
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_byte_encoding");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      PatienceKnnVectorQuery vectorQuery =
          (PatienceKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector_byte_encoding",
                  "[2, 1, 3, 4]",
                  3,
                  3,
                  null,
                  null,
                  earlyTermination,
                  expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void
      testFilteredSearchThreshold_seededAndEarlyTerminationByteThresholdInInput_shouldSetCustomThreshold()
          throws Exception {
    try {
      Query seedQuery = new BooleanQuery.Builder().build();
      KnnQParser.EarlyTerminationParams earlyTermination =
          new KnnQParser.EarlyTerminationParams(true, 0.995, 7);
      Integer expectedThreshold = 30;

      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_byte_encoding");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();
      PatienceKnnVectorQuery vectorQuery =
          (PatienceKnnVectorQuery)
              type.getKnnVectorQuery(
                  "vector_byte_encoding",
                  "[2, 1, 3, 4]",
                  3,
                  3,
                  null,
                  seedQuery,
                  earlyTermination,
                  expectedThreshold);
      KnnSearchStrategy.Hnsw strategy = (KnnSearchStrategy.Hnsw) vectorQuery.getSearchStrategy();
      Integer threshold = strategy.filteredSearchThreshold();

      assertEquals(expectedThreshold, threshold);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void fieldDefinition_flatAlgorithm_shouldLoadSchemaField() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");
      IndexSchema schema = h.getCore().getLatestSchema();

      SchemaField vector = schema.getField("vector_flat");
      assertNotNull(vector);

      DenseVectorField type = (DenseVectorField) vector.getType();
      assertThat(type.getKnnAlgorithm(), is("flat"));
      assertThat(type.getDimension(), is(4));
      assertThat(type.getSimilarityFunction(), is(VectorSimilarityFunction.COSINE));

      assertTrue(vector.indexed());
      assertTrue(vector.stored());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_knnQuery_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");

      assertQEx(
          "Running {!knn} on a flat vector field should raise an Exception",
          "knnAlgorithm=\"flat\"",
          req("q", "{!knn f=vector_flat topK=2}[1, 2, 3, 4]", "fl", "id"),
          SolrException.ErrorCode.BAD_REQUEST);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_vectorSimilarityFunction_shouldReturnResults() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "0");
      doc1.addField("vector_flat", Arrays.asList(1, 2, 3, 4));
      assertU(adoc(doc1));

      SolrInputDocument doc2 = new SolrInputDocument();
      doc2.addField("id", "1");
      doc2.addField("vector_flat", Arrays.asList(2, 3, 4, 5));
      assertU(adoc(doc2));

      SolrInputDocument doc3 = new SolrInputDocument();
      doc3.addField("id", "2");
      doc3.addField("vector_flat", Arrays.asList(100, 200, 50, 25));
      assertU(adoc(doc3));

      assertU(commit());

      assertJQ(
          req(
              "q", "{!func}vectorSimilarity(vector_flat,[1, 2, 3, 4])",
              "fl", "id,score"),
          "/response/numFound==3",
          "/response/docs/[0]/id=='0'",
          "/response/docs/[0]/score==1.0");

      // Filtered test
      assertJQ(
          req(
              "q", "{!func}vectorSimilarity(vector_flat,[1, 2, 3, 4])",
              "fq", "id:(0 2)",
              "fl", "id,score"),
          "/response/numFound==2",
          "/response/docs/[0]/id=='0'",
          "/response/docs/[0]/score==1.0");
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_storedField_shouldBeReturnedInResults() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "0");
      doc1.addField("vector_flat", Arrays.asList(1.1f, 2.2f, 3.3f, 4.4f));
      assertU(adoc(doc1));
      assertU(commit());

      assertJQ(
          req("q", "id:0", "fl", "vector_flat"),
          "/response/docs/[0]=={'vector_flat':[1.1,2.2,3.3,4.4]}");
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_byteEncoding_shouldWork() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");

      SolrInputDocument doc1 = new SolrInputDocument();
      doc1.addField("id", "0");
      doc1.addField("vector_flat_byte", Arrays.asList(1, 2, 3, 4));
      assertU(adoc(doc1));

      SolrInputDocument doc2 = new SolrInputDocument();
      doc2.addField("id", "1");
      doc2.addField("vector_flat_byte", Arrays.asList(5, 6, 7, 8));
      assertU(adoc(doc2));

      assertU(commit());

      assertJQ(
          req(
              "q", "{!func}vectorSimilarity(vector_flat_byte,[1, 2, 3, 4])",
              "fl", "id,score"),
          "/response/numFound==2",
          "/response/docs/[0]/id=='0'",
          "/response/docs/[0]/score==1.0");
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_vectorSimilarityQParser_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");

      assertQEx(
          "Running {!vectorSimilarity} on a flat vector field should raise an Exception",
          "knnAlgorithm=\"flat\"",
          req(
              "q", "{!vectorSimilarity f=vector_flat minReturn=0.99}[1, 2, 3, 4]",
              "fl", "id"),
          SolrException.ErrorCode.BAD_REQUEST);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void flatAlgorithm_getKnnVectorQuery_shouldThrowException() throws Exception {
    try {
      initCore("solrconfig_codec.xml", "schema-densevector-flat.xml");
      IndexSchema schema = h.getCore().getLatestSchema();
      SchemaField vectorField = schema.getField("vector_flat");
      assertNotNull(vectorField);
      DenseVectorField type = (DenseVectorField) vectorField.getType();

      SolrException ex =
          expectThrows(
              SolrException.class,
              () ->
                  type.getKnnVectorQuery(
                      "vector_flat", "[1, 2, 3, 4]", 3, 3, null, null, null, null));
      assertTrue(ex.getMessage().contains("knnAlgorithm=\"flat\""));
    } finally {
      deleteCore();
    }
  }

  @Test
  public void rerankOversampleOne_shouldNotWrapInRescoreQuery() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      DenseVectorField type = getVectorFieldType("vector");

      Query query =
          type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 3, null, null, null, null, 1);

      assertTrue(query instanceof SolrKnnFloatVectorQuery);
      // no oversampling, so the knn search collects exactly topK candidates
      assertEquals(3, ((SolrKnnFloatVectorQuery) query).getK());
    } finally {
      deleteCore();
    }
  }

  @Test
  public void rerankOversampleNotSpecified_shouldBehaveAsOversampleOne() throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      DenseVectorField type = getVectorFieldType("vector");

      Query withoutOversample =
          type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 3, null, null, null, null);
      Query withOversampleOne =
          type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 3, null, null, null, null, 1);

      assertEquals(withOversampleOne, withoutOversample);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void rerankOversampleGreaterThanOne_shouldWrapInFullPrecisionRescoreQuery()
      throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      DenseVectorField type = getVectorFieldType("vector");

      Query query =
          type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 6, null, null, null, null, 2);

      // the knn search collects topK * rerankOversample candidates, which are then re-ranked
      // against the raw full precision vectors and trimmed back down to topK
      float[] target = new float[] {2, 1, 3, 4};
      Query expected =
          new SolrRescoreTopNQuery(
              new SolrKnnFloatVectorQuery("vector", target, 6, 6, null),
              new FullPrecisionFloatVectorSimilarityValuesSource(
                  target, "vector", VectorSimilarityFunction.COSINE),
              3);

      assertTrue(query instanceof SolrRescoreTopNQuery);
      assertEquals(expected, query);
    } finally {
      deleteCore();
    }
  }

  @Test
  public void rerankOversampleGreaterThanOne_withSeedQuery_shouldRescoreOutermost()
      throws Exception {
    try {
      initCore("solrconfig-basic.xml", "schema-densevector.xml");
      DenseVectorField type = getVectorFieldType("vector");
      Query seedQuery = MatchAllDocsQuery.INSTANCE;

      Query query =
          type.getKnnVectorQuery("vector", "[2, 1, 3, 4]", 3, 6, null, seedQuery, null, null, 2);

      // the re-ranking wraps the seeded query, so that it re-ranks whatever the knn phase returned
      float[] target = new float[] {2, 1, 3, 4};
      Query expected =
          new SolrRescoreTopNQuery(
              SeededKnnVectorQuery.fromFloatQuery(
                  new SolrKnnFloatVectorQuery("vector", target, 6, 6, null), seedQuery),
              new FullPrecisionFloatVectorSimilarityValuesSource(
                  target, "vector", VectorSimilarityFunction.COSINE),
              3);

      assertTrue(query instanceof SolrRescoreTopNQuery);
      assertEquals(expected, query);
    } finally {
      deleteCore();
    }
  }

  private DenseVectorField getVectorFieldType(String fieldName) {
    IndexSchema schema = h.getCore().getLatestSchema();
    SchemaField schemaField = schema.getField(fieldName);
    assertNotNull(schemaField);
    return (DenseVectorField) schemaField.getType();
  }

  @Test
  public void fieldDefinition_useRawVectorsAsStoredOnNonVectorFieldType_shouldThrowException()
      throws Exception {
    for (var fieldType : List.of("string", "boolean", "pint", "plong", "pfloat", "pdouble")) {
      System.setProperty("solr.tests.rawvectors.invalidFieldType", fieldType);

      assertConfigs(
          "solrconfig-basic.xml",
          "bad-schema-use-raw-vectors-as-stored-non-vector.xml",
          "\"useRawVectorsAsStored\" is only supported for vector types.");
    }
  }
}
