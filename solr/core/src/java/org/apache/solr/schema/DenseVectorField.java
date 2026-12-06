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

import static java.util.Optional.ofNullable;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.queries.function.ValueSource;
import org.apache.lucene.queries.function.valuesource.ByteKnnVectorFieldSource;
import org.apache.lucene.queries.function.valuesource.FloatKnnVectorFieldSource;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.FullPrecisionFloatVectorSimilarityValuesSource;
import org.apache.lucene.search.PatienceKnnVectorQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SeededKnnVectorQuery;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.hnsw.HnswGraph;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.Solr101FlatVectorFormat;
import org.apache.solr.search.QParser;
import org.apache.solr.search.vector.KnnQParser.EarlyTerminationParams;
import org.apache.solr.search.vector.SolrKnnByteVectorQuery;
import org.apache.solr.search.vector.SolrKnnFloatVectorQuery;
import org.apache.solr.search.vector.SolrRescoreTopNQuery;
import org.apache.solr.uninverting.UninvertingReader;
import org.apache.solr.util.vector.ByteDenseVectorParser;
import org.apache.solr.util.vector.DenseVectorParser;
import org.apache.solr.util.vector.FloatDenseVectorParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provides a field type to support Lucene's {@link org.apache.lucene.document.KnnByteVectorField}
 * and {@link org.apache.lucene.document.KnnFloatVectorField}. See {@link
 * org.apache.lucene.search.KnnByteVectorQuery} and {@link
 * org.apache.lucene.search.KnnFloatVectorQuery} for more details. It supports a fixed cardinality
 * dimension for the vector and a fixed similarity function. The default similarity is
 * EUCLIDEAN_HNSW (L2). The default algorithm is HNSW. For Lucene 9.1 e.g. See {@link
 * org.apache.lucene.util.hnsw.HnswGraph} for more details about the implementation. <br>
 * Only {@code Indexed} and {@code Stored} attributes are supported.
 */
public class DenseVectorField extends FloatPointField {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  public static final String HNSW_ALGORITHM = "hnsw";
  public static final String FLAT_ALGORITHM = "flat";
  public static final String CAGRA_HNSW_ALGORITHM = "cagra_hnsw";
  public static final String DEFAULT_KNN_ALGORITHM = HNSW_ALGORITHM;
  static final String KNN_VECTOR_DIMENSION = "vectorDimension";
  static final String KNN_ALGORITHM = "knnAlgorithm";
  static final String HNSW_MAX_CONNECTIONS = "hnswMaxConnections";
  static final String HNSW_BEAM_WIDTH = "hnswBeamWidth";
  static final String HNSW_M = "hnswM";
  static final String HNSW_EF_CONSTRUCTION = "hnswEfConstruction";
  private static final Pattern LUCENE_MAX_CONN = Pattern.compile("\\bmaxConn\\b");
  private static final Pattern LUCENE_BEAM_WIDTH = Pattern.compile("\\bbeamWidth\\b");
  static final String VECTOR_ENCODING = "vectorEncoding";
  static final VectorEncoding DEFAULT_VECTOR_ENCODING = VectorEncoding.FLOAT32;
  static final String KNN_SIMILARITY_FUNCTION = "similarityFunction";
  static final VectorSimilarityFunction DEFAULT_SIMILARITY = VectorSimilarityFunction.EUCLIDEAN;

  static final String CUVS_WRITER_THREADS = "cuvsWriterThreads";
  static final String CUVS_INT_GRAPH_DEGREE = "cuvsIntGraphDegree";
  static final String CUVS_GRAPH_DEGREE = "cuvsGraphDegree";
  static final String CUVS_HNSW_LAYERS = "cuvsHnswLayers";
  static final String CUVS_HNSW_MAX_CONNECTIONS = "cuvsHnswM";
  static final String CUVS_HNSW_EF_CONSTRUCTION = "cuvsHnswEfConstruction";
  static final int DEFAULT_CUVS_WRITER_THREADS = 32;
  static final int DEFAULT_CUVS_INT_GRAPH_DEGREE = 128;
  static final int DEFAULT_CUVS_GRAPH_DEGREE = 64;
  static final int DEFAULT_CUVS_HNSW_LAYERS = 1;
  static final int DEFAULT_CUVS_HNSW_MAX_CONNECTIONS = 16;
  static final int DEFAULT_CUVS_HNSW_EF_CONSTRUCTION = 100;

  private int dimension;
  private VectorSimilarityFunction similarityFunction;
  private String knnAlgorithm = DEFAULT_KNN_ALGORITHM;

  /**
   * This parameter is coupled with the hnsw algorithm. Controls how many of the nearest neighbor
   * candidates are connected to the new node. See {@link HnswGraph} for more details.
   */
  private int hnswM = DEFAULT_MAX_CONN;

  /**
   * This parameter is coupled with the hnsw algorithm. The number of candidate neighbors to track
   * while searching the graph for each newly inserted node. See {@link HnswGraph} for details.
   */
  private int hnswEfConstruction = DEFAULT_BEAM_WIDTH;

  /**
   * Encoding for vector value representation. The possible values are FLOAT32 or BYTE. The default
   * encoding is FLOAT32
   */
  private VectorEncoding vectorEncoding;

  private int cuvsWriterThreads;
  private int cuvsIntGraphDegree;
  private int cuvsGraphDegree;
  private int cuvsHnswLayers;
  private int cuvsHnswM;
  private int cuvsHnswEfConstruction;

  public DenseVectorField() {
    super();
  }

  public DenseVectorField(int dimension) {
    this(dimension, DEFAULT_SIMILARITY, DEFAULT_VECTOR_ENCODING);
  }

  public DenseVectorField(int dimension, VectorEncoding vectorEncoding) {
    this(dimension, DEFAULT_SIMILARITY, vectorEncoding);
  }

  public DenseVectorField(
      int dimension, VectorSimilarityFunction similarityFunction, VectorEncoding vectorEncoding) {
    super();
    this.dimension = dimension;
    this.similarityFunction = similarityFunction;
    this.vectorEncoding = vectorEncoding;
  }

  private String getFieldTypeName(IndexSchema schema) {
    return schema != null ? schema.getSchemaName() : "unknown";
  }

  @Override
  public void init(IndexSchema schema, Map<String, String> args) {

    if (args.containsKey("hnswMaxConnections")) {
      log.warn(
          "Deprecated parameter 'hnswMaxConnections' detected in fieldType '{}'. Use 'hnswM' instead.",
          getFieldTypeName(schema));
    }
    if (args.containsKey("hnswBeamWidth")) {
      log.warn(
          "Deprecated parameter 'hnswBeamWidth' detected in fieldType '{}'. Use 'hnswEfConstruction' instead.",
          getFieldTypeName(schema));
    }

    this.dimension =
        ofNullable(args.get(KNN_VECTOR_DIMENSION))
            .map(Integer::parseInt)
            .orElseThrow(
                () ->
                    new SolrException(
                        SolrException.ErrorCode.SERVER_ERROR,
                        "the vector dimension is a mandatory parameter"));
    args.remove(KNN_VECTOR_DIMENSION);

    this.similarityFunction =
        ofNullable(args.get(KNN_SIMILARITY_FUNCTION))
            .map(value -> VectorSimilarityFunction.valueOf(value.toUpperCase(Locale.ROOT)))
            .orElse(DEFAULT_SIMILARITY);
    args.remove(KNN_SIMILARITY_FUNCTION);

    this.knnAlgorithm = args.getOrDefault(KNN_ALGORITHM, DEFAULT_KNN_ALGORITHM);
    args.remove(KNN_ALGORITHM);

    this.vectorEncoding =
        ofNullable(args.get(VECTOR_ENCODING))
            .map(value -> VectorEncoding.valueOf(value.toUpperCase(Locale.ROOT)))
            .orElse(DEFAULT_VECTOR_ENCODING);
    args.remove(VECTOR_ENCODING);

    this.hnswM =
        ofNullable(args.get(HNSW_M))
            .map(Integer::parseInt)
            .orElseGet(
                () ->
                    ofNullable(args.get(HNSW_MAX_CONNECTIONS))
                        .map(Integer::parseInt)
                        .orElse(DEFAULT_MAX_CONN));
    args.remove(HNSW_M);
    args.remove(HNSW_MAX_CONNECTIONS);

    this.hnswEfConstruction =
        ofNullable(args.get(HNSW_EF_CONSTRUCTION))
            .map(Integer::parseInt)
            .orElseGet(
                () ->
                    ofNullable(args.get(HNSW_BEAM_WIDTH))
                        .map(Integer::parseInt)
                        .orElse(DEFAULT_BEAM_WIDTH));
    args.remove(HNSW_EF_CONSTRUCTION);
    args.remove(HNSW_BEAM_WIDTH);

    this.cuvsWriterThreads =
        ofNullable(args.get(CUVS_WRITER_THREADS))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_WRITER_THREADS);
    args.remove(CUVS_WRITER_THREADS);

    this.cuvsIntGraphDegree =
        ofNullable(args.get(CUVS_INT_GRAPH_DEGREE))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_INT_GRAPH_DEGREE);
    args.remove(CUVS_INT_GRAPH_DEGREE);

    this.cuvsGraphDegree =
        ofNullable(args.get(CUVS_GRAPH_DEGREE))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_GRAPH_DEGREE);
    args.remove(CUVS_GRAPH_DEGREE);

    this.cuvsHnswLayers =
        ofNullable(args.get(CUVS_HNSW_LAYERS))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_HNSW_LAYERS);
    args.remove(CUVS_HNSW_LAYERS);

    this.cuvsHnswM =
        ofNullable(args.get(CUVS_HNSW_MAX_CONNECTIONS))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_HNSW_MAX_CONNECTIONS);
    args.remove(CUVS_HNSW_MAX_CONNECTIONS);

    this.cuvsHnswEfConstruction =
        ofNullable(args.get(CUVS_HNSW_EF_CONSTRUCTION))
            .map(Integer::parseInt)
            .orElse(DEFAULT_CUVS_HNSW_EF_CONSTRUCTION);
    args.remove(CUVS_HNSW_EF_CONSTRUCTION);

    this.properties &= ~MULTIVALUED;
    this.properties &= ~UNINVERTIBLE;

    super.init(schema, args);
  }

  public int getDimension() {
    return dimension;
  }

  public VectorSimilarityFunction getSimilarityFunction() {
    return similarityFunction;
  }

  public String getKnnAlgorithm() {
    return knnAlgorithm;
  }

  public Integer getHnswM() {
    return hnswM;
  }

  public Integer getHnswEfConstruction() {
    return hnswEfConstruction;
  }

  public VectorEncoding getVectorEncoding() {
    return vectorEncoding;
  }

  public int getCuvsWriterThreads() {
    return cuvsWriterThreads;
  }

  public int getCuvsIntGraphDegree() {
    return cuvsIntGraphDegree;
  }

  public int getCuvsGraphDegree() {
    return cuvsGraphDegree;
  }

  public int getCuvsHnswLayers() {
    return cuvsHnswLayers;
  }

  public int getCuvsHnswMaxConn() {
    return cuvsHnswM;
  }

  public int getCuvsHnswEfConstruction() {
    return cuvsHnswEfConstruction;
  }

  @Override
  protected boolean enableDocValuesByDefault() {
    return false;
  }

  @Override
  public void checkSchemaField(final SchemaField field) throws SolrException {
    super.checkSchemaField(field);

    if (field.hasDocValues()) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          getClass().getSimpleName() + " fields can not have docValues: " + field.getName());
    }

    switch (vectorEncoding) {
      case FLOAT32:
        if (dimension > KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS) {
          if (log.isWarnEnabled()) {
            log.warn(
                "The vector dimension {} specified for field {} exceeds the current Lucene default max dimension of {}. It's un-tested territory, extra caution and benchmarks are recommended for production systems.",
                dimension,
                field.getName(),
                KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS);
          }
        }
        break;
      case BYTE:
        if (dimension > KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS) {
          if (log.isWarnEnabled()) {
            log.warn(
                "The vector dimension {} specified for field {} exceeds the current Lucene default max dimension of {}. It's un-tested territory, extra caution and benchmarks are recommended for production systems.",
                dimension,
                field.getName(),
                KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS);
          }
        }
        break;
    }

    try {
      // format does not expose any validation, however by constructing
      // we will run lucene level argument validation
      buildKnnVectorsFormat();
    } catch (IllegalArgumentException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          getClass().getSimpleName()
              + " "
              + toSolrParamNames(e.getMessage())
              + ": "
              + field.getName(),
          e);
    }
  }

  /** Replaces Lucene's HNSW argument names with the corresponding Solr parameter names. */
  private static String toSolrParamNames(String luceneMessage) {
    if (luceneMessage == null) {
      return null;
    }
    String message = LUCENE_MAX_CONN.matcher(luceneMessage).replaceAll(HNSW_M);
    return LUCENE_BEAM_WIDTH.matcher(message).replaceAll(HNSW_EF_CONSTRUCTION);
  }

  @Override
  public List<IndexableField> createFields(SchemaField field, Object value) {
    try {
      ArrayList<IndexableField> fields = new ArrayList<>();
      DenseVectorParser vectorBuilder =
          getVectorBuilder(value, DenseVectorParser.BuilderPhase.INDEX);

      if (field.indexed()) {
        fields.add(createField(field, vectorBuilder));
      }
      if (field.stored()) {
        switch (vectorEncoding) {
          case FLOAT32:
            fields.ensureCapacity(vectorBuilder.getFloatVector().length + 1);
            for (float vectorElement : vectorBuilder.getFloatVector()) {
              fields.add(getStoredField(field, vectorElement));
            }
            break;
          case BYTE:
            fields.add(new StoredField(field.getName(), vectorBuilder.getByteVector()));
            break;
        }
      }
      return fields;
    } catch (RuntimeException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Error while creating field '" + field + "' from value '" + value + "'",
          e);
    }
  }

  @Override
  public IndexableField createField(SchemaField field, Object vectorValue) {
    FieldType denseVectorFieldType = getDenseVectorFieldType();

    if (vectorValue == null) return null;
    DenseVectorParser vectorBuilder = (DenseVectorParser) vectorValue;
    switch (vectorEncoding) {
      case BYTE:
        return new KnnByteVectorField(
            field.getName(), vectorBuilder.getByteVector(), denseVectorFieldType);
      case FLOAT32:
        return new KnnFloatVectorField(
            field.getName(), vectorBuilder.getFloatVector(), denseVectorFieldType);
      default:
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Unexpected state. Vector Encoding: " + vectorEncoding);
    }
  }

  /**
   * This is needed at the moment to support dimensions higher than a hard-coded arbitrary Lucene
   * max dimension. N.B. this may stop working and need changes when adopting future Lucene
   * releases.
   *
   * @return a FieldType compatible with Dense vectors
   */
  private FieldType getDenseVectorFieldType() {
    FieldType vectorFieldType =
        new FieldType() {
          @Override
          public int vectorDimension() {
            return dimension;
          }

          @Override
          public VectorEncoding vectorEncoding() {
            return vectorEncoding;
          }

          @Override
          public VectorSimilarityFunction vectorSimilarityFunction() {
            return similarityFunction;
          }
        };

    return vectorFieldType;
  }

  @Override
  public Object toObject(IndexableField f) {
    if (vectorEncoding.equals(VectorEncoding.BYTE)) {
      BytesRef bytesRef = f.binaryValue();
      if (bytesRef != null) {
        List<Number> ret = new ArrayList<>(dimension);
        for (byte b : bytesRef.bytes) {
          ret.add((int) b);
        }
        return ret;
      } else {
        throw new AssertionError("Unexpected state. Field: '" + f + "'");
      }
    }

    return super.toObject(f);
  }

  /**
   * Index Time Parsing The inputValue is an ArrayList with a type that depends on the loader used:
   * - {@link org.apache.solr.handler.loader.XMLLoader}, {@link
   * org.apache.solr.handler.loader.CSVLoader} produces an ArrayList of String - {@link
   * org.apache.solr.handler.loader.JsonLoader} produces an ArrayList of Double - {@link
   * org.apache.solr.handler.loader.JavabinLoader} produces an ArrayList of Float
   */
  public DenseVectorParser getVectorBuilder(
      Object inputValue, DenseVectorParser.BuilderPhase phase) {
    switch (vectorEncoding) {
      case FLOAT32:
        return new FloatDenseVectorParser(dimension, inputValue, phase);
      case BYTE:
        return new ByteDenseVectorParser(dimension, inputValue, phase);
      default:
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Unexpected state. Vector Encoding: " + vectorEncoding);
    }
  }

  public KnnVectorsFormat buildKnnVectorsFormat() {
    if (FLAT_ALGORITHM.equals(knnAlgorithm)) {
      return new Solr101FlatVectorFormat();
    } else {
      return new Lucene99HnswVectorsFormat(hnswM, hnswEfConstruction);
    }
  }

  @Override
  public UninvertingReader.Type getUninversionType(SchemaField sf) {
    return null;
  }

  @Override
  public ValueSource getValueSource(SchemaField field, QParser parser) {

    switch (vectorEncoding) {
      case FLOAT32:
        return new FloatKnnVectorFieldSource(field.getName());
      case BYTE:
        return new ByteKnnVectorFieldSource(field.getName());
    }

    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST, "Vector encoding not supported for function queries.");
  }

  public boolean isQuantized() {
    return false;
  }

  public int resolveRerankOversample(Integer rerankOversample) {
    if (rerankOversample == null) {
      return 1;
    }
    if (rerankOversample < 1) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "rerankOversample (" + rerankOversample + ") must be >= 1");
    }
    if (!isQuantized()) {
      log.warn(
          "Ignoring rerankOversample={} for fieldType '{}': re-ranking only improves recall on quantized dense vector fields",
          rerankOversample,
          getTypeName());
      return 1;
    }
    return rerankOversample;
  }

  public void checkKnnQueryParsersSupported() throws SolrException {
    if (FLAT_ALGORITHM.equals(knnAlgorithm)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "KNN vector queries are not supported for fields using knnAlgorithm=\"flat\". "
              + "Use vectorSimilarity() function queries instead.");
    }
  }

  public Query getKnnVectorQuery(
      String fieldName,
      String vectorToSearch,
      int topK,
      int efSearch,
      Query filterQuery,
      Query seedQuery,
      EarlyTerminationParams earlyTermination,
      Integer filteredSearchThreshold) {
    return getKnnVectorQuery(
        fieldName,
        vectorToSearch,
        topK,
        efSearch,
        filterQuery,
        seedQuery,
        earlyTermination,
        filteredSearchThreshold,
        1);
  }

  public Query getKnnVectorQuery(
      String fieldName,
      String vectorToSearch,
      int topK,
      int efSearch,
      Query filterQuery,
      Query seedQuery,
      EarlyTerminationParams earlyTermination,
      Integer filteredSearchThreshold,
      int rerankOversample) {

    checkKnnQueryParsersSupported();

    DenseVectorParser vectorBuilder =
        getVectorBuilder(vectorToSearch, DenseVectorParser.BuilderPhase.QUERY);

    final int candidateTopK = topK * rerankOversample;

    // Create KnnSearchStrategy if filteredSearchThreshold is provided
    KnnSearchStrategy searchStrategy = null;
    if (filteredSearchThreshold != null) {
      searchStrategy = new KnnSearchStrategy.Hnsw(filteredSearchThreshold);
    }

    Query baseQuery;
    switch (vectorEncoding) {
      case FLOAT32:
        baseQuery =
            searchStrategy != null
                ? new SolrKnnFloatVectorQuery(
                    fieldName,
                    vectorBuilder.getFloatVector(),
                    candidateTopK,
                    efSearch,
                    filterQuery,
                    searchStrategy)
                : new SolrKnnFloatVectorQuery(
                    fieldName,
                    vectorBuilder.getFloatVector(),
                    candidateTopK,
                    efSearch,
                    filterQuery);
        break;
      case BYTE:
        baseQuery =
            searchStrategy != null
                ? new SolrKnnByteVectorQuery(
                    fieldName,
                    vectorBuilder.getByteVector(),
                    topK,
                    efSearch,
                    filterQuery,
                    searchStrategy)
                : new SolrKnnByteVectorQuery(
                    fieldName, vectorBuilder.getByteVector(), topK, efSearch, filterQuery);
        break;
      default:
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Unexpected state. Vector Encoding: " + vectorEncoding);
    }

    // Apply seeding if seedQuery is provided
    if (seedQuery != null) {
      baseQuery = getSeededQuery(baseQuery, seedQuery);
    }

    // Apply early termination if enabled
    if (earlyTermination != null && earlyTermination.isEnabled()) {
      baseQuery = getEarlyTerminationQuery(baseQuery, earlyTermination);
    }

    // Re-rank the oversampled candidates against the raw full precision vectors and keep topK.
    if (rerankOversample > 1) {
      // The similarity function is passed explicitly instead of using
      // RescoreTopNQuery#createFullPrecisionRescorerQuery, which leaves it null until the search
      // resolves it lazily. That would make the query un-printable in the meantime, and
      // debugQuery relies on Query#toString.
      baseQuery =
          new SolrRescoreTopNQuery(
              baseQuery,
              new FullPrecisionFloatVectorSimilarityValuesSource(
                  vectorBuilder.getFloatVector(), fieldName, similarityFunction),
              topK);
    }

    return baseQuery;
  }

  @Override
  public Query getExistenceQuery(QParser parser, SchemaField field) {
    return new FieldExistsQuery(field.getName());
  }

  /**
   * Not Supported. Please use the {!knn} query parser to run K nearest neighbors search queries.
   */
  @Override
  public Query getFieldQuery(QParser parser, SchemaField field, String externalVal) {
    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST,
        "Field Queries are not supported for Dense Vector fields. Please use the {!knn} query parser to run K nearest neighbors search queries.");
  }

  /**
   * Unbounded ranges ({@code [* TO *]}) are treated as existence queries. Bounded range queries are
   * not supported.
   */
  @Override
  public Query getRangeQuery(
      QParser parser,
      SchemaField field,
      String part1,
      String part2,
      boolean minInclusive,
      boolean maxInclusive) {
    if (part1 == null && part2 == null) {
      return getExistenceQuery(parser, field);
    }
    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST,
        "Range Queries are not supported for Dense Vector fields. Please use the {!knn} query parser to run K nearest neighbors search queries.");
  }

  /** Not Supported */
  @Override
  public SortField getSortField(SchemaField field, boolean top) {
    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST, "Cannot sort on a Dense Vector field");
  }

  private Query getSeededQuery(Query knnQuery, Query seed) {
    return switch (knnQuery) {
      case SolrKnnFloatVectorQuery knnFloatQuery ->
          SeededKnnVectorQuery.fromFloatQuery(knnFloatQuery, seed);
      case SolrKnnByteVectorQuery knnByteQuery ->
          SeededKnnVectorQuery.fromByteQuery(knnByteQuery, seed);
      default ->
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, "Invalid type of knn query");
    };
  }

  private Query getEarlyTerminationQuery(Query knnQuery, EarlyTerminationParams earlyTermination) {
    final boolean useExplicitParams =
        (earlyTermination.getSaturationThreshold() != null
            && earlyTermination.getPatience() != null);
    return switch (knnQuery) {
      case SolrKnnFloatVectorQuery knnFloatQuery ->
          useExplicitParams
              ? PatienceKnnVectorQuery.fromFloatQuery(
                  knnFloatQuery,
                  earlyTermination.getSaturationThreshold(),
                  earlyTermination.getPatience())
              : PatienceKnnVectorQuery.fromFloatQuery(knnFloatQuery);
      case SolrKnnByteVectorQuery knnByteQuery ->
          useExplicitParams
              ? PatienceKnnVectorQuery.fromByteQuery(
                  knnByteQuery,
                  earlyTermination.getSaturationThreshold(),
                  earlyTermination.getPatience())
              : PatienceKnnVectorQuery.fromByteQuery(knnByteQuery);
      case SeededKnnVectorQuery seedQuery ->
          useExplicitParams
              ? PatienceKnnVectorQuery.fromSeededQuery(
                  seedQuery,
                  earlyTermination.getSaturationThreshold(),
                  earlyTermination.getPatience())
              : PatienceKnnVectorQuery.fromSeededQuery(seedQuery);
      default ->
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, "Invalid type of knn query");
    };
  }
}
