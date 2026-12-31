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
package org.apache.solr.cuvs;

import com.nvidia.cuvs.CagraIndexParams.CuvsDistanceType;
import com.nvidia.cuvs.lucene.AcceleratedHNSWParams;
import com.nvidia.cuvs.lucene.CuVSCodecs;
import java.lang.invoke.MethodHandles;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.apache.solr.schema.DenseVectorField;
import org.apache.solr.schema.FieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This codec utilizes the accelerated HNSW vectors format from the cuvs-lucene library to build
 * HNSW graphs on the GPU. The graphs are searched on the CPU.
 *
 * @since 10.0.0
 */
public class CuVSCodec extends FilterCodec {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final String FALLBACK_CODEC = "Lucene104";
  private final SolrCore core;
  private final Lucene104Codec fallbackCodec;

  public CuVSCodec(SolrCore core, Lucene104Codec fallback, NamedList<?> args) {
    super(FALLBACK_CODEC, fallback);
    this.core = core;
    this.fallbackCodec = fallback;
    validateFieldTypes(core.getLatestSchema());
  }

  /** Fails core loading, rather than the first flush, if a field type has invalid parameters. */
  private static void validateFieldTypes(IndexSchema schema) {
    for (FieldType fieldType : schema.getFieldTypes().values()) {
      if (fieldType instanceof DenseVectorField vectorType
          && DenseVectorField.CAGRA_HNSW_ALGORITHM.equals(vectorType.getKnnAlgorithm())) {
        buildParams(vectorType);
      }
    }
  }

  /**
   * Translates the {@code cuvs*} attributes of a field type. The graph degrees are not passed on:
   * the HEURISTIC strategy derives them from {@code cuvsHnswM}, so that a graph never has more
   * neighbors per node than the M recorded in its segment allows, which merges on the CPU rely on.
   */
  static AcceleratedHNSWParams buildParams(DenseVectorField vectorType) {
    // The GPU writer fails on other encodings, in a flush or merge, which closes the IndexWriter
    if (vectorType.getVectorEncoding() != VectorEncoding.FLOAT32) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "fieldType '"
              + vectorType.getTypeName()
              + "': knnAlgorithm '"
              + DenseVectorField.CAGRA_HNSW_ALGORITHM
              + "' supports only vectorEncoding FLOAT32, not "
              + vectorType.getVectorEncoding());
    }
    try {
      return new AcceleratedHNSWParams.Builder()
          .withStrategy(AcceleratedHNSWParams.Strategy.HEURISTIC)
          .withWriterThreads(vectorType.getCuvsWriterThreads())
          .withHNSWLayer(vectorType.getCuvsHnswLayers())
          .withMaxConn(vectorType.getCuvsHnswMaxConn())
          .withBeamWidth(vectorType.getCuvsHnswEfConstruction())
          .withCuvsDistanceType(distanceType(vectorType.getSimilarityFunction()))
          .build();
    } catch (IllegalArgumentException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Invalid cuVS parameters in fieldType '"
              + vectorType.getTypeName()
              + "': "
              + e.getMessage(),
          e);
    }
  }

  /** Returns the distance the GPU uses to choose the neighbors in a graph. */
  static CuvsDistanceType distanceType(VectorSimilarityFunction similarity) {
    return switch (similarity) {
      case EUCLIDEAN -> CuvsDistanceType.L2Expanded;
      case COSINE -> CuvsDistanceType.CosineExpanded;
      case DOT_PRODUCT, MAXIMUM_INNER_PRODUCT -> CuvsDistanceType.InnerProduct;
    };
  }

  @Override
  public KnnVectorsFormat knnVectorsFormat() {
    return perFieldKnnVectorsFormat;
  }

  private PerFieldKnnVectorsFormat perFieldKnnVectorsFormat =
      new PerFieldKnnVectorsFormat() {
        @Override
        public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
          final SchemaField schemaField = core.getLatestSchema().getFieldOrNull(field);
          FieldType fieldType = (schemaField == null ? null : schemaField.getType());
          if (fieldType instanceof DenseVectorField vectorType) {
            String knnAlgorithm = vectorType.getKnnAlgorithm();
            if (DenseVectorField.CAGRA_HNSW_ALGORITHM.equals(knnAlgorithm)) {
              if (!schemaField.indexed() && schemaField.useRawVectorsAsStored()) {
                return fallbackCodec.getKnnVectorsFormatForField(field);
              }

              AcceleratedHNSWParams params = buildParams(vectorType);
              if (log.isInfoEnabled()) {
                log.info(
                    "Creating GPU accelerated HNSW format for field {}: cuvsWriterThreads {}, cuvsHnswLayers {}, cuvsHnswM {}, cuvsHnswEfConstruction {}, distance {}",
                    field,
                    params.getWriterThreads(),
                    params.getHnswLayers(),
                    params.getMaxConn(),
                    params.getBeamWidth(),
                    params.getCuvsDistanceType());
              }
              return new HandleReleasingVectorsFormat(CuVSCodecs.acceleratedHNSWFormat(params));
            } else if (DenseVectorField.HNSW_ALGORITHM.equals(knnAlgorithm)) {
              return fallbackCodec.getKnnVectorsFormatForField(field);
            } else {
              throw new SolrException(
                  SolrException.ErrorCode.SERVER_ERROR,
                  knnAlgorithm + " KNN algorithm is not supported");
            }
          }
          return fallbackCodec.getKnnVectorsFormatForField(field);
        }
      };
}
