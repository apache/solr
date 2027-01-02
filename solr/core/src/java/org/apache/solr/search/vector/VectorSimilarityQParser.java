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

import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.ByteVectorSimilarityQuery;
import org.apache.lucene.search.FloatVectorSimilarityQuery;
import org.apache.lucene.search.Query;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.schema.DenseVectorField;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.SyntaxError;
import org.apache.solr.util.vector.DenseVectorParser;

/**
 * Matches documents whose vector similarity to the target vector is at least {@code minReturn}.
 *
 * <p>With {@code decay}, the graph walk adapts to the scores it meets and stops by itself. Without
 * it, the walk continues while neighbors score at least {@code minTraverse}.
 */
public class VectorSimilarityQParser extends AbstractVectorQParserBase {

  // retrieve the top results based on the distance similarity function thresholds
  static final String MIN_RETURN = "minReturn";
  static final String MIN_TRAVERSE = "minTraverse";
  static final String DECAY = "decay";

  static final float DEFAULT_MIN_TRAVERSE = Float.NEGATIVE_INFINITY;

  public VectorSimilarityQParser(
      String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest req) {
    super(qstr, localParams, params, req);
  }

  @Override
  public Query parse() throws SyntaxError {
    final String fieldName = getFieldName();
    final SchemaField schemaField = req.getSchema().getField(fieldName);
    final DenseVectorField denseVectorType = getCheckedFieldType(schemaField);

    denseVectorType.checkKnnQueryParsersSupported();

    final String vectorToSearch = getVectorToSearch();
    final float minTraverse = localParams.getFloat(MIN_TRAVERSE, DEFAULT_MIN_TRAVERSE);
    final Float minReturn = localParams.getFloat(MIN_RETURN);
    if (null == minReturn) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          MIN_RETURN + " is required to use Vector Similarity QParser");
    }
    final Float decay = localParams.getFloat(DECAY);
    if (null != decay) {
      if (null != localParams.get(MIN_TRAVERSE)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            DECAY + " and " + MIN_TRAVERSE + " cannot be used together");
      }
      if (!(decay >= 0f && decay <= 1f)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, DECAY + " must be between 0 and 1, got " + decay);
      }
    }

    final DenseVectorParser vectorBuilder =
        denseVectorType.getVectorBuilder(vectorToSearch, DenseVectorParser.BuilderPhase.QUERY);

    final VectorEncoding vectorEncoding = denseVectorType.getVectorEncoding();
    switch (vectorEncoding) {
      case FLOAT32:
        if (null != decay) {
          return new FloatVectorSimilarityQuery.Adaptive(
              fieldName, vectorBuilder.getFloatVector(), minReturn, decay, getFilterQuery());
        }
        return new FloatVectorSimilarityQuery.Explicit(
            fieldName, vectorBuilder.getFloatVector(), minTraverse, minReturn, getFilterQuery());
      case BYTE:
        if (null != decay) {
          return new ByteVectorSimilarityQuery.Adaptive(
              fieldName, vectorBuilder.getByteVector(), minReturn, decay, getFilterQuery());
        }
        return new ByteVectorSimilarityQuery.Explicit(
            fieldName, vectorBuilder.getByteVector(), minTraverse, minReturn, getFilterQuery());
      default:
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Unexpected state. Vector Encoding: " + vectorEncoding);
    }
  }
}
