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
package org.apache.solr.bench.search;

import static org.apache.solr.bench.generators.SourceDSL.integers;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.apache.solr.bench.BaseBenchState;
import org.apache.solr.bench.Docs;
import org.apache.solr.bench.SolrBenchState;
import org.apache.solr.bench.SolrRandomnessSource;
import org.apache.solr.bench.generators.SolrGen;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * KNN vector search pre-filtered by a dense, cached filter query. Per query and segment, Lucene
 * copies the filter's {@code BitDocSet} into a bitset of accepted docs, which is the cost this
 * benchmark highlights. Low-dimension vectors keep the HNSW search itself cheap.
 */
@Fork(value = 1)
@Warmup(time = 5, iterations = 5)
@Measurement(time = 5, iterations = 5)
@Threads(value = 4)
public class KnnFilteredSearch {

  static final String COLLECTION = "c1";
  static final int DIMS = 4;

  @State(Scope.Benchmark)
  public static class BenchState {

    @Param({"500000"})
    int numDocs;

    /** Approximate percentage of docs matching the filter query. */
    @Param({"50", "90", "99"})
    int density;

    String fq;
    String baseUrl;

    @Setup(Level.Trial)
    public void setupTrial(SolrBenchState solrBenchState) throws Exception {
      System.setProperty("filterCache.enabled", "true");
      System.setProperty("filterCache.size", "10");
      System.setProperty("filterCache.initialSize", "10");

      solrBenchState.startSolr(1);
      solrBenchState.createCollection(COLLECTION, 1, 1);

      Docs docs =
          Docs.docs()
              .field("id", integers().incrementing())
              .field("pct_i", integers().between(0, 99))
              .field(
                  "v_vec4",
                  new SolrGen<List<Float>>() {
                    @Override
                    public List<Float> generate(SolrRandomnessSource in) {
                      List<Float> vector = new ArrayList<>(DIMS);
                      for (int i = 0; i < DIMS; i++) {
                        vector.add(in.next(0, 1_000_000) / 1_000_000f);
                      }
                      return vector;
                    }
                  });
      solrBenchState.index(COLLECTION, docs, numDocs);

      fq = "pct_i:[0 TO " + (density - 1) + "]";
      baseUrl = solrBenchState.nodes.getFirst();
    }
  }

  @State(Scope.Thread)
  public static class ThreadState {
    SplittableRandom random;

    @Setup(Level.Trial)
    public void setup() {
      random = new SplittableRandom(BaseBenchState.getRandomSeed());
    }
  }

  @Benchmark
  public Object knnWithFilter(
      BenchState benchState, ThreadState threadState, SolrBenchState solrBenchState)
      throws SolrServerException, IOException {
    // a random vector per request, so no queryResultCache hits
    StringBuilder vector = new StringBuilder("[");
    for (int i = 0; i < DIMS; i++) {
      if (i > 0) vector.append(',');
      vector.append(threadState.random.nextFloat());
    }
    vector.append(']');
    QueryRequest request =
        new QueryRequest(
            new SolrQuery(
                "q",
                "{!knn f=v_vec4 topK=10}" + vector,
                "fq",
                benchState.fq,
                "rows",
                "10",
                "fl",
                "id"));
    return solrBenchState.client.requestWithBaseUrl(benchState.baseUrl, request, COLLECTION);
  }
}
