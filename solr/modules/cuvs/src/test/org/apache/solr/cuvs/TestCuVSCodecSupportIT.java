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
import com.nvidia.cuvs.CuVSResources;
import com.nvidia.cuvs.lucene.AcceleratedHNSWParams;
import com.nvidia.cuvs.lucene.ThreadLocalCuVSResourcesProvider;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.io.file.PathUtils;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.mockfile.FilterPath;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.VectorUtil;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.core.Solr101FlatVectorFormat;
import org.apache.solr.core.SolrCore;
import org.apache.solr.schema.DenseVectorField;
import org.apache.solr.util.LogListener;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Integration test to verify the indexing and searching using {@link
 * org.apache.solr.cuvs.CuVSCodec}. Without a GPU, the tests that do not need one cover the CPU
 * fallback.
 *
 * @since 10.0.0
 */
public class TestCuVSCodecSupportIT extends SolrTestCaseJ4 {

  private static final int DATASET_SIZE = 1000;
  private static final int DATASET_DIMENSION = 8;
  private static final int NUM_QUERIES = 20;
  private static final int TOPK = 10;
  private static final int CANDIDATES = 100;
  private static final double MIN_RECALL = 0.9;
  private static final String ID_FIELD = "id";
  private static final String SOLRCONFIG_XML = "solrconfig.xml";
  private static final String SCHEMA_XML = "schema.xml";
  private static final String COLLECTION = "collection1";
  private static final String CONF_DIR = COLLECTION + "/conf";

  /** The fields that use cagra_hnsw, one for each similarity function. */
  private static final Map<String, VectorSimilarityFunction> CAGRA_FIELDS =
      Map.of(
          "vector_field1", VectorSimilarityFunction.COSINE,
          "vector_euclidean", VectorSimilarityFunction.EUCLIDEAN,
          "vector_dot_product", VectorSimilarityFunction.DOT_PRODUCT,
          "vector_max_inner_product", VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT);

  private static final String HNSW_FIELD = "vector_field2";

  @BeforeClass
  public static void beforeClass() throws Exception {
    Path tmpSolrHome = createTempDir();
    Path tmpConfDir = FilterPath.unwrap(tmpSolrHome.resolve(CONF_DIR));
    Path testHomeConfDir = TEST_HOME().resolve(CONF_DIR);
    Files.createDirectories(tmpConfDir);
    PathUtils.copyFileToDirectory(testHomeConfDir.resolve(SOLRCONFIG_XML), tmpConfDir);
    PathUtils.copyFileToDirectory(testHomeConfDir.resolve(SCHEMA_XML), tmpConfDir);

    initCore(SOLRCONFIG_XML, SCHEMA_XML, tmpSolrHome);
  }

  @After
  public void clearCore() {
    clearIndex();
    assertU(commit());
  }

  @Test
  public void testRetrievalOnlyCagraFieldUsesFlatFormat() {
    assertTrue(h.getCore().getCodec() instanceof CuVSCodec);
    var formats = (PerFieldKnnVectorsFormat) h.getCore().getCodec().knnVectorsFormat();
    assertEquals(
        new Solr101FlatVectorFormat().getName(),
        formats.getKnnVectorsFormatForField("vector_raw_only").getName());
  }

  @Test
  public void testParams() {
    Map<String, String> args = new HashMap<>();
    args.put("vectorDimension", "8");
    args.put("knnAlgorithm", "cagra_hnsw");
    args.put("similarityFunction", "dot_product");
    args.put("cuvsWriterThreads", "3");
    args.put("cuvsHnswLayers", "2");
    args.put("cuvsHnswM", "12");
    args.put("cuvsHnswEfConstruction", "70");
    // Larger than 2 * cuvsHnswM, which old schemas may have: accepted, but not used
    args.put("cuvsGraphDegree", "64");
    DenseVectorField type = new DenseVectorField();
    try (LogListener warnings =
        LogListener.warn(DenseVectorField.class).substring("'cuvsGraphDegree'")) {
      type.init(h.getCore().getLatestSchema(), args);
      assertEquals(1, warnings.getCount());
      warnings.clearQueue();
    }

    AcceleratedHNSWParams params = CuVSCodec.buildParams(type);
    assertEquals(AcceleratedHNSWParams.Strategy.HEURISTIC, params.getStrategy());
    assertEquals(3, params.getWriterThreads());
    assertEquals(2, params.getHnswLayers());
    assertEquals(12, params.getMaxConn());
    assertEquals(70, params.getBeamWidth());
    assertEquals(CuvsDistanceType.InnerProduct, params.getCuvsDistanceType());
  }

  @Test
  public void testDefaultGraphDegree() {
    DenseVectorField type = new DenseVectorField();
    type.init(
        h.getCore().getLatestSchema(),
        new HashMap<>(Map.of("vectorDimension", "8", "knnAlgorithm", "cagra_hnsw")));
    // Twice this is the graph degree: 64, the default of Solr 10.0
    assertEquals(32, CuVSCodec.buildParams(type).getMaxConn());
  }

  @Test
  public void testInvalidParams() {
    DenseVectorField type = new DenseVectorField();
    type.init(
        h.getCore().getLatestSchema(),
        new HashMap<>(
            Map.of("vectorDimension", "8", "knnAlgorithm", "cagra_hnsw", "cuvsHnswM", "0")));
    SolrException e = expectThrows(SolrException.class, () -> CuVSCodec.buildParams(type));
    assertTrue(e.getMessage(), e.getMessage().contains("maxConn"));
  }

  @Test
  public void testByteVectorsAreRejected() {
    DenseVectorField type = new DenseVectorField();
    type.init(
        h.getCore().getLatestSchema(),
        new HashMap<>(
            Map.of(
                "vectorDimension", "8", "knnAlgorithm", "cagra_hnsw", "vectorEncoding", "BYTE")));
    SolrException e = expectThrows(SolrException.class, () -> CuVSCodec.buildParams(type));
    assertTrue(e.getMessage(), e.getMessage().contains("supports only vectorEncoding FLOAT32"));
  }

  @Test
  public void testIndexAndSearch() throws IOException {
    SolrCore solrCore = h.getCore();
    assertTrue(solrCore.getCodec() instanceof CuVSCodec);

    int commitAt = random().nextInt(DATASET_SIZE);
    for (int i = 0; i < DATASET_SIZE; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField(ID_FIELD, String.valueOf(i));
      for (String field : CAGRA_FIELDS.keySet()) {
        doc.addField(field, toList(randomUnitVector()));
      }
      doc.addField(HNSW_FIELD, toList(randomUnitVector()));
      assertU(adoc(doc));
      if (i == commitAt) {
        assertU(commit());
      }
    }
    assertU(commit());

    boolean gpu = ThreadLocalCuVSResourcesProvider.isSupported();
    solrCore.withSearcher(
        searcher -> {
          for (var field : CAGRA_FIELDS.entrySet()) {
            assertRecall(searcher, field.getKey(), field.getValue());
          }
          assertRecall(searcher, HNSW_FIELD, VectorSimilarityFunction.COSINE);
          DirectoryReader reader = searcher.getIndexReader();
          assertGraphsBuiltOn(gpu, reader.directory());
          return null;
        });
  }

  @Test
  public void testMergeOnGpu() throws IOException {
    assumeTrue("Needs a GPU", ThreadLocalCuVSResourcesProvider.isSupported());
    doTestMerge(true);
  }

  /**
   * An index can move to a node without a GPU, where the GPU-built graphs are merged on the CPU.
   */
  @Test
  public void testMergeGpuSegmentsOnCpu() throws IOException {
    assumeTrue("Needs a GPU", ThreadLocalCuVSResourcesProvider.isSupported());
    doTestMerge(false);
  }

  private void doTestMerge(boolean mergeOnGpu) throws IOException {
    try (Directory dir = newDirectory()) {
      IndexWriterConfig config =
          new IndexWriterConfig()
              .setCodec(h.getCore().getCodec())
              .setMergePolicy(NoMergePolicy.INSTANCE);
      try (IndexWriter writer = new IndexWriter(dir, config)) {
        for (int i = 0; i < DATASET_SIZE; i++) {
          Document doc = new Document();
          for (var field : CAGRA_FIELDS.entrySet()) {
            doc.add(new KnnFloatVectorField(field.getKey(), randomUnitVector(), field.getValue()));
          }
          writer.addDocument(doc);
          // Uneven segments, the first one smaller than the graph degree
          if (i == 9 || i == 200 || i == 600) {
            writer.flush();
          }
        }
      }
      assertGraphsBuiltOn(true, dir);

      // The merge runs in this thread, so that this thread's resources decide where
      Codec codec = h.getCore().getCodec();
      try {
        config =
            new IndexWriterConfig()
                .setCodec(mergeOnGpu ? codec : withoutGpu(codec))
                .setMergePolicy(new TieredMergePolicy())
                .setMergeScheduler(new SerialMergeScheduler());
        try (IndexWriter writer = new IndexWriter(dir, config)) {
          writer.forceMerge(1);
        }
      } finally {
        // Makes the next use in this thread create new resources
        ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
      }

      assertGraphsBuiltOn(mergeOnGpu, dir);
      TestUtil.checkIndex(dir);
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        assertEquals(1, reader.leaves().size());
        IndexSearcher searcher = new IndexSearcher(reader);
        for (var field : CAGRA_FIELDS.entrySet()) {
          assertRecall(searcher, field.getKey(), field.getValue());
        }
      }
    }
  }

  /** Makes the codec find no GPU, for each field, when it creates a segment writer. */
  private static Codec withoutGpu(Codec codec) {
    var formats = (PerFieldKnnVectorsFormat) codec.knnVectorsFormat();
    var formatsWithoutGpu =
        new PerFieldKnnVectorsFormat() {
          @Override
          public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
            ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
            ThreadLocalCuVSResourcesProvider.setCuVSResourcesInstance(null);
            return formats.getKnnVectorsFormatForField(field);
          }
        };
    return new FilterCodec(codec.getName(), codec) {
      @Override
      public KnnVectorsFormat knnVectorsFormat() {
        return formatsWithoutGpu;
      }
    };
  }

  /**
   * The thread that adds a document must not keep a native cuVS handle, because nothing releases it
   * when another thread flushes the segment.
   */
  @Test
  public void testAddingDocumentReleasesHandle() throws IOException {
    assertAddingDocumentReleasesHandle(() -> {});
  }

  @Test
  public void testFailedReleaseDoesNotFailIndexing() throws IOException {
    assertAddingDocumentReleasesHandle(
        () -> {
          throw new IllegalStateException("Expected by the test");
        });
  }

  /** Adds a document without building a graph, so that a fake handle is enough. */
  private static void assertAddingDocumentReleasesHandle(Runnable onClose) throws IOException {
    AtomicInteger closed = new AtomicInteger();
    CuVSResources handle =
        new FakeHandle(
            () -> {
              closed.incrementAndGet();
              onClose.run();
            });
    ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
    ThreadLocalCuVSResourcesProvider.setCuVSResourcesInstance(handle);
    try (Directory dir = newDirectory()) {
      IndexWriter writer =
          new IndexWriter(dir, new IndexWriterConfig().setCodec(h.getCore().getCodec()));
      try {
        Document doc = new Document();
        doc.add(
            new KnnFloatVectorField(
                "vector_euclidean", randomUnitVector(), VectorSimilarityFunction.EUCLIDEAN));
        writer.addDocument(doc);
        assertTrue(writer.isOpen());
        // Before the rollback, which releases the handle of this thread too
        assertEquals(1, closed.get());
        assertNotSame(handle, ThreadLocalCuVSResourcesProvider.getCuVSResourcesInstance());
      } finally {
        writer.rollback();
      }
    } finally {
      ThreadLocalCuVSResourcesProvider.setCuVSResourcesInstance(null);
      ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
    }
  }

  private record FakeHandle(Runnable onClose) implements CuVSResources {
    @Override
    public ScopedAccess access() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int deviceId() {
      return 0;
    }

    @Override
    public void close() {
      onClose.run();
    }

    @Override
    public Path tempDirectory() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setWorkspacePool(long initialSizeBytes) {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * Asserts which writer wrote the cagra_hnsw graphs: they record different versions, because the
   * GPU writer does not use the neighbor encoding of Lucene's current version.
   */
  private static void assertGraphsBuiltOn(boolean gpu, Directory dir) throws IOException {
    int graphs = 0;
    for (SegmentCommitInfo info : SegmentInfos.readLatestCommit(dir)) {
      boolean compound = info.info.getUseCompoundFile();
      Directory files =
          compound ? info.info.getCodec().compoundFormat().getCompoundReader(dir, info.info) : dir;
      try {
        for (String file : files.listAll()) {
          if (!file.startsWith(info.info.name + "_Lucene99AcceleratedHNSWVectorsFormat")
              || !file.endsWith(".vem")) {
            continue;
          }
          String suffix =
              IndexFileNames.stripExtension(IndexFileNames.stripSegmentName(file)).substring(1);
          try (IndexInput in = files.openInput(file, IOContext.READONCE)) {
            int version =
                CodecUtil.checkIndexHeader(
                    in,
                    "Lucene99HnswVectorsFormatMeta",
                    Lucene99HnswVectorsFormat.VERSION_START,
                    Lucene99HnswVectorsFormat.VERSION_CURRENT,
                    info.info.getId(),
                    suffix);
            assertEquals(file, gpu, version == Lucene99HnswVectorsFormat.VERSION_START);
          }
          graphs++;
        }
      } finally {
        if (compound) {
          files.close();
        }
      }
    }
    assertTrue("No cagra_hnsw graphs found", graphs > 0);
  }

  /** Compares approximate search with exact search over the indexed vectors. */
  private static void assertRecall(
      IndexSearcher searcher, String field, VectorSimilarityFunction similarity)
      throws IOException {
    int hits = 0;
    for (int i = 0; i < NUM_QUERIES; i++) {
      float[] query = randomUnitVector();
      Set<Integer> expected = exactSearch(searcher.getIndexReader(), field, similarity, query);
      ScoreDoc[] actual =
          searcher.search(new KnnFloatVectorQuery(field, query, CANDIDATES), TOPK).scoreDocs;
      assertEquals(TOPK, actual.length);
      for (ScoreDoc doc : actual) {
        if (expected.contains(doc.doc)) {
          hits++;
        }
      }
    }
    double recall = (double) hits / (NUM_QUERIES * TOPK);
    assertTrue("Recall of " + field + " is only " + recall, recall >= MIN_RECALL);
  }

  private static Set<Integer> exactSearch(
      IndexReader reader, String field, VectorSimilarityFunction similarity, float[] query)
      throws IOException {
    List<ScoreDoc> all = new ArrayList<>();
    for (LeafReaderContext leaf : reader.leaves()) {
      FloatVectorValues values = leaf.reader().getFloatVectorValues(field);
      KnnVectorValues.DocIndexIterator it = values.iterator();
      for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
        float score = similarity.compare(query, values.vectorValue(it.index()));
        all.add(new ScoreDoc(leaf.docBase + doc, score));
      }
    }
    assertEquals(DATASET_SIZE, all.size());
    all.sort((a, b) -> Float.compare(b.score, a.score));
    Set<Integer> top = new HashSet<>();
    for (ScoreDoc doc : all.subList(0, TOPK)) {
      top.add(doc.doc);
    }
    return top;
  }

  /** Unit length, as the dot_product similarity requires. */
  private static float[] randomUnitVector() {
    float[] vector = new float[DATASET_DIMENSION];
    for (int i = 0; i < vector.length; i++) {
      vector[i] = (float) random().nextGaussian();
    }
    return VectorUtil.l2normalize(vector);
  }

  private static List<Float> toList(float[] vector) {
    List<Float> list = new ArrayList<>();
    for (float value : vector) {
      list.add(value);
    }
    return list;
  }
}
