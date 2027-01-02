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
package org.apache.solr.search.join.auxindexjoin;

import static org.apache.lucene.search.ScoreMode.COMPLETE_NO_SCORES;
import static org.apache.lucene.search.ScoreMode.TOP_SCORES;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;
import java.io.Closeable;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopScoreDocCollector;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.JoinUtil;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.jspecify.annotations.NonNull;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Joins a children index to a parents index with {@link JoinUtil}. Children reference parents via a
 * single valued {@link SortedSetDocValuesField} {@code parent_id_FK} pointing to the parents'
 * single valued {@code parent_id} (M:1).
 */
public class TestAuxIndexJoin extends SolrTestCase {

  private static final String ID = "id";
  private static final String PARENT_ID = "parent_id";
  private static final String PARENT_ID_FK = "parent_id_FK";
  private static final String COLOR = "color";

  private static final String[] COLORS = {"red", "green", "blue"};
  private static final int CHILDREN_PER_PARENT = 5;

  private static ExecutorService executor;

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @BeforeClass
  public static void beforeClass() {
    executor =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            random().nextInt(1, 3),
            new SolrNamedThreadFactory(MethodHandles.lookup().lookupClass().getSimpleName()));
  }

  @AfterClass
  public static void afterClass() throws InterruptedException {
    executor.shutdown();
    assertTrue(
        "suite-wide executor did not shut down in time",
        executor.awaitTermination(60, TimeUnit.SECONDS));
  }

  /** Shared per-test auxiliary join index: pair columns are built lazily by the first search. */
  private AuxIndexManager joinIndex;

  private Directory joinDir;

  @Override
  public void setUp() throws Exception {
    super.setUp();
    joinDir = newDirectory();
    // none of these affect join correctness, only internal segment layout, refresh latency, and
    // dead-pair reap timing -- randomized to exercise all combinations
    AuxIndexJoinConfig config =
        new AuxIndexJoinConfig()
            .setSingleFieldPerSegment(random().nextBoolean())
            .setBlockingRefresh(random().nextBoolean())
            .setUseFromSideThreads(random().nextBoolean())
            .setSweepSamplingInterval(TestUtil.nextInt(random(), -1, 2), TimeUnit.MINUTES)
            // 0 commits every batch, 30s leaves them flushed but uncommitted for the whole
            // run -- correctness must not be able to tell the two apart
            .setCommitIntervalMs(random().nextBoolean() ? 0 : TimeUnit.SECONDS.toMillis(30));
    joinIndex = new AuxIndexManager(joinDir, config);
  }

  @Override
  public void tearDown() throws Exception {
    IOUtils.close(joinIndex, joinDir);
    super.tearDown();
  }

  /** Two indices: parents and their children, segmented by intermediate commits. */
  private static class ParentChildIndices implements Closeable {
    final Directory parentsDir = newDirectory();
    final Directory childrenDir = newDirectory();
    final RandomIndexWriter parentsWriter;
    final RandomIndexWriter childrenWriter;
    // childId -> parentId, insertion order
    final Map<String, String> parentIdByChildId = new TreeMap<>();
    final Map<String, String> colorByParentId = new TreeMap<>();

    ParentChildIndices() throws IOException {
      // NoMergePolicy keeps the segments created by the intermediate commits below
      parentsWriter =
          new RandomIndexWriter(
              random(),
              parentsDir,
              newIndexWriterConfig(new MockAnalyzer(random()))
                  .setMergePolicy(NoMergePolicy.INSTANCE));
      childrenWriter =
          new RandomIndexWriter(
              random(),
              childrenDir,
              newIndexWriterConfig(new MockAnalyzer(random()))
                  .setMergePolicy(NoMergePolicy.INSTANCE));
      int numParents = atLeast(10);
      int childSeq = 0;
      for (int p = 0; p < numParents; p++) {
        String parentId = "parent" + p;
        String color = RandomPicks.randomFrom(random(), COLORS);
        colorByParentId.put(parentId, color);
        parentsWriter.addDocument(parentDoc(parentId, color));
        for (int c = 0; c < CHILDREN_PER_PARENT; c++) {
          String childId = "child" + childSeq++;
          parentIdByChildId.put(childId, parentId);
          childrenWriter.addDocument(childDoc(childId, parentId));
        }
        if (p % 3 == 2) {
          parentsWriter.commit();
          childrenWriter.commit();
        }
      }
    }

    List<String> childrenOf(String parentId) {
      List<String> children = new ArrayList<>();
      parentIdByChildId.forEach(
          (childId, pid) -> {
            if (pid.equals(parentId)) {
              children.add(childId);
            }
          });
      return children;
    }

    @Override
    public void close() throws IOException {
      IOUtils.close(parentsWriter, childrenWriter, parentsDir, childrenDir);
    }
  }

  private static Document parentDoc(String parentId, String color) {
    Document doc = new Document();
    doc.add(new StringField(PARENT_ID, parentId, Field.Store.YES));
    doc.add(new SortedSetDocValuesField(PARENT_ID, new BytesRef(parentId)));
    doc.add(new StringField(COLOR, color, Field.Store.YES));
    return doc;
  }

  private static Document childDoc(String childId, String parentId) {
    Document doc = new Document();
    doc.add(new StringField(ID, childId, Field.Store.YES));
    doc.add(new StringField(PARENT_ID_FK, parentId, Field.Store.YES));
    doc.add(new SortedSetDocValuesField(PARENT_ID_FK, new BytesRef(parentId)));
    return doc;
  }

  private static Query joinChildrenToParents(Query fromQuery, IndexSearcher childrenSearcher)
      throws IOException {
    // any score mode matches the same parents
    ScoreMode scoreMode = RandomPicks.randomFrom(random(), ScoreMode.values());
    return JoinUtil.createJoinQuery(
        PARENT_ID_FK, true, PARENT_ID, fromQuery, childrenSearcher, scoreMode);
  }

  private static Set<String> searchParentIds(IndexSearcher parentsSearcher, Query query)
      throws IOException {
    TopDocs topDocs = parentsSearcher.search(query, parentsSearcher.getIndexReader().maxDoc());
    Set<String> parentIds = new TreeSet<>();
    for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
      parentIds.add(parentsSearcher.storedFields().document(scoreDoc.doc).get(PARENT_ID));
    }
    return parentIds;
  }

  /**
   * Searches the same join through {@link JoinUtil} and through the auxiliary join index and
   * asserts both agree; {@code joinDecorator} wraps each join query the same way before searching.
   */
  private Set<String> searchParentIdsBothJoins(
      IndexSearcher parentsSearcher,
      Query fromQuery,
      IndexSearcher childrenSearcher,
      UnaryOperator<Query> joinDecorator)
      throws IOException {
    Query joinUtilQuery = joinChildrenToParents(fromQuery, childrenSearcher);
    Set<String> joinUtilParents =
        searchParentIds(parentsSearcher, joinDecorator.apply(joinUtilQuery));
    Query aiJoinQuery = createAiJoinQuery(joinIndex, fromQuery, childrenSearcher);
    assertEquals(
        "AuxIndexJoinQuery disagrees with JoinUtil",
        joinUtilParents,
        searchParentIds(parentsSearcher, joinDecorator.apply(aiJoinQuery)));
    return joinUtilParents;
  }

  private @NonNull Query createAiJoinQuery(
      AuxIndexManager joinIndexParam, Query fromQuery, IndexSearcher childrenSearcher) {
    return joinIndexParam.newJoinQuery(
        PARENT_ID_FK,
        fromQuery,
        random().nextBoolean() ? cachedSearcher(childrenSearcher) : childrenSearcher,
        PARENT_ID,
        rarely() ? null : executor);
  }

  private Set<String> searchParentIdsBothJoins(
      IndexSearcher parentsSearcher, Query fromQuery, IndexSearcher childrenSearcher)
      throws IOException {
    return searchParentIdsBothJoins(
        parentsSearcher, fromQuery, childrenSearcher, UnaryOperator.identity());
  }

  private static Query anyOfChildren(Set<String> childIds) {
    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    for (String childId : childIds) {
      builder.add(new TermQuery(new Term(ID, childId)), BooleanClause.Occur.SHOULD);
    }
    return builder.build();
  }

  private static Set<String> randomChildrenSubset(ParentChildIndices indices) {
    Set<String> selected = new TreeSet<>();
    for (String childId : indices.parentIdByChildId.keySet()) {
      if (random().nextBoolean()) {
        selected.add(childId);
      }
    }
    if (selected.isEmpty()) {
      selected.add(RandomPicks.randomFrom(random(), indices.parentIdByChildId.keySet()));
    }
    return selected;
  }

  private static Set<String> expectedParents(ParentChildIndices indices, Set<String> childIds) {
    Set<String> expected = new TreeSet<>();
    for (String childId : childIds) {
      expected.add(indices.parentIdByChildId.get(childId));
    }
    return expected;
  }

  public void testAIJoinRandomChildrenSubset() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      try (IndexReader childrenReader = indices.childrenWriter.getReader();
          IndexReader parentsReader = indices.parentsWriter.getReader()) {
        assertTrue("children index should be segmented", childrenReader.leaves().size() > 1);
        assertTrue("parents index should be segmented", parentsReader.leaves().size() > 1);

        Set<String> selectedChildren = randomChildrenSubset(indices);
        // the first search builds the missing pair columns into the join index on demand
        assertEquals(
            expectedParents(indices, selectedChildren),
            searchParentIdsBothJoins(
                newSearcher(parentsReader),
                anyOfChildren(selectedChildren),
                newSearcher(childrenReader)));
      }

      // grow both sides and reopen: the next search finds the old pair columns persisted and
      // lazily builds only the pairs involving the new segments
      String newParentId = "parentNew";
      String newParentColor = RandomPicks.randomFrom(random(), COLORS);
      indices.colorByParentId.put(newParentId, newParentColor);
      indices.parentsWriter.addDocument(parentDoc(newParentId, newParentColor));
      String newChildId = "childNew";
      String oldChildId = RandomPicks.randomFrom(random(), indices.parentIdByChildId.keySet());
      indices.parentIdByChildId.put(newChildId, newParentId);
      indices.childrenWriter.addDocument(childDoc(newChildId, newParentId));
      indices.parentsWriter.commit();
      indices.childrenWriter.commit();
      try (IndexReader childrenReader = indices.childrenWriter.getReader();
          IndexReader parentsReader = indices.parentsWriter.getReader()) {
        assertEquals(
            Set.of(newParentId),
            searchParentIdsBothJoins(
                newSearcher(parentsReader),
                new TermQuery(new Term(ID, newChildId)),
                newSearcher(childrenReader)));

        // one query spanning old and new children joins to their old and new parents
        assertEquals(
            Set.of(indices.parentIdByChildId.get(oldChildId), newParentId),
            searchParentIdsBothJoins(
                newSearcher(parentsReader),
                anyOfChildren(new TreeSet<>(List.of(oldChildId, newChildId))),
                newSearcher(childrenReader)));
      }
    }
  }

  /**
   * A from-side segment whose join field holds a single distinct value (one parent referenced by
   * every child) must still answer lookups for to-side terms absent from it. The per-segment term
   * dictionary then has {@code getValueCount() == 1}, which used to seed the lookup hash at size 1
   * -- a table {@code add()} fills to 100%, so probing for the orphan parent's term never found an
   * empty slot and spun forever.
   */
  public void testFromSegmentWithSingleDistinctValue() throws Exception {
    try (Directory childrenDir = newDirectory();
        Directory parentsDir = newDirectory()) {
      // a plain IndexWriter (not RandomIndexWriter) keeps all children in one in-RAM segment until
      // close, so the from-segment's term dictionary has exactly one distinct value
      try (IndexWriter childrenWriter =
          new IndexWriter(
              childrenDir,
              newIndexWriterConfig(new MockAnalyzer(random()))
                  .setMergePolicy(NoMergePolicy.INSTANCE))) {
        for (int c = 0; c < 5; c++) {
          childrenWriter.addDocument(childDoc("child" + c, "onlyParent"));
        }
      }
      try (IndexWriter parentsWriter =
          new IndexWriter(
              parentsDir,
              newIndexWriterConfig(new MockAnalyzer(random()))
                  .setMergePolicy(NoMergePolicy.INSTANCE))) {
        // one parent referenced by every child, plus an orphan parent whose term is absent from the
        // children's single-value term dictionary -- the lookup that used to hang
        parentsWriter.addDocument(parentDoc("onlyParent", "red"));
        parentsWriter.addDocument(parentDoc("orphanParent", "blue"));
      }
      try (IndexReader childrenReader = DirectoryReader.open(childrenDir);
          IndexReader parentsReader = DirectoryReader.open(parentsDir)) {
        assertEquals(
            Set.of("onlyParent"),
            searchParentIdsBothJoins(
                newSearcher(parentsReader),
                anyOfChildren(new TreeSet<>(List.of("child0", "child1"))),
                newSearcher(childrenReader)));
      }
    }
  }

  public void testUpdateChildParentIdFK() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      // repeated re-pointing exercises the sidecar join index's update path many times over,
      // not just a single one-off update
      for (int iter = 0; iter < atLeast(5); iter++) {
        String childId = RandomPicks.randomFrom(random(), indices.parentIdByChildId.keySet());
        String oldParentId = indices.parentIdByChildId.get(childId);
        String newParentId;
        do {
          newParentId = RandomPicks.randomFrom(random(), indices.colorByParentId.keySet());
        } while (newParentId.equals(oldParentId));

        // SortedSetDocValues can't be updated in place, so replace the whole child document
        indices.childrenWriter.updateDocument(
            new Term(ID, childId), childDoc(childId, newParentId));
        indices.parentIdByChildId.put(childId, newParentId);

        try (IndexReader childrenReader = indices.childrenWriter.getReader();
            IndexReader parentsReader = indices.parentsWriter.getReader()) {
          IndexSearcher childrenSearcher = newSearcher(childrenReader);
          IndexSearcher parentsSearcher = newSearcher(parentsReader);

          assertEquals(
              Set.of(newParentId),
              searchParentIdsBothJoins(
                  parentsSearcher, new TermQuery(new Term(ID, childId)), childrenSearcher));

          // the old parent is reachable only while it still has other children pointing at it
          Set<String> expectedOldParent =
              indices.childrenOf(oldParentId).isEmpty() ? Set.of() : Set.of(oldParentId);
          assertEquals(
              expectedOldParent,
              searchParentIdsBothJoins(
                  parentsSearcher,
                  new TermQuery(new Term(PARENT_ID_FK, oldParentId)),
                  childrenSearcher));
        }
      }
    }
  }

  public void testUpdateParentId() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      // repeated renaming exercises the sidecar join index's update path many times over, not
      // just a single one-off rename
      for (int iter = 0; iter < atLeast(5); iter++) {
        String parentId = RandomPicks.randomFrom(random(), indices.colorByParentId.keySet());
        String renamedParentId = parentId + "-renamed" + iter;
        String color = indices.colorByParentId.remove(parentId);
        indices.parentsWriter.updateDocument(
            new Term(PARENT_ID, parentId), parentDoc(renamedParentId, color));
        indices.colorByParentId.put(renamedParentId, color);

        try (IndexReader childrenReader = indices.childrenWriter.getReader();
            IndexReader parentsReader = indices.parentsWriter.getReader()) {
          // children still point at the old id, so they join to nothing
          assertEquals(
              Set.of(),
              searchParentIdsBothJoins(
                  newSearcher(parentsReader),
                  new TermQuery(new Term(PARENT_ID_FK, parentId)),
                  newSearcher(childrenReader)));
        }

        // re-point one child at the renamed parent and the join works again, if any of this
        // parent's children haven't already been re-pointed elsewhere by an earlier iteration
        List<String> children = indices.childrenOf(parentId);
        if (children.isEmpty()) {
          continue;
        }
        String childId = RandomPicks.randomFrom(random(), children);
        indices.childrenWriter.updateDocument(
            new Term(ID, childId), childDoc(childId, renamedParentId));
        indices.parentIdByChildId.put(childId, renamedParentId);

        try (IndexReader childrenReader = indices.childrenWriter.getReader();
            IndexReader parentsReader = indices.parentsWriter.getReader()) {
          assertEquals(
              Set.of(renamedParentId),
              searchParentIdsBothJoins(
                  newSearcher(parentsReader),
                  new TermQuery(new Term(ID, childId)),
                  newSearcher(childrenReader)));
        }
      }
    }
  }

  public void testAIJoinWithParentTermFilter() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      try (IndexReader childrenReader = indices.childrenWriter.getReader();
          IndexReader parentsReader = indices.parentsWriter.getReader();
          Directory joinDir = newDirectory();
          AuxIndexManager joinIndex = new AuxIndexManager(joinDir)) {
        Set<String> selectedChildren = randomChildrenSubset(indices);
        String color = RandomPicks.randomFrom(random(), COLORS);

        Query aiJoinQuery =
            createAiJoinQuery(
                joinIndex, anyOfChildren(selectedChildren), newSearcher(childrenReader));

        Query filteredJoin =
            new BooleanQuery.Builder()
                .add(aiJoinQuery, BooleanClause.Occur.MUST)
                .add(new TermQuery(new Term(COLOR, color)), BooleanClause.Occur.FILTER)
                .build();

        Set<String> expected = new TreeSet<>();
        for (String parentId : expectedParents(indices, selectedChildren)) {
          if (color.equals(indices.colorByParentId.get(parentId))) {
            expected.add(parentId);
          }
        }
        assertEquals(expected, searchParentIds(newSearcher(parentsReader), filteredJoin));
      }
    }
  }

  public void testConvergenceInvalidatesApproximationRun() throws Exception {
    try (Directory parentsDir = newDirectory();
        Directory childrenDir = newDirectory();
        IndexWriter parentsWriter =
            new IndexWriter(
                parentsDir,
                newIndexWriterConfig(new MockAnalyzer(random())).setMaxBufferedDocs(10));
        IndexWriter childrenWriter =
            new IndexWriter(
                childrenDir,
                newIndexWriterConfig(new MockAnalyzer(random())).setMaxBufferedDocs(10))) {
      for (int i = 0; i < 6; i++) {
        parentsWriter.addDocument(parentDoc("parent" + i, "red"));
        if (i == 0 || i == 3 || i == 5) {
          childrenWriter.addDocument(childDoc("child" + i, "parent" + i));
        }
      }
      try (IndexReader parentsReader = DirectoryReader.open(parentsWriter);
          IndexReader childrenReader = DirectoryReader.open(childrenWriter)) {
        IndexSearcher parentsSearcher = new IndexSearcher(parentsReader);
        Query join =
            joinIndex.newJoinQuery(
                PARENT_ID_FK,
                new MatchAllDocsQuery(),
                new IndexSearcher(childrenReader),
                PARENT_ID,
                null);
        Weight weight =
            parentsSearcher.createWeight(parentsSearcher.rewrite(join), COMPLETE_NO_SCORES, 1f);
        ScorerSupplier supplier = weight.scorerSupplier(parentsReader.leaves().get(0));
        assertNotNull(supplier);
        Scorer scorer = supplier.get(1);
        TwoPhaseIterator twoPhase = scorer.twoPhaseIterator();
        assertNotNull(twoPhase);
        DocIdSetIterator approximation = twoPhase.approximation();

        assertEquals(0, approximation.nextDoc());
        assertEquals(6, approximation.docIDRunEnd());
        assertTrue(twoPhase.matches());
        assertEquals(1, approximation.nextDoc());
        assertFalse(twoPhase.matches());
        assertEquals(3, approximation.nextDoc());
        assertEquals(4, approximation.docIDRunEnd());
        assertTrue(twoPhase.matches());
        assertEquals(5, approximation.nextDoc());
        assertTrue(twoPhase.matches());
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, approximation.nextDoc());
      }
    }
  }

  public void testStandaloneJoinStopsConfirmingWhenScoresAreNotCompetitive() throws Exception {
    try (Directory parentsDir = newDirectory();
        Directory childrenDir = newDirectory();
        IndexWriter parentsWriter =
            new IndexWriter(
                parentsDir,
                newIndexWriterConfig(new MockAnalyzer(random())).setMaxBufferedDocs(100));
        IndexWriter childrenWriter =
            new IndexWriter(
                childrenDir,
                newIndexWriterConfig(new MockAnalyzer(random())).setMaxBufferedDocs(100))) {
      for (int i = 0; i < 32; i++) {
        parentsWriter.addDocument(parentDoc("parent" + i, "red"));
        childrenWriter.addDocument(childDoc("child" + i, "parent" + i));
      }
      try (IndexReader parentsReader = DirectoryReader.open(parentsWriter);
          IndexReader childrenReader = DirectoryReader.open(childrenWriter)) {
        assertEquals(1, parentsReader.leaves().size());
        assertEquals(1, childrenReader.leaves().size());
        IndexSearcher parentsSearcher = new IndexSearcher(parentsReader);
        Query join =
            joinIndex.newJoinQuery(
                PARENT_ID_FK,
                new MatchAllDocsQuery(),
                new IndexSearcher(childrenReader),
                PARENT_ID,
                null);
        Weight weight = parentsSearcher.createWeight(parentsSearcher.rewrite(join), TOP_SCORES, 1f);

        JoinIndexScorerSupplier supplier =
            (JoinIndexScorerSupplier) weight.scorerSupplier(parentsReader.leaves().get(0));
        assertNotNull(supplier);
        Scorer scorer = supplier.get(Long.MAX_VALUE);
        assertNotNull(scorer.twoPhaseIterator());
        assertEquals(0, supplier.fromDocsWalked);
        assertEquals(0, scorer.iterator().nextDoc());
        assertEquals(1, supplier.fromDocsWalked);
        scorer.setMinCompetitiveScore(Math.nextUp(scorer.score()));
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, scorer.iterator().nextDoc());
        assertEquals(1, supplier.fromDocsWalked);

        TopScoreDocCollector collector = new TopScoreDocCollectorManager(1, 1).newCollector();
        JoinIndexScorerSupplier bulkSupplier =
            (JoinIndexScorerSupplier) weight.scorerSupplier(parentsReader.leaves().get(0));
        assertNotNull(bulkSupplier);
        bulkSupplier.setTopLevelScoringClause();
        bulkSupplier
            .bulkScorer()
            .score(
                collector.getLeafCollector(parentsReader.leaves().get(0)),
                parentsReader.leaves().get(0).reader().getLiveDocs(),
                0,
                DocIdSetIterator.NO_MORE_DOCS);
        TopDocs topDocs = collector.topDocs();
        assertEquals(1, topDocs.scoreDocs.length);
        assertEquals(0, topDocs.scoreDocs[0].doc);
        assertEquals(2, topDocs.totalHits.value());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, topDocs.totalHits.relation());
        assertTrue("confirmation continued past the second hit", bulkSupplier.fromDocsWalked <= 3);
      }
    }
  }

  public void testMaxScoresAgreeWithJoinUtil() throws Exception {
    try (Directory parentsDir = newDirectory();
        Directory childrenDir = newDirectory();
        IndexWriter parentsWriter =
            new IndexWriter(parentsDir, newIndexWriterConfig(new MockAnalyzer(random())));
        IndexWriter childrenWriter =
            new IndexWriter(childrenDir, newIndexWriterConfig(new MockAnalyzer(random())))) {
      int parents = TestUtil.nextInt(random(), 10, 50);
      for (int i = 0; i < parents; i++) {
        parentsWriter.addDocument(parentDoc("parent" + i, "red"));
        if (rarely()) {
          parentsWriter.commit();
        }
      }
      BooleanQuery.Builder fromQuery = new BooleanQuery.Builder();
      int children = TestUtil.nextInt(random(), 20, 200);
      for (int i = 0; i < children; i++) {
        childrenWriter.addDocument(childDoc("child" + i, "parent" + random().nextInt(parents + 3)));
        if (random().nextInt(20) == 0) {
          childrenWriter.commit();
        }
        if (random().nextBoolean()) {
          fromQuery.add(
              new BoostQuery(
                  new ConstantScoreQuery(new TermQuery(new Term(ID, "child" + i))),
                  TestUtil.nextInt(random(), 1, 20)),
              BooleanClause.Occur.SHOULD);
        }
      }
      try (IndexReader parentsReader = DirectoryReader.open(parentsWriter);
          IndexReader childrenReader = DirectoryReader.open(childrenWriter)) {
        IndexSearcher parentsSearcher = new IndexSearcher(parentsReader);
        IndexSearcher childrenSearcher = new IndexSearcher(childrenReader);
        Query expected =
            JoinUtil.createJoinQuery(
                PARENT_ID_FK, true, PARENT_ID, fromQuery.build(), childrenSearcher, ScoreMode.Max);
        Query actual = newMaxJoin(fromQuery.build(), childrenSearcher);

        assertEquals(
            scoresByDoc(parentsSearcher.search(expected, parents)),
            scoresByDoc(parentsSearcher.search(actual, parents)));

        // pruning must not change the top hits
        int topN = TestUtil.nextInt(random(), 1, 5);
        TopDocs expectedTop = parentsSearcher.search(expected, topN);
        TopDocs actualTop =
            parentsSearcher.search(actual, new TopScoreDocCollectorManager(topN, 1));
        assertEquals(scoresByDoc(expectedTop), scoresByDoc(actualTop));
      }
    }
  }

  public void testMaxScoreBackpropagatesMinCompetitiveScoreToChildScorer() throws Exception {
    try (Directory parentsDir = newDirectory();
        Directory childrenDir = newDirectory();
        IndexWriter parentsWriter =
            new IndexWriter(
                parentsDir,
                newIndexWriterConfig(new MockAnalyzer(random()))
                    .setMaxBufferedDocs(100)
                    .setMergePolicy(NoMergePolicy.INSTANCE));
        IndexWriter childrenWriter =
            new IndexWriter(
                childrenDir,
                newIndexWriterConfig(new MockAnalyzer(random()))
                    .setMaxBufferedDocs(100)
                    .setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int i = 0; i < 48; i++) {
        parentsWriter.addDocument(parentDoc("parent" + i, "red"));
        childrenWriter.addDocument(childDoc("child" + i, "parent" + i));
        if (i % 16 == 15) {
          childrenWriter.commit(); // three from segments, each covering its own parents
        }
      }
      float[] childScores = new float[48];
      Arrays.fill(childScores, 1f);
      Arrays.fill(childScores, 0, 16, 10f);
      childScores[40] = 20f; // the only competitive child of the third segment
      try (IndexReader parentsReader = DirectoryReader.open(parentsWriter);
          IndexReader childrenReader = DirectoryReader.open(childrenWriter)) {
        assertEquals(1, parentsReader.leaves().size());
        assertEquals(3, childrenReader.leaves().size());
        ScoreByDocQuery fromQuery = new ScoreByDocQuery(childScores);
        Query join = newMaxJoin(fromQuery, new IndexSearcher(childrenReader));
        IndexSearcher parentsSearcher = new IndexSearcher(parentsReader);

        TopDocs topDocs = parentsSearcher.search(join, new TopScoreDocCollectorManager(1, 1));

        assertEquals(40, topDocs.scoreDocs[0].doc);
        assertEquals(20f, topDocs.scoreDocs[0].score, 0f);
        assertTrue("min score never reached the child scorer", fromQuery.maxMinScore > 10f);
        // the second segment is dropped by its max score, the third one yields a single child
        assertEquals(16 + 1, fromQuery.scored);
      }
    }
  }

  private Query newMaxJoin(Query fromQuery, IndexSearcher childrenSearcher) {
    return joinIndex.newJoinQuery(
        PARENT_ID_FK, fromQuery, childrenSearcher, PARENT_ID, null, ScoreMode.Max);
  }

  private static Map<Integer, Float> scoresByDoc(TopDocs topDocs) {
    Map<Integer, Float> scores = new TreeMap<>();
    for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
      scores.put(scoreDoc.doc, scoreDoc.score);
    }
    return scores;
  }

  /** Scores docs from an array, skipping those below the min competitive score. */
  private static final class ScoreByDocQuery extends Query {
    private final float[] scores;
    float maxMinScore;
    int scored;

    ScoreByDocQuery(float[] scores) {
      this.scores = scores;
    }

    @Override
    public Weight createWeight(
        IndexSearcher searcher, org.apache.lucene.search.ScoreMode scoreMode, float boost) {
      return new ConstantScoreWeight(this, boost) {
        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) {
          int maxDoc = context.reader().maxDoc();
          Scorer scorer =
              new Scorer() {
                private int doc = -1;
                private float minScore;

                private float score(int target) {
                  return scores[context.docBase + target];
                }

                private final DocIdSetIterator iterator =
                    new DocIdSetIterator() {
                      @Override
                      public int docID() {
                        return doc;
                      }

                      @Override
                      public int nextDoc() {
                        return advance(doc + 1);
                      }

                      @Override
                      public int advance(int target) {
                        while (target < maxDoc && score(target) < minScore) {
                          target++;
                        }
                        return doc = target < maxDoc ? target : NO_MORE_DOCS;
                      }

                      @Override
                      public long cost() {
                        return maxDoc;
                      }
                    };

                @Override
                public int docID() {
                  return doc;
                }

                @Override
                public DocIdSetIterator iterator() {
                  return iterator;
                }

                @Override
                public float score() {
                  if (scoreMode.needsScores()) {
                    scored++;
                  }
                  return score(doc);
                }

                @Override
                public float getMaxScore(int upTo) {
                  float max = 0;
                  for (int i = 0; i < maxDoc; i++) {
                    max = Math.max(max, score(i));
                  }
                  return max;
                }

                @Override
                public void setMinCompetitiveScore(float min) {
                  minScore = min;
                  maxMinScore = Math.max(maxMinScore, min);
                }
              };
          return new Weight.DefaultScorerSupplier(scorer);
        }

        @Override
        public boolean isCacheable(LeafReaderContext context) {
          return false;
        }
      };
    }

    @Override
    public String toString(String field) {
      return "ScoreByDocQuery";
    }

    @Override
    public void visit(QueryVisitor visitor) {
      visitor.visitLeaf(this);
    }

    @Override
    public boolean equals(Object other) {
      return this == other;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }
  }

  /**
   * Not a correctness test but a tracing scenario for the repeated-ForeignKeyColumn-load issue;
   * asserts nothing, read the {@code AIJOIN} log lines instead.
   *
   * <p>The FILTER clause is added <b>before</b> the join clause and filters on {@code
   * parent_id=parent0}, a term present in only the first parents segment. Per to-leaf, {@code
   * BooleanWeight.scorerSupplier} asks the clauses in order and bails out with {@code null} on the
   * first required clause that has no matches -- so for every to-segment except the first one the
   * join's scorerSupplier is never invoked, no {@code JoinIndexScorerSupplier} is created, and the
   * pairs (every from-segment x that to-segment) are never written to the sidecar.
   *
   * <p>Expected log shape: pass 1 loads all FK columns and builds only the first to-segment's
   * pairs; passes 2..3 show {@code evt=weight} with the same {@code pairsMissing} again, {@code
   * evt=fkload} repeating for every from-segment, and no {@code evt=build} -- the profiler-visible
   * waste. The unfiltered pass then visits every to-segment and writes the remaining pairs, after
   * which the final filtered pass runs with {@code pairsMissing=0} and no {@code evt=fkload}.
   */
  @Ignore
  public void testTraceFkReloadForSkippedToSegments() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      try (IndexReader childrenReader = indices.childrenWriter.getReader();
          IndexReader parentsReader = indices.parentsWriter.getReader()) {
        IndexSearcher parentsSearcher = newSearcher(parentsReader);
        Query aiJoinQuery =
            createAiJoinQuery(
                joinIndex,
                anyOfChildren(randomChildrenSubset(indices)),
                newSearcher(childrenReader));
        Query filteredJoin =
            new BooleanQuery.Builder()
                // FILTER first: a to-segment without the term short-circuits BooleanWeight
                // before the join clause's scorerSupplier is consulted
                .add(new TermQuery(new Term(PARENT_ID, "parent0")), BooleanClause.Occur.FILTER)
                .add(aiJoinQuery, BooleanClause.Occur.MUST)
                .build();
        for (int pass = 1; pass <= 3; pass++) {
          log.info(
              "AIJOIN-TRACE pass={} filtered join; beyond pass 1 expect repeated pairsMissing"
                  + " and evt=fkload with no evt=build",
              pass);
          searchParentIds(parentsSearcher, filteredJoin);
        }
        log.info(
            "AIJOIN-TRACE unfiltered join: every to-segment is visited, remaining pairs written");
        searchParentIds(parentsSearcher, aiJoinQuery);
        log.info("AIJOIN-TRACE final filtered pass: expect pairsMissing=0 and no evt=fkload");
        searchParentIds(parentsSearcher, filteredJoin);
      }
    }
  }

  public void testJoinWithParentTermFilter() throws Exception {
    try (ParentChildIndices indices = new ParentChildIndices()) {
      try (IndexReader childrenReader = indices.childrenWriter.getReader();
          IndexReader parentsReader = indices.parentsWriter.getReader()) {
        Set<String> selectedChildren = randomChildrenSubset(indices);
        String color = RandomPicks.randomFrom(random(), COLORS);

        Set<String> expected = new TreeSet<>();
        for (String parentId : expectedParents(indices, selectedChildren)) {
          if (color.equals(indices.colorByParentId.get(parentId))) {
            expected.add(parentId);
          }
        }
        assertEquals(
            expected,
            searchParentIdsBothJoins(
                newSearcher(parentsReader),
                anyOfChildren(selectedChildren),
                newSearcher(childrenReader),
                join ->
                    new BooleanQuery.Builder()
                        .add(join, BooleanClause.Occur.MUST)
                        .add(new TermQuery(new Term(COLOR, color)), BooleanClause.Occur.FILTER)
                        .build()));
      }
    }
  }

  // presumably keep it in AuxIndexManager
  private static IndexSearcher cachedSearcher(IndexSearcher fromSearcher) {
    IndexSearcher cachedFromSearcher =
        new IndexSearcher(
            fromSearcher.getIndexReader() // , executor // pointless
            );
    cachedFromSearcher.setQueryCache(
        new LRUQueryCache(
            fromSearcher.getLeafContexts().size() + 1,
            fromSearcher.getIndexReader().maxDoc() / 8 * 2));
    cachedFromSearcher.setQueryCachingPolicy(
        new QueryCachingPolicy() {
          @Override
          public boolean shouldCache(Query query) {
            return true;
          }

          @Override
          public void onUse(Query query) {}
        });
    return cachedFromSearcher;
  }
}
