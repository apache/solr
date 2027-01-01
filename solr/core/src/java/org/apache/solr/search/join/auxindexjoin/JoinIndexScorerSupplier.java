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

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.solr.search.join.auxindexjoin.AuxIndexManager.JoinSegmentReference;
import org.apache.solr.search.join.auxindexjoin.AuxIndexManager.SegmentsTuple;
import org.apache.solr.search.join.auxindexjoin.JoinIndexUtils.DocEdges;
import org.apache.solr.search.join.auxindexjoin.JoinIndexUtils.JoinColumnModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Joins all from-side segments to the single to-side segment.
 *
 * <h2>Instrumentation</h2>
 *
 * Emits TRACE lines prefixed {@code AUXIJOIN} in logfmt (space-separated {@code key=value}), one
 * {@code evt=} per line, so a run can be parsed without a logging-config change:
 *
 * <ul>
 *   <li>{@code evt=build} -- a join-index write happened; carries the wall time it cost. Emitted by
 *       {@code AuxIndexManager#writeJoinSegments}, the chokepoint both build paths share: {@code
 *       cause=eager-create-weight} for the bulk build {nolink AuxIndexManager#ensureJoinSegments}
 *       does at {@link AuxIndexJoinQuery#createWeight} time, and {@code cause=lazy-to-segment} for
 *       the per-context fallback below. In a steady run the eager path does all the work and the
 *       lazy one never fires, so a log with no {@code cause=lazy-to-segment} line is the expected
 *       shape.
 *   <li>{@code evt=ctx} -- this context finished setting up: how many (from, to) pairs contributed,
 *       how many the a-priori from-edge check dropped before any column was opened ({@code
 *       cellsEmpty} of them because the pair maps no from doc at all, the rest because the query's
 *       from matches miss the pair's from-range), and how loose the resulting approximation is.
 *       Emitted from {@link #get} when the lazy approximation is ready.
 *   <li>{@code evt=drain} -- one join column was read through during confirmation, and whether that
 *       read confirmed the doc under test (an early exit) or not. Carries the running {@code
 *       fromDocsWalked} total, so a context's last such line tells what it cost.
 *   <li>{@code evt=minScore} -- {@code score=max} only: the min competitive score was raised.
 *   <li>{@code evt=prune} -- {@code score=max} only: a column was dropped unread, since its child
 *       max score can't compete.
 *   <li>{@code evt=done} -- the context has nothing left to do: either every column has been
 *       dropped ({@code reason=converged}) or the approximation was consumed to its end ({@code
 *       reason=exhausted}). Carries the per-context totals.
 * </ul>
 *
 * Every line carries {@code ctx=}, the {@link #ctxId} of the context it belongs to ({@code -} on an
 * eager build, which precedes every context), so a parser can attribute drains exactly instead of
 * assuming one context per to-segment is alive at a time.
 *
 * <p>The counters are best-effort: they are plain fields on a context confined to one to-segment,
 * and so to one search thread, but nothing enforces that. Lucene doesn't tell a scorer it was
 * abandoned, so an early-terminated context emits no {@code evt=done} line -- absence of one is
 * itself the signal, and its last {@code evt=drain} holds the totals reached.
 *
 * @lucene.experimental
 */
class JoinIndexScorerSupplier extends ScorerSupplier {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * Per-JVM sequence behind {@link #ctxId}. Only has to distinguish contexts alive at the same
   * time, so wrapping after 2^63 is not a concern; base 36 just keeps the log lines short.
   */
  private static final AtomicLong CTX_SEQ = new AtomicLong();

  /**
   * Identifies this context in the log. Every {@code evt=ctx} / {@code evt=drain} / {@code
   * evt=done} line carries it, so drains can be attributed to their context exactly, rather than by
   * assuming only one context per to-segment is alive -- which only holds when a single query runs
   * at a time.
   */
  private final String ctxId = Long.toString(CTX_SEQ.incrementAndGet(), 36);

  final LeafReaderContext toContext;
  final Query fromQuery;
  final IndexSearcher fromSearcher;
  private final Map<Integer, Future<FromLeafJoinContext>> fromColumnFutures;
  private final ScoreMode scoreMode;
  private final float boost;
  // null unless from-side scores are passed through
  private final Weight fromScoreWeight;
  private IndexSearcher lastSeenJoinSearcher;
  final String fromField;
  final String toField;
  private final AuxIndexManager joinIndex;

  // TODO all of these might be final since they are set in the constructor
  private int firstToDoc = DocIdSetIterator.NO_MORE_DOCS;
  private int lastToDoc = -1;
  private long matchedToDocsCount = 0;
  private FixedBitSet falsePositiveToDocsBits = null;

  // ---- instrumentation, best effort; see the class javadoc for the emitted format ----
  /** nanos spent inside {@code AuxIndexManager#writeJoinSegments} on behalf of this context */
  private long joinIndexBuildNanos;

  /** pairs that had a from-side match before the a-priori from-edge check ran */
  private int joinLeafsCreated;

  /** pairs the a-priori from-edge check dropped, i.e. columns never opened at all */
  private int leafsDroppedApriori;

  /**
   * those of {@link #leafsDroppedApriori} whose pair maps no from doc to this to segment at all: a
   * property of the index layout, not of the query
   */
  private int leafsEmpty;

  /** calls to {@link LazyConfirmationIterator#matches()} */
  private int confirmCalls;

  /** those answered from the half-read union alone, with no column read */
  private int confirmFreeHits;

  /** columns read through during confirmation */
  private int leafsDrained;

  /**
   * columns dropped unread during confirmation, because the doc under test passed their to-range
   */
  private int leafsPassed;

  /** from-docs walked while draining, i.e. the column reads laziness is trying to avoid */
  long fromDocsWalked;

  /**
   * cells whose column was reaped from under this query and had to be rebuilt ({@link
   * LeafJoin#bind}). Steady-state zero: a non-zero count means the reaper is queueing pairs that
   * are still in use, and every one of them costs a column build on the query path.
   */
  private int rebindsAfterReap;

  /**
   * from-segments whose foreign-key column {@link #fromColumnsFor} had to read on the query path
   * because the weight skipped it. Steady-state zero, like {@link #rebindsAfterReap}, but also
   * counts pairs reaped before their cell was ever resolved, which that counter misses.
   */
  private int fkLateLoads;

  // how many cells handed their built model back for the column on disk, see adoptOnDiskColumn
  private int modelsReleasedToDisk;

  /** set once the {@code evt=done} line has been emitted, so it is emitted at most once */
  private boolean reported;

  /** ordered by from-cost descending */
  private final List<LeafJoin> leafJoins = new ArrayList<>();

  private final IndexReader toReader;

  private class LazyConfirmationIterator extends TwoPhaseIterator {
    private final BitSetIterator bitSetApproximation;
    FixedBitSet falseNegToDocsBits = null;
    int shift;

    private LazyConfirmationIterator(BitSetIterator approximation) {
      super(approximation);
      this.bitSetApproximation = approximation;
    }

    @Override
    public boolean matches() throws IOException {
      confirmCalls++;
      if (leafJoins.isEmpty()) {
        assert falsePositiveToDocsBits.get(approximation.docID());
        confirmFreeHits++;
        return true; /// aproximation is a refined true pos already
      }
      if (falseNegToDocsBits != null) {
        if (falseNegToDocsBits.get(approximation.docID() - shift)) {
          confirmFreeHits++;
          return true;
        } // otherwise we don't know if 0 is real false
      }

      final int doc = approximation.docID();
      List<LeafJoin> covering = coveringCells(doc);
      if (!covering.isEmpty() && drain(covering, doc)) {
        return true;
      }
      // every covering cell was drained without a hit, so the doc is a true negative; cells
      // starting above it may remain, and until they are gone the union is still half-read
      if (leafJoins.isEmpty()) {
        converge(doc);
        assert !falsePositiveToDocsBits.get(doc);
      }
      return false;
    }

    /**
     * Only cells whose to-range covers the doc can map it. One ending below it can't map it or any
     * later doc, since the approximation only moves forward, so it's dropped unread. One starting
     * above it stays for the docs to come.
     */
    List<LeafJoin> coveringCells(int doc) {
      List<LeafJoin> covering = new ArrayList<>(leafJoins.size());
      for (LeafJoin joinTask : new ArrayList<>(leafJoins)) {
        if (doc > joinTask.toDocEdges()[1]) {
          JoinIndexScorerSupplier.this.dropJoinLeaf(joinTask);
          leafsPassed++;
        } else if (doc >= joinTask.toDocEdges()[0]) {
          covering.add(joinTask);
        }
      }
      return covering;
    }

    /**
     * Reads the covering cells' columns, returning true as soon as {@link #drainCell} reports the
     * doc confirmed; cells it read through are dropped.
     */
    boolean drain(List<LeafJoin> covering, int doc) throws IOException {
      IndexSearcher freshSearcher = JoinIndexScorerSupplier.this.joinIndex.acquire();
      try {
        // the result matters here too: a cell whose column the reaper dropped is rebuilt by the
        // refresh, and until it is bound the cell still addresses the segment the column left
        TaskRefreshResult refreshed = refreshJoinTasksReferences(freshSearcher);
        for (Entry<LeafJoin, JoinColumnModel> entry : refreshed.justWritten) {
          entry.getKey().bind(entry.getValue());
        }
        assert Objects.equals(JoinIndexScorerSupplier.this.lastSeenJoinSearcher, freshSearcher);
        if (falseNegToDocsBits == null) {
          this.shift = doc;
          falseNegToDocsBits = new FixedBitSet(lastToDoc + 1 - shift);
        }
        for (LeafJoin joinTask : covering) {
          DrainOutcome outcome = drainCell(joinTask, doc);
          fromDocsWalked += joinTask.lastDrainWalked();
          if (outcome == DrainOutcome.CONFIRMED) {
            logDrain(joinTask, true, falseNegToDocsBits);
            return true;
          }
          JoinIndexScorerSupplier.this.dropJoinLeaf(joinTask);
          leafsDrained++;
          logDrain(joinTask, false, falseNegToDocsBits);
        }
      } catch (ExecutionException e) {
        throw new RuntimeException(e);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      } finally {
        JoinIndexScorerSupplier.this.joinIndex.release(freshSearcher);
      }
      return false;
    }

    DrainOutcome drainCell(LeafJoin joinTask, int doc) throws IOException {
      return joinTask.dumpMatchesInto(falseNegToDocsBits, shift, doc);
    }

    /**
     * Narrows the approximation to the drained union once no cell is left, so from here on every
     * answer -- true or false -- is a free lookup and there is nothing left to prune. Docs below
     * {@code doc} are behind the iterator and left as they are.
     */
    void converge(int doc) {
      if (falseNegToDocsBits == null) {
        // nothing was ever drained: every cell was passed unread, so nothing ahead can match
        falsePositiveToDocsBits.clear(doc, lastToDoc + 1);
      } else {
        falsePositiveToDocsBits.clear(shift, lastToDoc + 1);
        FixedBitSet.orRange(
            falseNegToDocsBits, 0, falsePositiveToDocsBits, shift, lastToDoc - shift + 1);
      }
      bitSetApproximation.setDocId(doc);
      logConfirmationDone("converged");
    }

    @Override
    public float matchCost() {
      return matchedToDocsCount;
    }
  }

  /**
   * {@link org.apache.lucene.search.join.ScoreMode#Max}: a to-doc scores as the best of the from
   * docs mapped to it, so there's no confirming on the first hit: every cell covering the doc is
   * read through, driven by that from-segment's child scorer. The min competitive score is handed
   * down to child scorers, letting them skip from docs which can't make a to-doc competitive, and
   * cells whose child max score is below it are dropped unread.
   */
  private final class MaxScoreIterator extends LazyConfirmationIterator {
    private float[] scores;
    private float minScore;

    private MaxScoreIterator(BitSetIterator approximation) {
      super(approximation);
    }

    @Override
    public boolean matches() throws IOException {
      confirmCalls++;
      final int doc = approximation.docID();
      if (!leafJoins.isEmpty()) {
        dropNonCompetitiveCells();
        List<LeafJoin> covering = coveringCells(doc);
        if (!covering.isEmpty()) {
          drain(covering, doc);
        }
        if (leafJoins.isEmpty()) {
          converge(doc);
        }
      }
      return falseNegToDocsBits != null
          && falseNegToDocsBits.get(doc - shift)
          && scores[doc - shift] >= minScore;
    }

    float score() {
      return scores[approximation.docID() - shift];
    }

    void setMinCompetitiveScore(float min) throws IOException {
      if (min > minScore && JoinIndexUtils.diagnosticsEnabled(log)) {
        JoinIndexUtils.logDiagnostic(
            log,
            "AUXIJOIN evt=minScore ctx={} toSeg={} minScore={} doc={} cellsLive={}"
                + " fromDocsWalked={}",
            ctxId,
            JoinIndexUtils.segmentName(toContext),
            min,
            approximation.docID(),
            leafJoins.size(),
            fromDocsWalked);
      }
      minScore = min;
      if (scoreMode == ScoreMode.TOP_SCORES) {
        for (LeafJoin cell : leafJoins) {
          if (cell.childScorer != null) {
            cell.childScorer.setMinCompetitiveScore(min);
          }
        }
      }
    }

    private void dropNonCompetitiveCells() throws IOException {
      if (minScore <= 0) {
        return;
      }
      for (LeafJoin cell : List.copyOf(leafJoins)) {
        float childMax = cell.childMaxScore(minScore);
        if (childMax < minScore) {
          dropJoinLeaf(cell);
          leafsPassed++;
          if (JoinIndexUtils.diagnosticsEnabled(log)) {
            JoinIndexUtils.logDiagnostic(
                log,
                "AUXIJOIN evt=prune ctx={} toSeg={} pair={} childMaxScore={} minScore={}"
                    + " cellsLeft={}",
                ctxId,
                JoinIndexUtils.segmentName(toContext),
                cell.pairFieldName,
                childMax,
                minScore,
                leafJoins.size());
          }
        }
      }
    }

    @Override
    DrainOutcome drainCell(LeafJoin joinTask, int doc) throws IOException {
      if (scores == null) {
        scores = new float[falseNegToDocsBits.length()];
      }
      joinTask.dumpScoresInto(falseNegToDocsBits, scores, shift, doc, minScore);
      return DrainOutcome.EXHAUSTED;
    }
  }

  private static final class MaxScorer extends Scorer {
    private final MaxScoreIterator twoPhase;
    private final DocIdSetIterator iterator;

    private MaxScorer(MaxScoreIterator twoPhase) {
      this.twoPhase = twoPhase;
      this.iterator = TwoPhaseIterator.asDocIdSetIterator(twoPhase);
    }

    @Override
    public int docID() {
      return iterator.docID();
    }

    @Override
    public DocIdSetIterator iterator() {
      return iterator;
    }

    @Override
    public TwoPhaseIterator twoPhaseIterator() {
      return twoPhase;
    }

    @Override
    public float score() {
      return twoPhase.score();
    }

    @Override
    public float getMaxScore(int upTo) {
      return Float.POSITIVE_INFINITY;
    }

    @Override
    public void setMinCompetitiveScore(float minScore) throws IOException {
      twoPhase.setMinCompetitiveScore(minScore);
    }
  }

  /**
   * Reports one column read. {@code confirmed=true} is the early exit the lazy variant exists for:
   * the doc under test was found before the remaining {@code cellsLeft} columns were touched.
   */
  private void logDrain(LeafJoin joinTask, boolean confirmed, FixedBitSet union) {
    if (!JoinIndexUtils.diagnosticsEnabled(log)) {
      return;
    }
    JoinIndexUtils.logDiagnostic(
        log,
        "AUXIJOIN evt=drain ctx={} toSeg={} pair={} confirmed={} walked={} colToCount={}"
            + " cellsLeft={} hCard={} confirmCalls={} fromDocsWalked={}",
        ctxId,
        JoinIndexUtils.segmentName(toContext),
        joinTask.pairFieldName,
        confirmed,
        joinTask.lastDrainWalked(),
        joinTask.toCount(),
        leafJoins.size(),
        union == null ? 0 : union.cardinality(),
        confirmCalls,
        fromDocsWalked);
  }

  /**
   * Represents a cell in the join matrix bounded to from and to segments. Resolved exactly once,
   * either from the join index ({@link #resolveFromReadingJoinIndex}: just the pair's {@link
   * DocEdges}, with real docvalues opened later, on demand, through {@link #joinSegmentRef} --
   * which keeps being refreshed as the join reader reopens -- or from the indexer ({@link
   * #resolveFromCalculatedModel}: the pair's edges plus an in-memory {@link JoinColumnModel} that
   * needs no further indirection to read.
   */
  /** How one {@link LeafJoin#dumpMatchesInto} call ended. */
  enum DrainOutcome {
    /** Found the doc under confirmation; the cell stays live and the next drain resumes there. */
    CONFIRMED,
    /** Nothing left in the cell's from-range or column, so it can be dropped. */
    EXHAUSTED
  }

  class LeafJoin implements DocEdges {
    final String pairFieldName;
    final DocIdSetIterator fromSegmentDocIdIter;
    final long fromMatchCount;
    JoinSegmentReference joinSegmentRef;
    final SegmentsTuple segmentsFromTo;
    private DocEdges edges;
    // set only when resolved from the indexer; null means real docvalues are opened through
    // joinSegmentRef instead
    private JoinColumnModel docMapping;
    private int lastDrainWalked;
    // instantiated only when scores are needed
    private Scorer childScorer;
    private float childMaxScore = Float.NaN;

    LeafJoin(
        String pairFieldName,
        SegmentsTuple segmentsFromTo,
        DocIdSetIterator fromSegmentDocIdIter,
        long fromMatchCount) {
      this.pairFieldName = pairFieldName;
      this.segmentsFromTo = segmentsFromTo;
      this.fromSegmentDocIdIter = fromSegmentDocIdIter;
      this.fromMatchCount = fromMatchCount;
      assert fromSegmentDocIdIter.docID() != DocIdSetIterator.NO_MORE_DOCS;
      assert fromSegmentDocIdIter.docID() >= 0;
    }

    /** Resolves this cell, once, to a join-index-persisted pair's edges. */
    void resolveFromReadingJoinIndex(DocEdges edges) {
      assert this.edges == null : "already resolved: " + this.edges;
      this.edges = edges;
    }

    /** Resolves this cell, once, to an in-memory doc mapping built on demand. */
    void resolveFromCalculatedModel(JoinColumnModel docMapping) {
      assert this.edges == null : "already resolved: " + this.edges;
      this.edges = docMapping.edges();
      this.docMapping = docMapping;
    }

    /**
     * Binds a freshly built model to this cell, whether it was never resolved or its on-disk column
     * was reaped from under a running query -- {@link #refreshJoinTasksReferences} rebuilds such a
     * pair rather than failing the query, and the result lands here.
     *
     * <p>Rebinding mid-query is safe because a cell's iteration state lives in {@link
     * #fromSegmentDocIdIter}, never in the column: {@link #toDocsByFromDocsDV()} is re-opened on
     * every {@link #dumpMatchesInto} call and read forward from the from-iterator's position, so
     * swapping what backs it between calls is invisible to the walk. A rebuilt column maps the same
     * from-docs to the same to-docs as the one it replaces -- pair field names pin both segments --
     * which the assertion below states.
     */
    void bind(JoinColumnModel model) {
      if (edges == null) {
        resolveFromCalculatedModel(model);
        return;
      }
      assert Arrays.equals(model.edges().fromDocEdges(), fromDocEdges())
              && Arrays.equals(model.edges().toDocEdges(), toDocEdges())
          : "rebuilt column "
              + pairFieldName
              + " disagrees with the edges this cell resolved with: "
              + Arrays.toString(model.edges().fromDocEdges())
              + "/"
              + Arrays.toString(model.edges().toDocEdges())
              + " vs "
              + Arrays.toString(fromDocEdges())
              + "/"
              + Arrays.toString(toDocEdges());
      this.docMapping = model; // toDocsByFromDocsDV() now bypasses the searcher entirely
      this.joinSegmentRef = null;
      rebindsAfterReap++;
    }

    /**
     * Points this cell at the column now on disk for its pair and lets go of the model that built
     * it, so reads go through {@link #joinSegmentRef} like every other cell's.
     *
     * <p>A model carries {@code int[fromSegmentMaxDoc]}: 20MB for a five-million-doc from-segment,
     * per cell, held for as long as the query runs. Eleven live cells in one query and three
     * queries in flight is how a 2GB heap ends up 74% humongous regions that a full GC cannot
     * reclaim -- which is what it did. The column on disk says the same thing (it was written from
     * this very model) and costs an mmap'd docvalues read instead, so the model is worth keeping
     * only until the sidecar has committed and refreshed past it. The edges stay as they were: the
     * on-disk ones were written from these.
     */
    void adoptOnDiskColumn(JoinSegmentReference onDisk) {
      assert edges != null : "adopting a column for an unresolved cell: " + this;
      assert onDisk.pairFieldName().equals(pairFieldName) : onDisk + " is not " + pairFieldName;
      this.joinSegmentRef = onDisk;
      this.docMapping = null;
    }

    boolean isResolved() {
      return edges != null;
    }

    SortedNumericDocValues toDocsByFromDocsDV() throws IOException {
      assert edges != null : "not resolved yet: " + this;
      if (docMapping != null) {
        // built on demand, so it's available directly, with no searcher involved
        return docMapping.toDocByFromDoc();
      }
      // resolved from the join index: joinSegmentRef locates the real, on-disk column
      LeafReaderContext joinContext =
          lastSeenJoinSearcher.getLeafContexts().get(joinSegmentRef.joinSegmentLeafOrd());
      assert JoinIndexUtils.segmentName(joinContext).equals(joinSegmentRef.joinSegmentName());
      return joinContext
          .reader()
          .getSortedNumericDocValues(
              JoinIndexUtils.TO_DOC_VAL_BY_FROM_DOCNUM + joinSegmentRef.pairFieldName());
    }

    /**
     * Walks this cell's from-docs from the current (prepositioned) one through its edges' last
     * from-doc, setting every to-doc they map to -- shifted by {@code shift} -- in {@code
     * matchedToDocs}, until {@code earlyExitDoc} is set or the cell has nothing left.
     *
     * <p>The from-docs and the column are intersected, and which side drives mirrors Lucene's
     * {@code ConjunctionDISI}: when the from-side matches are a {@link FixedBitSet} and the column
     * holds fewer values than there are from-matches, the column leads and each of its docs is
     * tested against the bitset; otherwise the two leapfrog. Probing the column at every from-match
     * instead costs one {@code advanceExact} per from-doc, wasted on those a sparse column has no
     * value for. {@code ConjunctionUtils} itself can't be used: it wants every iterator on the same
     * doc, while this cell's from-iterator resumes mid-stream across drains.
     *
     * @return {@link DrainOutcome#CONFIRMED} with the from-iterator left on the confirmed doc, so
     *     the next drain resumes there; or {@link DrainOutcome#EXHAUSTED}, after which the cell is
     *     never drained again. The work either cost is {@link #lastDrainWalked()}.
     */
    DrainOutcome dumpMatchesInto(FixedBitSet matchedToDocs, int shift, int earlyExitDoc)
        throws IOException {
      SortedNumericDocValues toDocsByFromDoc = toDocsByFromDocsDV();
      lastDrainWalked = 0;
      if (fromSegmentDocIdIter instanceof BitSetIterator fromBits && toCount() < fromMatchCount) {
        return columnLedDrain(fromBits, toDocsByFromDoc, matchedToDocs, shift, earlyExitDoc);
      }
      return leapfrogDrain(toDocsByFromDoc, matchedToDocs, shift, earlyExitDoc);
    }

    private Scorer childScorer(float minScore) throws IOException {
      if (childScorer == null) {
        ScorerSupplier supplier =
            fromScoreWeight.scorerSupplier(
                fromSearcher.getLeafContexts().get(segmentsFromTo.fromLeafOrd()));
        supplier.setTopLevelScoringClause();
        childScorer = supplier.get(Long.MAX_VALUE);
        if (minScore > 0 && scoreMode == ScoreMode.TOP_SCORES) {
          childScorer.setMinCompetitiveScore(minScore);
        }
      }
      return childScorer;
    }

    float childMaxScore(float minScore) throws IOException {
      if (Float.isNaN(childMaxScore)) {
        Scorer scorer = childScorer(minScore);
        scorer.advanceShallow(0);
        childMaxScore = scorer.getMaxScore(DocIdSetIterator.NO_MORE_DOCS);
      }
      return childMaxScore;
    }

    /**
     * Reads this cell through, driven by the child scorer, which is intersected with the cached
     * from matches and the column. Every mapped to-doc from {@code doc} on gets the max of its
     * from-docs' scores.
     */
    void dumpScoresInto(
        FixedBitSet matchedToDocs, float[] scores, int shift, int doc, float minScore)
        throws IOException {
      SortedNumericDocValues column = toDocsByFromDocsDV();
      lastDrainWalked = 0;
      Scorer scorer = childScorer(minScore);
      DocIdSetIterator childDocs = scorer.iterator();
      int lastFromDoc = fromDocEdges()[1];
      int fromDoc = childDocs.advance(fromSegmentDocIdIter.docID());
      while (fromDoc <= lastFromDoc && fromDoc != DocIdSetIterator.NO_MORE_DOCS) {
        int cached = fromSegmentDocIdIter.docID();
        if (cached < fromDoc) {
          cached = fromSegmentDocIdIter.advance(fromDoc);
        }
        if (cached > fromDoc) {
          fromDoc = childDocs.advance(cached);
          continue;
        }
        lastDrainWalked++;
        if (column.advanceExact(fromDoc)) {
          float score = scorer.score();
          for (int i = 0; i < column.docValueCount(); i++) {
            int toDoc = (int) column.nextValue();
            if (toDoc >= doc) {
              matchedToDocs.set(toDoc - shift);
              scores[toDoc - shift] = Math.max(scores[toDoc - shift], score);
            }
          }
        }
        fromDoc = childDocs.nextDoc();
      }
    }

    /**
     * How many entries of the driving side -- column values or from-docs -- the last {@link
     * #dumpMatchesInto} visited, i.e. the column-read work it cost.
     */
    int lastDrainWalked() {
      return lastDrainWalked;
    }

    /** The column leads; each of its from-docs is checked against the from-side bitset. */
    private DrainOutcome columnLedDrain(
        BitSetIterator fromIter,
        SortedNumericDocValues column,
        FixedBitSet matchedToDocs,
        int shift,
        int earlyExitDoc)
        throws IOException {
      BitSet fromBits = fromIter.getBitSet();
      int lastFromDoc = fromDocEdges()[1];
      for (int fromDoc = column.advance(fromIter.docID());
          fromDoc != DocIdSetIterator.NO_MORE_DOCS && fromDoc <= lastFromDoc;
          fromDoc = column.nextDoc()) {
        lastDrainWalked++;
        if (fromDoc < fromBits.length()
            && fromBits.get(fromDoc)
            && collectToDocs(column, matchedToDocs, shift, earlyExitDoc)) {
          if (fromDoc > fromIter.docID()) {
            fromIter.advance(fromDoc); // a set bit, so it lands exactly here
          }
          return DrainOutcome.CONFIRMED;
        }
      }
      return DrainOutcome.EXHAUSTED;
    }

    /** From-docs and column leapfrog, each advancing to the other's doc. */
    private DrainOutcome leapfrogDrain(
        SortedNumericDocValues column, FixedBitSet matchedToDocs, int shift, int earlyExitDoc)
        throws IOException {
      int lastFromDoc = fromDocEdges()[1];
      int columnDoc = -1;
      for (int fromDoc = fromSegmentDocIdIter.docID(); fromSegIterIsNotExausted(); ) {
        lastDrainWalked++;
        if (columnDoc < fromDoc) {
          columnDoc = column.advance(fromDoc);
        }
        if (columnDoc == DocIdSetIterator.NO_MORE_DOCS || columnDoc > lastFromDoc) {
          return DrainOutcome.EXHAUSTED;
        }
        if (columnDoc > fromDoc) {
          fromDoc = fromSegmentDocIdIter.advance(columnDoc);
          continue;
        }
        if (collectToDocs(column, matchedToDocs, shift, earlyExitDoc)) {
          return DrainOutcome.CONFIRMED;
        }
        fromDoc = fromSegmentDocIdIter.nextDoc();
      }
      return DrainOutcome.EXHAUSTED;
    }

    /**
     * Sets the to-docs the column maps its current from-doc to, and reports whether {@code
     * earlyExitDoc} -- the doc {@code matches()} was asked about -- was among them.
     */
    private boolean collectToDocs(
        SortedNumericDocValues column, FixedBitSet matchedToDocs, int shift, int earlyExitDoc)
        throws IOException {
      boolean confirmedCurrent = false;
      for (int i = 0; i < column.docValueCount(); i++) {
        int toDocMatch = (int) column.nextValue();
        assert toDocMatch <= toDocEdges()[1] && toDocMatch >= toDocEdges()[0]
            : "to doc " + toDocMatch + " above edges union max " + Arrays.toString(toDocEdges());
        // shift is wherever the approximation iterator first landed, which need not be
        // the global firstToDoc (e.g. under a boolean conjunction); a match below shift
        // is unreachable -- the iterator only moves forward -- so it's dropped rather
        // than written at a negative offset
        // Also. we don't need toDocs less than one we're confirming currently
        if (toDocMatch >= shift && toDocMatch >= earlyExitDoc) {
          matchedToDocs.set(toDocMatch - shift);
          if (toDocMatch == earlyExitDoc) {
            confirmedCurrent = true;
          }
        }
      }
      return confirmedCurrent;
    }

    private boolean fromSegIterIsNotExausted() {
      return fromSegmentDocIdIter.docID() != DocIdSetIterator.NO_MORE_DOCS
          && fromSegmentDocIdIter.docID() <= fromDocEdges()[1];
    }

    @Override
    public int[] fromDocEdges() {
      return edges.fromDocEdges();
    }

    @Override
    public int[] toDocEdges() {
      return edges.toDocEdges();
    }

    @Override
    public int toCount() {
      return edges.toCount();
    }
  }

  /** Appends {@code cell} to {@link #leafJoins} and registers it in both indices. */
  private LeafJoin addJoinLeaf(LeafJoin cell) {
    leafJoins.add(cell);
    return cell;
  }

  /**
   * Drops {@code cell} from {@link #leafJoins}. It's a little bit awkward. Every iteration join
   * task list is copied and then removed from original list via reference equality. Ideally,
   * iterators should be used for removals.
   */
  private void dropJoinLeaf(LeafJoin cell) {
    leafJoins.remove(cell);
  }

  record TaskRefreshResult(
      Set<Map.Entry<LeafJoin, LeafReaderContext>> joinSegments,
      Set<Map.Entry<LeafJoin, JoinColumnModel>> justWritten) {}

  /**
   * @param weightAgeJoinSegmentsReadOnly the join segments cached at {@link
   *     AuxIndexJoinQuery#createWeight} time DON'T MODIFY ME!!!
   * @param weightAgeJoinSearcher the join searcher cached at {@link AuxIndexJoinQuery#createWeight}
   *     time
   * @param scorerSupplierAgeJoinSearcher the join searcher used at {@link
   *     JoinIndexWeight#scorerSupplier} time
   * @param fromColumnFutures from side data by segment ord.
   */
  JoinIndexScorerSupplier(
      LeafReaderContext toContext,
      String fromField,
      Query fromQuery,
      IndexSearcher fromSearcher,
      String toField,
      IndexReader toReader,
      Map<String, JoinSegmentReference> weightAgeJoinSegmentsReadOnly,
      IndexSearcher weightAgeJoinSearcher,
      IndexSearcher scorerSupplierAgeJoinSearcher,
      AuxIndexManager joinIndex,
      Map<Integer, Future<FromLeafJoinContext>> fromColumnFutures,
      ScoreMode scoreMode,
      float boost,
      Weight fromScoreWeight)
      throws ExecutionException, InterruptedException, IOException {
    this.fromScoreWeight = fromScoreWeight;
    this.toContext = toContext;
    this.fromField = fromField;
    this.fromQuery = fromQuery;
    this.fromSearcher = fromSearcher;
    this.toField = toField;
    this.toReader = toReader;
    this.fromColumnFutures = fromColumnFutures;
    this.joinIndex = joinIndex;
    this.scoreMode = scoreMode;
    this.boost = boost;

    // 1. check from scorers
    List<LeafJoin> fromItersTasks = createLeafJoins();
    for (LeafJoin newJoinTask : fromItersTasks) {
      this.joinLeafsCreated++;
      this.addJoinLeaf(newJoinTask);
      // 2. set old segment references
      JoinSegmentReference oldReference =
          weightAgeJoinSegmentsReadOnly.get(newJoinTask.pairFieldName);
      if (oldReference != null) {
        newJoinTask.joinSegmentRef = oldReference;
      }
    }

    this.lastSeenJoinSearcher =
        weightAgeJoinSearcher; // set old searcher, it corresponds to weightAgeJoinSegmentsReadOnly
    TaskRefreshResult refreshedAndNew = refreshJoinTasksReferences(scorerSupplierAgeJoinSearcher);
    for (Entry<LeafJoin, LeafReaderContext> entry : refreshedAndNew.joinSegments) {
      LeafJoin task = entry.getKey();
      LeafReaderContext joinLeaf = entry.getValue(); // got it from searcher leafs by refOrd
      assert JoinIndexUtils.segmentName(joinLeaf).equals(task.joinSegmentRef.joinSegmentName());
      assert joinLeaf.ord == task.joinSegmentRef.joinSegmentLeafOrd();
      task.resolveFromReadingJoinIndex( // ok. this one may be ready for search.
          new JoinIndexUtils.Edges(
              JoinIndexUtils.loadEdges(
                  joinLeaf, JoinIndexUtils.FROM_EDGES_PREFIX + task.pairFieldName),
              // TODO it might not need to be loaded, if "from" edges fully cut of the column. Thus,
              // we won't read even "to" edges at all.
              JoinIndexUtils.loadEdges(
                  joinLeaf, JoinIndexUtils.TO_EDGES_PREFIX + task.pairFieldName),
              // TODO use it for ordering join segment iteration, desc
              JoinIndexUtils.loadEdges(
                  joinLeaf, JoinIndexUtils.TO_COUNT_PREFIX + task.pairFieldName)[0]));
    }
    for (Entry<LeafJoin, JoinColumnModel> entry : refreshedAndNew.justWritten) {
      LeafJoin task = entry.getKey();
      task.bind(entry.getValue());
    }
    // edges are  loaded
    for (LeafJoin task :
        List.copyOf(
            leafJoins)) { // hell. it might remove task from the list. that's sad. I have to copy
      // it.
      assert task.isResolved();
      // a little bit tricky. It assumes that column is join-index backed or just written and
      // array-backed,
      advanceAtMinFromEdge(task);
    }
    // bounds of the contributing pairs' to-doc ranges, which cost() needs before get(); every
    // possible match in this to segment falls into [firstToDoc, lastToDoc]
    for (LeafJoin task : leafJoins) {
      DocEdges docEdges = task;
      firstToDoc = Math.min(firstToDoc, docEdges.toDocEdges()[0]);
      lastToDoc = Math.max(lastToDoc, docEdges.toDocEdges()[1]);
      matchedToDocsCount += docEdges.toDocEdges()[1] - docEdges.toDocEdges()[0] + 1;
    }
  }

  /**
   * Builds the approximation -- the union of the surviving pairs' to-ranges -- and orders the cells
   * for {@link LazyConfirmationIterator}.
   */
  private void setUpLazyConfirmation() {
    falsePositiveToDocsBits = new FixedBitSet(toContext.reader().maxDoc());
    for (LeafJoin task : leafJoins) {
      falsePositiveToDocsBits.set(task.toDocEdges()[0], task.toDocEdges()[1] + 1);
    }
    // when confirming docs, we want to start from heaviest leafs first
    if (leafJoins.size() > 1) {
      leafJoins.sort(
          Comparator.<LeafJoin>comparingInt(
                  leafJoin ->
                      Math.toIntExact(
                          Math.min(
                              leafJoin
                                  .fromMatchCount, // use a min of both side as an estimate of join
                              // cardinality
                              leafJoin.edges.toCount())))
              .reversed());
    }
  }

  /**
   * Reports how this context was set up, once. {@code approxCard} is the real size of the
   * approximation (the union of the surviving pairs' to-ranges), while {@code approxSpanSum} adds
   * those ranges up with their overlaps counted twice; the two together say how much the
   * single-range-per-column approximation actually narrows the segment, which is what bounds every
   * saving the confirmation phase can make.
   */
  private void logContextSetUp(String mode) {
    if (!JoinIndexUtils.diagnosticsEnabled(log)) {
      return;
    }
    long colToCountSum = 0;
    for (LeafJoin cell : leafJoins) {
      colToCountSum += cell.toCount();
    }
    JoinIndexUtils.logDiagnostic(
        log,
        "AUXIJOIN evt=ctx ctx={} toSeg={} mode={} toMaxDoc={} cellsCreated={}"
            + " cellsDroppedApriori={} cellsEmpty={} cellsLive={} buildMs={} approxCard={} approxSpanSum={} approxFrom={} approxTo={}"
            + " colToCountSum={}",
        ctxId,
        JoinIndexUtils.segmentName(toContext),
        mode,
        toContext.reader().maxDoc(),
        joinLeafsCreated,
        leafsDroppedApriori,
        leafsEmpty,
        leafJoins.size(),
        joinIndexBuildNanos / 1_000_000L,
        falsePositiveToDocsBits == null ? 0 : falsePositiveToDocsBits.cardinality(),
        matchedToDocsCount,
        firstToDoc,
        lastToDoc,
        colToCountSum);
  }

  /**
   * Reports the confirmation totals for this context, once. Emitted when every column has been
   * drained -- i.e. the half-read union has converged and laziness has run out. A context that
   * never emits this line never had to converge, which is the case the lazy variant exists for.
   */
  private void logConfirmationDone(String reason) {
    if (reported || !JoinIndexUtils.diagnosticsEnabled(log)) {
      return;
    }
    reported = true;
    JoinIndexUtils.logDiagnostic(
        log,
        "AUXIJOIN evt=done ctx={} toSeg={} reason={} confirmCalls={} freeHits={} cellsDrained={}"
            + " cellsPassed={} cellsLive={} fromDocsWalked={} rebindsAfterReap={} fkLateLoads={} modelsReleased={}"
            + " buildMs={}",
        ctxId,
        JoinIndexUtils.segmentName(toContext),
        reason,
        confirmCalls,
        confirmFreeHits,
        leafsDrained,
        leafsPassed,
        leafJoins.size(),
        fromDocsWalked,
        rebindsAfterReap,
        fkLateLoads,
        modelsReleasedToDisk,
        joinIndexBuildNanos / 1_000_000L);
  }

  /**
   * The from-side columns to build {@code tasks}' pairs from, loading on demand any the weight left
   * out.
   *
   * <p>{@code AuxIndexJoinQuery#createWeight} loads the foreign-key column only for from-segments
   * whose pair was missing from the sidecar -- for a pair that already existed there is nothing to
   * build, so paying to read its from-side would be waste. A pair reaped from under a running query
   * turns that on its head: it existed at weight time and has to be rebuilt now, and {@code
   * JoinColumnIndexer#computeOwnedModels} needs a foreign-key column to rebuild it from. So read it
   * here, for those from-segments only.
   *
   * <p>Returns the weight's own map untouched in the common case, and otherwise a copy: the map is
   * shared with every other to-segment's supplier of the same weight, and they may be running
   * concurrently.
   */
  private Map<Integer, Future<FromLeafJoinContext>> fromColumnsFor(Collection<LeafJoin> tasks)
      throws IOException, ExecutionException, InterruptedException {
    Map<Integer, FromLeafJoinContext> loaded = null;
    for (LeafJoin task : tasks) {
      int fromOrd = task.segmentsFromTo.fromLeafOrd();
      if (loaded != null && loaded.containsKey(fromOrd)) {
        continue;
      }
      FromLeafJoinContext fromContext = fromColumnFutures.get(fromOrd).get();
      if (fromContext.fkColumn != null) {
        continue;
      }
      if (loaded == null) {
        loaded = new HashMap<>();
      }
      loaded.put(
          fromOrd,
          new FromLeafJoinContext(
              fromContext.matches,
              new ForeignKeyColumn(fromSearcher.getLeafContexts().get(fromOrd), fromField),
              fromOrd));
    }
    if (loaded == null) {
      return fromColumnFutures;
    }
    fkLateLoads += loaded.size();
    if (JoinIndexUtils.diagnosticsEnabled(log)) {
      JoinIndexUtils.logDiagnostic(
          log,
          "AUXIJOIN evt=fkLateLoad ctx={} toSeg={} fromOrds={}",
          ctxId,
          JoinIndexUtils.segmentName(toContext),
          loaded.keySet());
    }
    Map<Integer, Future<FromLeafJoinContext>> augmented = new HashMap<>(fromColumnFutures);
    loaded.forEach(
        (ord, context) -> augmented.put(ord, CompletableFuture.completedFuture(context)));
    return augmented;
  }

  private TaskRefreshResult refreshJoinTasksReferences(IndexSearcher newJoinIndexSearcher)
      throws IOException, ExecutionException, InterruptedException {
    Set<Map.Entry<LeafJoin, LeafReaderContext>> joinSegments = new LinkedHashSet<>();
    Set<Map.Entry<LeafJoin, JoinColumnModel>> justWritten = new LinkedHashSet<>();

    Set<LeafJoin> refreshReference = new LinkedHashSet<>();
    Set<LeafJoin> loadReference = new LinkedHashSet<>();
    Map<String, LeafJoin> needIndex = new LinkedHashMap<>();
    // cells still reading the model they were built from; this refresh is their chance to let it go
    Map<String, LeafJoin> modelBacked = new LinkedHashMap<>();
    Set<LeafJoin> resolveTarget =
        (Objects.equals(newJoinIndexSearcher, this.lastSeenJoinSearcher))
            ? loadReference
            : refreshReference;
    for (LeafJoin task : leafJoins) {
      if (task.joinSegmentRef != null) {
        resolveTarget.add(task);
      } else if (!task.isResolved()) {
        needIndex.put(task.pairFieldName, task);
      } else {
        modelBacked.put(task.pairFieldName, task);
      }
    }
    // from here on every reference has to address newJoinIndexSearcher: it is the searcher this
    // supplier reads its columns from (see LeafJoin#toDocsByFromDocsDV, which resolves a reference
    // against lastSeenJoinSearcher by leaf ord), so passes 2 and 3 below must look segments up in
    // it and not in the one the weight happened to see. They used to scan the older searcher,
    // which went unnoticed while the sidecar only ever appended segments and dropped whole dead
    // ones; a doc-aligned compaction (AuxIndexJoinMergePolicy) reshuffles leaf ords under a live
    // query, and then a reference resolved in the old searcher addresses a different segment here.
    this.lastSeenJoinSearcher = newJoinIndexSearcher;
    // pass 0: hand back the models. A cell built during this query reads the model it was built
    // from until the sidecar has committed and refreshed past the batch -- which is exactly what
    // this searcher, acquired after that write, proves. Adopting the column releases an
    // int[fromSegmentMaxDoc] per cell, mid-query rather than at the end of it, and from here on
    // the cell is an ordinary reference-backed one that passes 1 to 3 keep pointing at the right
    // segment. A column not found is one the reaper dropped between the write and now, or one the
    // sidecar has not refreshed past because blockingRefresh is off: the model stays as it is, and
    // the next refresh tries again.
    int modelsReleased = 0;
    if (!modelBacked.isEmpty()) {
      for (Map.Entry<String, JoinSegmentReference> onDisk :
          JoinIndexUtils.extractExistingJoinColumns(newJoinIndexSearcher, modelBacked::containsKey)
              .entrySet()) {
        modelBacked.get(onDisk.getKey()).adoptOnDiskColumn(onDisk.getValue());
        modelsReleased++;
      }
      this.modelsReleasedToDisk += modelsReleased;
    }
    // refresh old refs, pass 1: same searcher, just get a segment by ord and check
    // the segment name
    List<LeafReaderContext> newLeaves = newJoinIndexSearcher.getLeafContexts();
    for (Iterator<LeafJoin> iter = refreshReference.iterator(); iter.hasNext(); ) {
      LeafJoin task = iter.next();
      // check segment name by ord, if true, resolve it right here, remove from here
      LeafReaderContext byOrd =
          task.joinSegmentRef.joinSegmentLeafOrd() < newLeaves.size()
              ? newLeaves.get(task.joinSegmentRef.joinSegmentLeafOrd())
              : null;
      if (byOrd != null
          && JoinIndexUtils.segmentName(byOrd).equals(task.joinSegmentRef.joinSegmentName())) {
        joinSegments.add(new SimpleEntry<>(task, byOrd));
        iter.remove();
      }
    }
    // pass 2: searcher have changed, need to lookup segments by name in the new one
    if (!refreshReference.isEmpty()) {
      Map<String, LeafJoin> byOldJoinSegName = new HashMap<>();
      for (LeafJoin task : refreshReference) {
        byOldJoinSegName.put(task.joinSegmentRef.joinSegmentName(), task);
      }
      for (LeafReaderContext joinLeaf : newLeaves) {
        String segName = JoinIndexUtils.segmentName(joinLeaf);
        LeafJoin task = byOldJoinSegName.get(segName);
        if (task != null) {
          task.joinSegmentRef =
              new JoinSegmentReference(task.joinSegmentRef.pairFieldName(), segName, joinLeaf.ord);
          joinSegments.add(new SimpleEntry<>(task, joinLeaf));
          refreshReference.remove(task);
        }
      }
    }
    // pass 3: search by field name
    if (!refreshReference.isEmpty()) {
      Map<String, LeafJoin> byPairFieldName = new HashMap<>();
      for (LeafJoin task : refreshReference) {
        byPairFieldName.put(task.joinSegmentRef.pairFieldName(), task);
      }
      // loop join segments search for fields
      Map<String, JoinSegmentReference> joinSegmentsByPairFieldName =
          JoinIndexUtils.extractExistingJoinColumns(
              lastSeenJoinSearcher, byPairFieldName::containsKey);
      // if found move to load set
      for (LeafJoin task : byPairFieldName.values()) {
        JoinSegmentReference found = joinSegmentsByPairFieldName.get(task.pairFieldName);
        if (found != null) {
          task.joinSegmentRef = found;
          loadReference.add(task);
          refreshReference.remove(task);
        }
      }
    }
    // pass 4: the column is gone from the sidecar entirely -- the reaper dropped it while this
    // query was running (AuxIndexJoinMergePolicy queues a pair the moment a sample stops needing
    // it, which can race a query that still does). Rebuild it rather than failing the query: the
    // pair name pins both segments, so what comes back maps exactly what was lost. Reads through an
    // already-acquired searcher never land here -- that reader pins its files -- only a refresh
    // onto a newer searcher does.
    for (LeafJoin task : refreshReference) {
      needIndex.put(task.pairFieldName, task);
    }
    refreshReference.clear();
    // load edges for regulars, repeat pass 1, for those who was found at pass 3
    for (LeafJoin cell : loadReference) {
      // String pairFieldName = cell.pairFieldName;
      LeafReaderContext joinLeafSeg =
          lastSeenJoinSearcher.getLeafContexts().get(cell.joinSegmentRef.joinSegmentLeafOrd());
      assert JoinIndexUtils.segmentName(joinLeafSeg).equals(cell.joinSegmentRef.joinSegmentName());
      joinSegments.add(new SimpleEntry<>(cell, joinLeafSeg));
    }
    // index unlucky ones
    if (!needIndex.isEmpty()) {

      Map<String, SegmentsTuple> missingPairs = new HashMap<>();
      for (LeafJoin cell : needIndex.values()) {
        missingPairs.put(cell.pairFieldName, cell.segmentsFromTo);
      }
      long buildStartNanos = System.nanoTime();
      Map<String, JoinColumnModel> written =
          this.joinIndex.buildAndPersistJoinColumns(
              Collections.unmodifiableMap(missingPairs),
              this.fromSearcher.getIndexReader(),
              this.toReader,
              this.toField,
              this.ctxId,
              // the searcher these pairs were last seen absent in: null refs trace back to the
              // weight-age extract, and pass 3 above rescanned newJoinIndexSearcher for them,
              // which lastSeenJoinSearcher now is -- the freshest absence this supplier observed
              this.lastSeenJoinSearcher,
              fromColumnsFor(needIndex.values()));
      this.joinIndexBuildNanos += System.nanoTime() - buildStartNanos;
      assert written.keySet().containsAll(missingPairs.keySet());
      assert missingPairs.keySet().containsAll(written.keySet());
      for (Map.Entry<String, JoinColumnModel> entry : written.entrySet()) { // TODO optimize
        LeafJoin cell = needIndex.get(entry.getKey());
        justWritten.add(new SimpleEntry<>(cell, entry.getValue()));
      }
    }
    assert Objects.equals(this.lastSeenJoinSearcher, newJoinIndexSearcher);
    return new TaskRefreshResult(joinSegments, justWritten);
  }

  /**
   * Positions {@code cell}'s from-iterator behind {@code docEdges}'s first from-doc, or drops
   * {@code cell} via {@link #dropJoinLeaf} when the iterator can no longer reach any doc the pair
   * maps -- either because the pair maps nothing ({-1, -1} sentinel), the iterator already moved
   * past the pair's last from-doc, or it exhausts before reaching the pair's first one (the
   * iterator only moves forward, so none of these are recoverable). Returns whether the cell
   * survives.
   */
  private boolean advanceAtMinFromEdge(LeafJoin cell) throws IOException {
    int[] fromDocEdges = cell.fromDocEdges();
    int minFromDoc = fromDocEdges[0];
    int maxFromDoc = fromDocEdges[1];
    DocIdSetIterator fromSegemtIter = cell.fromSegmentDocIdIter;
    if (minFromDoc < 0) {
      // {-1, -1} sentinel: this pair maps no from doc to any to doc at all
      leafsDroppedApriori++;
      leafsEmpty++;
      dropJoinLeaf(cell);
      return false;
    }
    if (maxFromDoc >= 0
        && maxFromDoc != DocIdSetIterator.NO_MORE_DOCS
        && fromSegemtIter.docID() > maxFromDoc) {
      // from iter is already past the last from doc this pair maps, so it cannot contribute
      leafsDroppedApriori++;
      dropJoinLeaf(cell); // no more matches in this join segment, so the pair cannot contribute
      return false;
    }
    if (minFromDoc >= 0
        && maxFromDoc != DocIdSetIterator.NO_MORE_DOCS
        && fromSegemtIter.docID() < minFromDoc) {
      int firstMatch = fromSegemtIter.advance(minFromDoc);
      if (firstMatch == DocIdSetIterator.NO_MORE_DOCS || firstMatch > maxFromDoc) {
        /// wow from iter exhausted, no match in this join segment, so the pair cannot contribute
        // thus we need to return them from request `
        leafsDroppedApriori++;
        dropJoinLeaf(cell); // no more matches in this join segment, so the pair cannot contribute
        return false;
      } // else from iter is advanced behind the first from match , good
    }
    return true;
  }

  /**
   * every to segment call for prepositioned from seg iters populates a {@link LeafJoin} per
   * contributing from segment, its iterator PREPOSITIONED to the first matching doc
   *
   * @return tasks are orfered by descending from-side match count, so the first task is the one
   *     with the most matches
   */
  private List<LeafJoin> createLeafJoins()
      throws ExecutionException, InterruptedException, IOException {
    List<LeafJoin> tasks = new ArrayList<>();
    for (Future<FromLeafJoinContext> fromContextFuture : this.fromColumnFutures.values()) {
      // block on them in the given order, expecting to park on the longest first, and then read
      // shorter with no locks
      FromLeafJoinContext matchAndCount = fromContextFuture.get();
      if (matchAndCount == null) { // no hits for this from-side leaf.
        continue;
      }
      LeafReaderContext fromContext = this.fromSearcher.getLeafContexts().get(matchAndCount.ord);
      DocIdSetIterator matchedFromDocs;
      if (matchAndCount.matches != null
          && (matchedFromDocs = matchAndCount.matches.iterator()) != null
          && matchedFromDocs.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
        // name every contributing (from, to) pair column; pair field names are unique across pairs
        String pairFieldName =
            JoinIndexUtils.pairFieldName(fromContext, this.fromField, toContext, this.toField);
        tasks.add(
            new LeafJoin(
                pairFieldName,
                new SegmentsTuple(fromContext.ord, toContext.ord),
                matchedFromDocs,
                matchAndCount.matches.count()));
      }
    }
    return tasks;
  }

  /** True if this context has any candidate docs at all; used by {@code JoinIndexWeight}. */
  boolean isEmpty() {
    return leafJoins.isEmpty();
  }

  @Override
  public Scorer get(long leadCost) throws IOException {
    assert !isEmpty();
    setUpLazyConfirmation();
    logContextSetUp("lazy");
    BitSetIterator approximation =
        JoinIndexUtils.diagnosticsEnabled(log)
            ? new BitSetIterator(falsePositiveToDocsBits, matchedToDocsCount) {
              @Override
              public int nextDoc() {
                return reportExhaustion(super.nextDoc());
              }

              @Override
              public int advance(int target) {
                return reportExhaustion(super.advance(target));
              }
            }
            : new BitSetIterator(falsePositiveToDocsBits, matchedToDocsCount);

    if (fromScoreWeight != null) {
      return new MaxScorer(new MaxScoreIterator(approximation));
    }
    TwoPhaseIterator twoPhase = new LazyConfirmationIterator(approximation);
    return new ConstantScoreScorer(boost, scoreMode, twoPhase);
  }

  private int reportExhaustion(int doc) {
    if (doc == DocIdSetIterator.NO_MORE_DOCS) {
      logConfirmationDone("exhausted");
    }
    return doc;
  }

  @Override
  public long cost() {
    return (long) lastToDoc - firstToDoc + 1;
  }
}
