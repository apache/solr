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
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.FieldInfosFormat;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FilterCodecReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ParallelCompositeReader;
import org.apache.lucene.index.ParallelLeafReader;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitDocIdSet;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.CollectionUtil;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.RoaringDocIdSet;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.packed.PackedInts;
import org.apache.lucene.util.packed.PackedLongValues;
import org.apache.lucene.util.packed.PagedMutable;
import org.slf4j.Logger;
import org.slf4j.event.Level;

/**
 * Column-building and addressing helpers for the auxiliary join index managed by {@link
 * AuxIndexManager}: for every (from-segment, to-segment) pair it produces a SORTED_NUMERIC column
 * named {@link #pairFieldName}, whose doc number is the from-side doc id and whose values are the
 * to-side doc ids having a {@code toField} term equal to any of the from doc's {@code fromField}
 * terms, plus two companion edges columns persisting the pair's {min, max} from-doc and to-doc
 * bounds.
 *
 * @lucene.experimental
 */
final class JoinIndexUtils {

  /** Suffix of the always-written column persisting a pair's {min, max} from-doc edges. */
  static final String FROM_EDGES_PREFIX = "fromDoc_edges_"; // TODO reduce to the singe letter

  /** Suffix of the always-written column persisting a pair's {min, max} to-doc edges. */
  static final String TO_EDGES_PREFIX = "toDoc_edges_";

  /** main join columns for join index to_doc_num[from_docnum] */
  static final String TO_DOC_VAL_BY_FROM_DOCNUM = "join_toDoc_";

  static final String TO_COUNT_PREFIX = "num_toDoc_";

  /**
   * Every field one pair occupies in a sidecar segment -- the inverse of {@link #pairFieldNames},
   * which recovers pair names from field names. Reaping a pair means hiding exactly these; keep the
   * two in step if a fifth column is ever added.
   */
  static Set<String> columnFieldNames(String pairFieldName) {
    return Set.of(
        TO_DOC_VAL_BY_FROM_DOCNUM + pairFieldName,
        FROM_EDGES_PREFIX + pairFieldName,
        TO_EDGES_PREFIX + pairFieldName,
        TO_COUNT_PREFIX + pairFieldName);
  }

  /**
   * Commit user-data key under which the {@code SolrVersion} that wrote the index is recorded, so a
   * future major version can detect and discard an incompatible aux join index.
   */
  static final String AUX_INDEX_VERSION = "AuxJoinIndexVersion";

  /**
   * Commit user-data key and value identifying what the pair columns mean; an index carrying any
   * other value is discarded. Bump the value whenever previously built columns must not be reused.
   */
  static final String AUX_INDEX_FORMAT = "AuxJoinIndexFormat";

  /** Columns hold every matching to-doc of a from-doc. */
  static final String CURRENT_AUX_INDEX_FORMAT = "2";

  /**
   * Values per page in every paged structure this join builds -- columns, the from-side maps, the
   * to-side inversion. Sized so a page stays comfortably under G1's humongous threshold even in the
   * worst case: 16384 values at the full 64 bits is 128KB, against half of a 1MB region.
   */
  static final int PAGE_SIZE = 1 << 14;

  private JoinIndexUtils() {}

  /**
   * Level the {@code AIJOIN evt=...} diagnostic logs emit at; kept in one place so all diagnostics
   * can be raised or lowered together. To see them, enable {@code TRACE} for the emitting loggers
   * in log4j config.
   */
  private static final Level LOG_LEVEL = Level.TRACE;

  /** Whether the AIJOIN diagnostic logs would emit at the configured level. */
  static boolean diagnosticsEnabled(Logger log) {
    return log.isEnabledForLevel(LOG_LEVEL);
  }

  /** Emits an AIJOIN diagnostic line at the configured level. */
  static void logDiagnostic(Logger log, String message, Object... args) {
    log.atLevel(LOG_LEVEL).log(message, args);
  }

  /**
   * Scans {@code joinSearcher}'s leaves for every pair column whose field name satisfies {@code
   * isNeeded}, returning where each one lives. Used both to seed a fresh {@link JoinIndexWeight}'s
   * view of already-built pairs, and by {@link JoinIndexScorerSupplier} to relocate a pair whose
   * cached segment reference no longer resolves. TODO subject for in-heap caching TODO commit's
   * userdata might have a list of pairs with known segment ords and names
   */
  static Map<String, AuxIndexManager.JoinSegmentReference> extractExistingJoinColumns(
      IndexSearcher joinSearcher, Predicate<String> isNeeded) {
    Map<String, AuxIndexManager.JoinSegmentReference> existingJoinSegments =
        CollectionUtil.newHashMap(joinSearcher.getIndexReader().leaves().size());
    for (LeafReaderContext joinContext : joinSearcher.getIndexReader().leaves()) {
      String segmentName = segmentName(joinContext);
      for (FieldInfo fieldInfo : joinContext.reader().getFieldInfos()) {
        // pairs are detected by their toCount companion, which is written to doc 0 for every
        // built pair; the join column itself is sparse and a tombstone pair (disjoint terms)
        // never materializes it, so scanning for join columns kept re-reporting once-built
        // tombstones as missing -- and re-triggering their from-side FK loads on every query
        String splits[] = fieldInfo.name.split(TO_COUNT_PREFIX);
        if (splits.length == 2 && isNeeded.test(splits[1])) {
          existingJoinSegments.computeIfAbsent(
              splits[1],
              fieldName ->
                  new AuxIndexManager.JoinSegmentReference(
                      fieldName, segmentName, joinContext.ord));
        }
      }
    }
    return existingJoinSegments;
  }

  static CacheAndCount computeDocIdSet(Weight fromWeight, LeafReaderContext ctx)
      throws IOException {
    ScorerSupplier supplier = fromWeight.scorerSupplier(ctx);
    if (supplier == null) {
      return null; // NO matches ???
    }
    BulkScorer scorer = supplier.bulkScorer();
    return cacheImpl(scorer, ctx.reader().maxDoc(), ctx.reader().getLiveDocs());
  }

  /**
   * A pair's {min, max} from-doc and to-doc bounds and match count, common to both a pair freshly
   * built on demand ({@link JoinColumnModel#edges()}) and one already persisted in the join index
   * ({@link Edges}, loaded through {@link #loadEdges}), so code walking matches doesn't need to
   * care which one backs it.
   */
  interface DocEdges {
    int[] fromDocEdges();

    int[] toDocEdges();

    /** this is rather doubtful */
    int toCount();
  }

  /** A self-contained {@link DocEdges} value, with no addressing information of its own. */
  record Edges(int[] fromDocEdges, int[] toDocEdges, int toCount) implements DocEdges {}

  /**
   * The from-doc -> to-doc map produced by {@link #computeDocMapping}, paired with its resolved
   * {@link #edges()}. {@link #toDocByFromDoc()} mirrors the on-disk column's read API, so freshly
   * built pairs (not yet flushed to the join index) and pairs loaded from the join index can be
   * walked by the same code.
   *
   * <p>Only the matches are held, as (from-doc, to-doc) pairs ordered by from-doc and then to-doc;
   * a from-doc matching several to-docs takes a run of consecutive entries.
   *
   * <p>Both sides of the pairs are {@link PackedLongValues}, which stores values at the width they
   * need rather than a flat 32 bits, and pages them at {@link #PAGE_SIZE} rather than in one array.
   * Paging is the point: a five-million-doc from-segment as one {@code int[]} is 20MB, and G1 gives
   * any allocation over half a region (512KB at a 1MB region size) its own run of regions, so
   * columns like that had taken a production heap 74% humongous -- unreclaimable by anything short
   * of a full collection, which is how this crashed. No page here reaches 128KB whatever the
   * column's width or density, so no column is ever allocated humongous again.
   */
  static final class JoinColumnModel {

    private final int maxDoc;
    private final DocEdges edges;

    /** The from-doc of each match, ascending, repeated once per to-doc it matches. */
    private final PackedLongValues matchedFromDocs;

    /** The to-doc of the match at the same index. */
    private final PackedLongValues matchedToDocs;

    /** How many distinct from-docs carry a match. */
    private final int fromDocCount;

    private JoinColumnModel(
        int maxDoc,
        DocEdges edges,
        PackedLongValues matchedFromDocs,
        PackedLongValues matchedToDocs,
        int fromDocCount) {
      this.maxDoc = maxDoc;
      this.edges = edges;
      this.matchedFromDocs = matchedFromDocs;
      this.matchedToDocs = matchedToDocs;
      this.fromDocCount = fromDocCount;
    }

    /**
     * Collects one pair's matches, which must arrive in ascending (from-doc, to-doc) order with no
     * duplicates.
     */
    static final class Builder {
      private final int maxDoc;

      // from-docs never descend, and the monotonic encoding stores each one as its distance from a
      // linear approximation, so a column whose from-docs step by one costs about nothing to
      // remember
      private final PackedLongValues.Builder fromDocs =
          PackedLongValues.monotonicBuilder(PAGE_SIZE, PackedInts.COMPACT);
      private final PackedLongValues.Builder toDocs =
          PackedLongValues.packedBuilder(PAGE_SIZE, PackedInts.COMPACT);

      private int matches;
      private int fromDocCount;
      private int minFromDoc = -1;
      private int maxFromDoc = -1;
      private int minToDoc = -1;
      private int maxToDoc = -1;
      private int lastToDoc = -1;

      Builder(int maxDoc) {
        this.maxDoc = maxDoc;
      }

      /** Records that {@code fromDoc} matches {@code toDoc}. */
      void add(int fromDoc, int toDoc) {
        assert fromDoc > maxFromDoc || (fromDoc == maxFromDoc && toDoc > lastToDoc)
            : "matches must ascend, got "
                + fromDoc
                + "->"
                + toDoc
                + " after "
                + maxFromDoc
                + "->"
                + lastToDoc;
        assert toDoc >= 0 : "a match must name a to-doc, got " + toDoc;
        if (matches == Integer.MAX_VALUE) {
          throw new IllegalStateException(
              "auxIndexJoin cannot hold more than "
                  + Integer.MAX_VALUE
                  + " matches between one pair of segments");
        }
        if (matches == 0) {
          minFromDoc = fromDoc;
          minToDoc = toDoc;
        }
        if (fromDoc != maxFromDoc) {
          fromDocCount++;
        }
        fromDocs.add(fromDoc);
        toDocs.add(toDoc);
        maxFromDoc = fromDoc;
        lastToDoc = toDoc;
        minToDoc = Math.min(minToDoc, toDoc);
        maxToDoc = Math.max(maxToDoc, toDoc);
        matches++;
      }

      /**
       * A pair without matches gets the symmetric {@code {-1, -1}} sentinel edges: an asymmetric
       * one (e.g. {@code {NO_MORE_DOCS, -1}}) doesn't round-trip through the join index's
       * SORTED_NUMERIC edges column, which always returns its two values in ascending numeric
       * order.
       */
      JoinColumnModel build() {
        DocEdges edges =
            new Edges(new int[] {minFromDoc, maxFromDoc}, new int[] {minToDoc, maxToDoc}, matches);
        return new JoinColumnModel(maxDoc, edges, fromDocs.build(), toDocs.build(), fromDocCount);
      }
    }

    /** A builder for a pair over a {@code maxDoc}-wide from-segment. */
    static Builder builder(int maxDoc) {
      return new Builder(maxDoc);
    }

    /**
     * A model for a pair that matches nothing, holding no per-doc storage at all. It still reports
     * {@code maxDoc}, so a batch made only of tombstones is still sized to the from-segments it
     * stands for.
     */
    static JoinColumnModel tombstone(int maxDoc) {
      return builder(maxDoc).build();
    }

    /**
     * Returns a fresh cursor over the from-doc -> to-docs map, positioned before doc 0. It only
     * moves forward, which is what the on-disk columns require of their readers anyway.
     */
    SortedNumericDocValues toDocByFromDoc() {
      return new ModelColumnValues(matchedFromDocs, matchedToDocs, fromDocCount);
    }

    DocEdges edges() {
      return edges;
    }

    /** Returns one greater than the largest possible document number. */
    public int maxDoc() {
      return maxDoc;
    }

    /** What this model's per-doc storage costs on the heap, for the build diagnostics. */
    long ramBytesUsed() {
      return matchedFromDocs.ramBytesUsed() + matchedToDocs.ramBytesUsed();
    }
  }

  /**
   * The read API of an on-disk column over a model's matches: a from-doc's values are the run of
   * entries carrying it.
   *
   * <p>It only moves forward, galloping from where the previous seek stopped, which keeps a full
   * walk linear and a long jump logarithmic in the distance jumped.
   */
  private static final class ModelColumnValues extends SortedNumericDocValues {
    private final PackedLongValues matchedFromDocs;
    private final PackedLongValues matchedToDocs;
    private final int size;
    private final int fromDocCount;

    /** The run of entries [start, end) of the first matched from-doc at or after the last seek. */
    private int start;

    private int end;

    /** The from-doc of that run, {@code -1} before the first seek. */
    private int runFromDoc = -1;

    /** The entry {@link #nextValue()} reads next. */
    private int upto;

    private int doc = -1;

    ModelColumnValues(
        PackedLongValues matchedFromDocs, PackedLongValues matchedToDocs, int fromDocCount) {
      this.matchedFromDocs = matchedFromDocs;
      this.matchedToDocs = matchedToDocs;
      this.size = Math.toIntExact(matchedFromDocs.size());
      this.fromDocCount = fromDocCount;
    }

    @Override
    public long nextValue() {
      assert upto < end : "no more values at " + doc;
      return matchedToDocs.get(upto++);
    }

    @Override
    public int docValueCount() {
      return end - start;
    }

    @Override
    public int docID() {
      return doc;
    }

    @Override
    public boolean advanceExact(int target) {
      seek(target);
      doc = target;
      return runFromDoc == target;
    }

    @Override
    public int nextDoc() {
      return doc == NO_MORE_DOCS ? NO_MORE_DOCS : advance(doc + 1);
    }

    @Override
    public int advance(int target) {
      seek(target);
      doc = runFromDoc;
      return doc;
    }

    /** Positions the run on the first matched from-doc at or after {@code target}. */
    private void seek(int target) {
      assert doc == NO_MORE_DOCS || target >= doc
          : "model cursor only moves forward, got " + target + " at " + doc;
      if (runFromDoc < target) {
        int low = end;
        int high = low;
        for (int step = 1;
            high < size && matchedFromDocs.get(high) < target;
            step = Math.min(step << 1, 1 << 29)) {
          low = high + 1;
          high = (int) Math.min(size, (long) high + step);
        }
        high = Math.min(high, size);
        while (low < high) {
          int mid = (low + high) >>> 1;
          if (matchedFromDocs.get(mid) < target) {
            low = mid + 1;
          } else {
            high = mid;
          }
        }
        start = low;
        end = low;
        runFromDoc = low < size ? (int) matchedFromDocs.get(low) : NO_MORE_DOCS;
        while (end < size && matchedFromDocs.get(end) == runFromDoc) {
          end++;
        }
      }
      upto = start;
    }

    @Override
    public long cost() {
      return fromDocCount;
    }
  }

  /** The live to-side docs carrying each to-ord, ascending. */
  static final class ToDocs {
    /** The docs of {@code ord} are {@link #docs} in {@code [offsets[ord], offsets[ord + 1])}. */
    private final PagedMutable offsets;

    private final PagedMutable docs;

    private ToDocs(PagedMutable offsets, PagedMutable docs) {
      this.offsets = offsets;
      this.docs = docs;
    }

    int start(long toOrd) {
      return (int) offsets.get(toOrd);
    }

    int end(long toOrd) {
      return (int) offsets.get(toOrd + 1);
    }

    int doc(int index) {
      return (int) docs.get(index);
    }
  }

  /**
   * Inverts a to-side {@link LeafReaderContext} into the {@link ToDocs} of its ordinals, for a
   * fixed {@code toField}. this is quite local lifecycle class, thus we can cache it so. the trick
   * is that, there always single entry in this cache.
   *
   * <p>The inversion is addressed by ordinal in no particular order, so unlike a column it has to
   * stay mutable -- but it is still paged, at {@link #PAGE_SIZE}, and packed rather than held in
   * flat arrays, which would be humongous allocations on wide to-segments.
   */
  static class ToDocInvertor implements Function<LeafReaderContext, ToDocs> {
    private final String toField;
    private final Map<Integer, ToDocs> cache = new HashMap<>();

    ToDocInvertor(String toField) {
      this.toField = toField;
    }

    @Override
    public ToDocs apply(LeafReaderContext toContext) {
      return cache.computeIfAbsent(toContext.ord, (i) -> invert(toContext));
    }

    private ToDocs invert(LeafReaderContext toContext) {
      try {
        SortedSetDocValues toDV = DocValues.getSortedSet(toContext.reader(), toField);
        Bits toLiveDocs = toContext.reader().getLiveDocs();
        long valueCount = toDV.getValueCount();
        // counting sort: ord's docs are counted two slots up, so that after the prefix sum the
        // slot one up serves as its fill cursor and ends up holding its end offset
        PagedMutable offsets =
            new PagedMutable(valueCount + 2, PAGE_SIZE, Integer.SIZE - 1, PackedInts.COMPACT);
        long total = 0;
        for (int toDoc = toDV.nextDoc();
            toDoc != DocIdSetIterator.NO_MORE_DOCS;
            toDoc = toDV.nextDoc()) {
          if (toLiveDocs != null && !toLiveDocs.get(toDoc)) {
            continue;
          }
          total += toDV.docValueCount();
          if (total > Integer.MAX_VALUE) {
            throw new IllegalStateException(
                "auxIndexJoin cannot invert more than "
                    + Integer.MAX_VALUE
                    + " values of "
                    + toField
                    + " in one segment");
          }
          for (int i = 0; i < toDV.docValueCount(); i++) {
            long slot = toDV.nextOrd() + 2;
            offsets.set(slot, offsets.get(slot) + 1);
          }
        }
        for (long slot = 2; slot < valueCount + 2; slot++) {
          offsets.set(slot, offsets.get(slot) + offsets.get(slot - 1));
        }
        PagedMutable docs =
            new PagedMutable(
                total,
                PAGE_SIZE,
                PackedInts.bitsRequired(toContext.reader().maxDoc()),
                PackedInts.COMPACT);
        toDV = DocValues.getSortedSet(toContext.reader(), toField);
        for (int toDoc = toDV.nextDoc();
            toDoc != DocIdSetIterator.NO_MORE_DOCS;
            toDoc = toDV.nextDoc()) {
          if (toLiveDocs != null && !toLiveDocs.get(toDoc)) {
            continue;
          }
          for (int i = 0; i < toDV.docValueCount(); i++) {
            long slot = toDV.nextOrd() + 1;
            long at = offsets.get(slot);
            docs.set(at, toDoc);
            offsets.set(slot, at + 1);
          }
        }
        return new ToDocs(offsets, docs);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  /**
   * Builds the join column for one (from-segment, to-segment) pair: resolves every from-side doc to
   * all the to-side doc ids sharing any of its terms, along with the pair's from-doc and to-doc
   * bounds. From-side terms are hashed by {@link ForeignKeyColumn}; each to-side term is looked up
   * in that hash to map from-side ords to to-side ords.
   *
   * <p>Docs already deleted at build time are skipped, purely to avoid persisting entries nobody
   * can ever match -- deletes are otherwise re-checked live at query time (from-side in {@code
   * JoinIndexScorerSupplier}, to-side by the searcher's own {@code acceptDocs}), since a pair's
   * cached mapping outlives whatever gets deleted after it was built.
   */
  static JoinColumnModel computeDocMapping(
      LeafReaderContext toContext,
      String toField,
      ForeignKeyColumn fromSideData,
      ToDocInvertor toDocInvertor)
      throws IOException {
    assert fromSideData != null;

    SortedSetDocValues toDV = DocValues.getSortedSet(toContext.reader(), toField);
    // addressed by from-ord in term order, not doc order, so this one stays mutable -- but paged
    // and packed all the same: as a flat long[] it was 40MB for a five-million-term from side,
    // allocated afresh for every pair built
    PagedMutable toOrdPlusOneByFromOrd =
        new PagedMutable(
            fromSideData.getFromValuesCount(),
            PAGE_SIZE,
            PackedInts.bitsRequired(toDV.getValueCount()),
            PackedInts.COMPACT);
    TermsEnum toTerms = toDV.termsEnum();
    // resolve from-side ords to to-side ords: look each to-side term up in the from-side hash.
    boolean termsAreDisjoint = true;
    for (BytesRef term = toTerms.next(); term != null; term = toTerms.next()) {
      int fromOrd = fromSideData.getFromTermOrdOrDashOne(term);
      if (fromOrd != -1) {
        toOrdPlusOneByFromOrd.set(fromOrd, toTerms.ord() + 1);
        termsAreDisjoint = false;
      }
    }
    if (termsAreDisjoint) { // no from-side term occurs on the to side: nothing to lay out at all
      return JoinColumnModel.tombstone(fromSideData.fromSideMaxDocs());
    }
    ToDocs toDocs = toDocInvertor.apply(toContext);

    JoinColumnModel.Builder column = JoinColumnModel.builder(fromSideData.fromSideMaxDocs());
    // the to-docs of the from-doc under way: its terms may share to-docs, and their lists
    // interleave, so they are gathered, sorted and deduplicated before being laid out
    int[] gathered = new int[8];
    int size = 0;
    ForeignKeyColumn.FromOrds fromOrds = fromSideData.fromOrds();
    boolean more = fromOrds.next();
    while (more) {
      int fromDoc = fromOrds.fromDoc();
      long toOrdPlusOne = toOrdPlusOneByFromOrd.get(fromOrds.fromOrd());
      if (toOrdPlusOne != 0) {
        int end = toDocs.end(toOrdPlusOne - 1);
        for (int i = toDocs.start(toOrdPlusOne - 1); i < end; i++) {
          gathered = ArrayUtil.grow(gathered, size + 1);
          gathered[size++] = toDocs.doc(i);
        }
      }
      more = fromOrds.next();
      if (size > 0 && (!more || fromOrds.fromDoc() != fromDoc)) {
        Arrays.sort(gathered, 0, size);
        for (int i = 0; i < size; i++) {
          if (i == 0 || gathered[i] != gathered[i - 1]) {
            column.add(fromDoc, gathered[i]);
          }
        }
        size = 0;
      }
    }
    return column.build();
  }

  /**
   * Reads a pair's persisted {@code {min, max}} edges (or {@code toCount}), all stored on doc 0 of
   * the column -- the read-side counterpart of {@link JoinColumWriter}'s edges columns.
   */
  static int[] loadEdges(LeafReaderContext joinContext, String edgesFieldName) throws IOException {
    SortedNumericDocValues edgesDV = joinContext.reader().getSortedNumericDocValues(edgesFieldName);
    assert edgesDV != null : "expected edges column to be present: " + edgesFieldName;
    int zeroDoc = edgesDV.nextDoc();
    assert zeroDoc == 0 : "expected edges column to be fully materialized, but got doc " + zeroDoc;
    int[] values = new int[edgesDV.docValueCount()];
    for (int i = 0; i < values.length; i++) {
      values[i] = (int) edgesDV.nextValue();
    }
    return values;
  }

  /**
   * The join index field name addressing the ordinal map of one (from-segment, to-segment) pair.
   */
  static String pairFieldName(
      LeafReaderContext fromContext,
      String fromField,
      LeafReaderContext toContext,
      String toField) {
    return getSideKey(fromContext, fromField) + "_" + getSideKey(toContext, toField);
  }

  /**
   * Persistent identifier of one join side: the join field name, the immutable id the segment was
   * created with (it survives reopens, growing deletes mask and reorderings of {@link
   * IndexReader#leaves()}; a merge produces a new segment with a new id) and the docvalues
   * generation of the join field.
   */
  /**
   * Every side key {@code searcher}'s index currently offers for {@code field}: one per leaf, the
   * same strings {@link #getSideKey} builds into a pair field name. A pair whose key is missing
   * from this set names a segment that no longer exists, so its column can never be read again.
   */
  static Set<String> liveSideKeys(IndexSearcher searcher, String field) {
    Set<String> keys = CollectionUtil.newHashSet(searcher.getIndexReader().leaves().size());
    for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
      keys.add(getSideKey(leaf, field));
    }
    return keys;
  }

  /**
   * Splits a pair field name back into the two side keys {@link #pairFieldName} joined, or {@code
   * null} when it isn't one.
   *
   * <p>The separator is found rather than searched for blindly: a side key is {@code
   * field:segmentId:dvGen}, whose field name may itself contain underscores (PRODUCT_ID_FK) but no
   * colon, and whose generation is a number. So the underscore that joins the two keys is the first
   * one after the second colon -- everything between that colon and it is the generation.
   */
  static String[] splitPairFieldName(String pairFieldName) {
    int fieldEnd = pairFieldName.indexOf(':');
    if (fieldEnd < 0) {
      return null;
    }
    int idEnd = pairFieldName.indexOf(':', fieldEnd + 1);
    if (idEnd < 0) {
      return null;
    }
    int separator = pairFieldName.indexOf('_', idEnd + 1);
    if (separator < 0) {
      return null;
    }
    return new String[] {
      pairFieldName.substring(0, separator), pairFieldName.substring(separator + 1)
    };
  }

  /** Whether {@code sideKey} is a key of {@code field}, as opposed to some other join field's. */
  static boolean isKeyOf(String sideKey, String field) {
    return sideKey.length() > field.length()
        && sideKey.charAt(field.length()) == ':'
        && sideKey.startsWith(field);
  }

  static String getSideKey(LeafReaderContext context, String field) {
    byte[] segmentId = segmentReader(context.reader()).getSegmentInfo().info.getId();
    // dvGen starts at -1 and advances only when this particular field receives an in-place
    // IndexWriter.updateDocValues update; deletes only bump delGen and leave it untouched. So the
    // key is insensitive to deletes but changes when the join field's docvalues are updated.
    FieldInfo fieldInfo = context.reader().getFieldInfos().fieldInfo(field);
    long dvGen = fieldInfo == null ? -1 : fieldInfo.getDocValuesGen();
    String key = field + ":" + StringHelper.idToString(segmentId) + ":" + dvGen;
    return key;
  }

  /**
   * Peels wrappers off a leaf reader down to its {@link SegmentReader}. {@link
   * FilterLeafReader#unwrap} alone is not enough: wrappers like {@code
   * SoftDeletesDirectoryReaderWrapper} produce {@link FilterCodecReader} leaves, which are not
   * {@link FilterLeafReader}s, and the two kinds may alternate. Tests additionally wrap readers in
   * a {@link ParallelLeafReader} (e.g. {@code LuceneTestCase#newSearcher}); that class can in
   * general combine several independent readers side by side, but when it wraps exactly one (the
   * common case, including every reader the test framework wraps purely for coverage) that one is
   * unambiguous and safe to descend into.
   */
  static SegmentReader segmentReader(LeafReader reader) {
    while (true) {
      if (reader instanceof SegmentReader segmentReader) {
        return segmentReader;
      } else if (reader instanceof FilterLeafReader filterLeafReader) {
        reader = filterLeafReader.getDelegate();
      } else if (reader instanceof FilterCodecReader filterCodecReader) {
        reader = filterCodecReader.getDelegate();
      } else if (reader instanceof ParallelLeafReader parallelLeafReader) {
        LeafReader[] parallelReaders = parallelLeafReader.getParallelReaders();
        if (parallelReaders.length != 1) {
          throw new IllegalArgumentException(
              "cannot unwrap a SegmentReader from a ParallelLeafReader combining "
                  + parallelReaders.length
                  + " independent readers");
        }
        reader = parallelReaders[0];
      } else {
        throw new IllegalArgumentException(
            "cannot unwrap a SegmentReader from " + reader.getClass().getName());
      }
    }
  }

  /** The name of the sidecar segment carrying the given join index leaf. */
  static String segmentName(LeafReaderContext joinContext) {
    return segmentReader(joinContext.reader()).getSegmentName();
  }

  /**
   * The {@link Directory} backing {@code reader}, unwrapped from any composite that lacks a single
   * directory of its own (e.g. a {@link ParallelCompositeReader}): a {@link DirectoryReader}
   * exposes its directory directly, anything else contributes the first leaf-reader whose directory
   * owns it (descending through {@link ParallelLeafReader} and codec/filter wrappers).
   */
  static Directory directory(IndexReader reader) {
    if (reader instanceof DirectoryReader dr) {
      return dr.directory();
    }
    for (LeafReaderContext leaf : reader.leaves()) {
      return segmentReader(leaf.reader()).getSegmentInfo().info.dir;
    }
    throw new IllegalArgumentException("no directory backing " + reader);
  }

  /**
   * A hashable key identifying the storage location behind {@code directory}, stable across
   * separate opens of the same path so repeated calls resolve to the same cache entry.
   */
  static Object directoryKey(Directory directory) throws IOException {
    Directory unwrapped = FilterDirectory.unwrap(directory);
    if (unwrapped instanceof FSDirectory fsDir) {
      return fsDir.getDirectory().toRealPath(); // Path has proper equals/hashCode
    }
    return unwrapped; // RAMDirectory/ByteBuffersDirectory etc: identity is the real key
  }

  /**
   * Every pair field name (the part after {@link #TO_COUNT_PREFIX}) present in {@code fieldInfos},
   * i.e. every join pair this segment carries, needed or not. Detected by the toCount companion --
   * written for every built pair -- not by the join column itself, which a tombstone pair (disjoint
   * terms) never materializes; the reaper must see tombstones too, or it would judge a segment
   * carrying only tombstones as pair-free and reap it, resurrecting the pairs' rebuilds.
   */
  static Set<String> pairFieldNames(FieldInfos fieldInfos) {
    Set<String> names = new HashSet<>();
    for (FieldInfo fieldInfo : fieldInfos) {
      String[] splits = fieldInfo.name.split(TO_COUNT_PREFIX);
      if (splits.length == 2) {
        names.add(splits[1]);
      }
    }
    return names;
  }

  /**
   * Reads a segment's {@link FieldInfos} straight off disk, without opening a full reader. Mirrors
   * {@code IndexWriter#readFieldInfos}, which isn't visible outside its package.
   */
  static FieldInfos readFieldInfos(SegmentCommitInfo info) throws IOException {
    Codec codec = info.info.getCodec();
    FieldInfosFormat fieldInfosFormat = codec.fieldInfosFormat();
    if (info.hasFieldUpdates()) {
      String segmentSuffix = Long.toString(info.getFieldInfosGen(), Character.MAX_RADIX);
      return fieldInfosFormat.read(info.info.dir, info.info, segmentSuffix, IOContext.READONCE);
    } else if (info.info.getUseCompoundFile()) {
      try (Directory cfs = codec.compoundFormat().getCompoundReader(info.info.dir, info.info)) {
        return fieldInfosFormat.read(cfs, info.info, "", IOContext.READONCE);
      }
    } else {
      return fieldInfosFormat.read(info.info.dir, info.info, "", IOContext.READONCE);
    }
  }

  // copy of org.apache.lucene.search.LRUQueryCache.cacheIntoRoaringDocIdSet
  protected static class CacheAndCount implements Accountable {
    protected static final CacheAndCount EMPTY = new CacheAndCount(DocIdSet.EMPTY, 0);

    private static final long BASE_RAM_BYTES_USED =
        RamUsageEstimator.shallowSizeOfInstance(CacheAndCount.class);
    private final DocIdSet cache;
    private final int count;

    public CacheAndCount(DocIdSet cache, int count) {
      this.cache = cache;
      this.count = count;
    }

    public DocIdSetIterator iterator() throws IOException {
      return cache.iterator();
    }

    // TODO is it really a cost or a count???
    public int count() {
      return count;
    }

    @Override
    public long ramBytesUsed() {
      return BASE_RAM_BYTES_USED + cache.ramBytesUsed();
    }
  }

  static CacheAndCount cacheImpl(BulkScorer scorer, int maxDoc, Bits liveDocs) throws IOException {
    if (scorer.cost() * 100 >= maxDoc) {
      // FixedBitSet is faster for dense sets and will enable the random-access
      // optimization in ConjunctionDISI
      return cacheIntoBitSet(scorer, maxDoc, liveDocs);
    } else {
      return cacheIntoRoaringDocIdSet(scorer, maxDoc, liveDocs);
    }
  }

  private static CacheAndCount cacheIntoBitSet(BulkScorer scorer, int maxDoc, Bits liveDocs)
      throws IOException {
    final FixedBitSet bitSet = new FixedBitSet(maxDoc);
    int[] count = new int[1];
    scorer.score(
        new LeafCollector() {

          private int[] buffer;

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            if (liveDocs == null || liveDocs.get(doc)) {
              count[0]++;
              bitSet.set(doc);
            }
          }

          @Override
          public void collect(DocIdStream stream) throws IOException {
            if (buffer == null) {
              buffer = new int[128];
            }
            for (int c = stream.intoArray(buffer); c != 0; c = stream.intoArray(buffer)) {
              int skip = 0;
              for (int i = 0; i < c; ++i) {
                if (liveDocs != null && !liveDocs.get(buffer[i])) {
                  skip++;
                  continue;
                }
                bitSet.set(buffer[i]);
              }
              count[0] += c - skip;
            }
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);
    return new CacheAndCount(new BitDocIdSet(bitSet, count[0]), count[0]);
  }

  private static CacheAndCount cacheIntoRoaringDocIdSet(
      BulkScorer scorer, int maxDoc, Bits liveDocs) throws IOException {
    RoaringDocIdSet.Builder builder = new RoaringDocIdSet.Builder(maxDoc);
    scorer.score(
        new LeafCollector() {

          private int[] buffer = null;

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            if (liveDocs != null && !liveDocs.get(doc)) {
              return;
            }
            builder.add(doc);
          }

          @Override
          public void collect(DocIdStream stream) throws IOException {
            if (buffer == null) {
              buffer = new int[128];
            }
            for (int c = stream.intoArray(buffer); c != 0; c = stream.intoArray(buffer)) {
              for (int i = 0; i < c; ++i) {
                if (liveDocs != null && !liveDocs.get(buffer[i])) {
                  continue;
                }
                builder.add(buffer[i]);
              }
            }
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);
    RoaringDocIdSet cache = builder.build();
    return new CacheAndCount(cache, cache.cardinality());
  }
}
