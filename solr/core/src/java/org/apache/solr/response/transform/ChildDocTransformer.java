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

package org.apache.solr.response.transform;

import static org.apache.solr.response.transform.ChildDocTransformerFactory.NUM_SEP_CHAR;
import static org.apache.solr.response.transform.ChildDocTransformerFactory.PATH_SEP_CHAR;
import static org.apache.solr.schema.IndexSchema.NEST_PATH_FIELD_NAME;

import com.carrotsearch.hppc.IntIntHashMap;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.ObjectIntIdentityHashMap;
import com.carrotsearch.hppc.cursors.IntCursor;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopFieldCollector;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SparseFixedBitSet;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.response.ResultContext;
import org.apache.solr.schema.DenseVectorField;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.BitsFilteredPostingsEnum;
import org.apache.solr.search.DocIterationInfo;
import org.apache.solr.search.DocIterator;
import org.apache.solr.search.DocList;
import org.apache.solr.search.DocSet;
import org.apache.solr.search.SolrDocumentFetcher;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.search.SolrReturnFields;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class ChildDocTransformer extends DocTransformer {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String ANON_CHILD_KEY = "_childDocuments_";

  private final String name;
  private final BitSetProducer parentsFilter; // if null; resolve parent via uniqueKey instead
  private final DocSet childDocSet;
  private final Weight childFilterWeight; // for a childFilter not to be cached; else null
  private final Weight childScoreWeight; // the childFilter scoring, for a sort by score; else null
  // for such a filter: the docs of the result page, and the matches within their blocks
  private SparseFixedBitSet pageDocs;
  private SparseFixedBitSet pageChildFilterMatches;
  // the paths of the docs of the page's blocks, by page doc, as ords of the nest path
  private IntObjectHashMap<int[]> pagePathOrds;
  // the children of the page's docs, found in doc order; removed as each doc is transformed
  private IntObjectHashMap<Map<String, List<SolrDocument>>> pageChildren;
  private final IntObjectHashMap<LeafPaths> leafPaths = new IntObjectHashMap<>(); // by segment ord
  private final int limit;
  private final Sort sort; // null: index order
  private final int start;
  private final boolean isNestedSchema;
  private final SolrReturnFields childReturnFields;
  private final String[] extraRequestedFields;
  private Set<String> multiValuedFloatVectorFieldsOfRequest;
  private Set<String> multiValuedByteVectorFieldsOfRequest;

  ChildDocTransformer(
      String name,
      BitSetProducer parentsFilter,
      DocSet childDocSet,
      Weight childFilterWeight,
      Weight childScoreWeight,
      SolrReturnFields returnFields,
      boolean isNestedSchema,
      int limit,
      Sort sort,
      int start,
      String uniqueKeyField) {
    this.name = name;
    this.parentsFilter = parentsFilter;
    this.childDocSet = childDocSet;
    this.childFilterWeight = childFilterWeight;
    this.childScoreWeight = childScoreWeight;
    this.limit = limit;
    this.sort = sort;
    this.start = start;
    this.isNestedSchema = isNestedSchema;
    this.childReturnFields = returnFields != null ? returnFields : new SolrReturnFields();
    this.extraRequestedFields = parentsFilter == null ? new String[] {uniqueKeyField} : null;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public boolean needsSolrIndexSearcher() {
    return true;
  }

  @Override
  public String[] getExtraRequestFields() {
    return extraRequestedFields;
  }

  private int getPrevRootGivenFilter(LeafReaderContext leafReaderContext, int segRootId)
      throws IOException {
    final BitSet segParentsBitSet = parentsFilter.getBitSet(leafReaderContext);
    if (segParentsBitSet != null) {
      return segRootId == 0 ? -1 : segParentsBitSet.prevSetBit(segRootId - 1);
    }
    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST,
        "Parent filter '" + parentsFilter + "' doesn't match any parent documents");
  }

  private int getPrevRootGivenId(
      LeafReaderContext leafReaderContext, int segRootId, BytesRef idBytes) throws IOException {
    final LeafReader reader = leafReaderContext.reader();
    final Terms terms = reader.terms(IndexSchema.ROOT_FIELD_NAME); // never returns null here
    final TermsEnum iterator = terms.iterator();
    if (iterator.seekExact(idBytes)) {
      PostingsEnum docs = iterator.postings(null, PostingsEnum.NONE);
      docs = BitsFilteredPostingsEnum.wrap(docs, reader.getLiveDocs());
      int id = docs.nextDoc();
      if (id != DocIdSetIterator.NO_MORE_DOCS) {
        assert id <= segRootId : "integrity violation";
        return id - 1;
      }
    }
    return segRootId - 1; // thus no child docs
  }

  @Override
  public void transform(SolrDocument rootDoc, int rootDocId, DocIterationInfo docInfo) {
    try {
      final Map<String, List<SolrDocument>> children =
          pageChildren != null && pageChildren.containsKey(rootDocId)
              ? pageChildren.remove(rootDocId) // found with the rest of the page
              : findChildren(rootDoc, rootDocId, docInfo);
      if (children != null) {
        addChildrenToParent(rootDoc, children);
      }
    } catch (IOException e) {
      // TODO DWS: reconsider this unusual error handling approach; shouldn't we rethrow?
      log.warn("Could not fetch child documents", e);
      rootDoc.put(getName(), "Could not fetch child documents");
    }
  }

  /**
   * The children of the doc to add to it, by field; or null when it has none, or when they are
   * nested vectors, which are then added to {@code rootDoc} already. {@code rootDoc} is needed only
   * without a parent filter and for nested vectors.
   */
  private Map<String, List<SolrDocument>> findChildren(
      SolrDocument rootDoc, int rootDocId, DocIterationInfo docInfo) throws IOException {
    // note: this algorithm works if both if we have have _nest_path_  and also if we don't!
    // lookup what the *previous* rootDocId is, and figure which segment this is
    final SolrIndexSearcher searcher = context.getSearcher();
    final List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
    final int seg = ReaderUtil.subIndex(rootDocId, leaves);
    final LeafReaderContext leafReaderContext = leaves.get(seg);
    final Bits liveDocs = leafReaderContext.reader().getLiveDocs();
    final int segBaseId = leafReaderContext.docBase;
    final int segRootId = rootDocId - segBaseId;
    lookUpMultiValuedVectorFields(searcher.getSchema());
    final Set<String> multiValuedFLoatVectorFields = multiValuedFloatVectorFieldsOfRequest;
    final Set<String> multiValuedByteVectorFields = multiValuedByteVectorFieldsOfRequest;
    if ((multiValuedFLoatVectorFields.size() + multiValuedByteVectorFields.size()) > 0
        && (multiValuedFLoatVectorFields.size() + multiValuedByteVectorFields.size())
            != childReturnFields.getExplicitlyRequestedFieldNames().size()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "When using the Child transformer to flatten nested vectors, all 'fl' must be "
              + "multivalued vector fields");
    }

    // can return be -1 and that's okay  (happens for very first block)
    final int segPrevRootId;
    if (parentsFilter != null) {
      segPrevRootId = getPrevRootGivenFilter(leafReaderContext, segRootId);
    } else {
      final IndexSchema schema = searcher.getSchema();
      final String idStr = schema.printableUniqueKey(rootDoc);
      if (idStr == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "[child] requires fl to include the ID");
      }
      final BytesRef idBytes = schema.indexableUniqueKey(idStr);
      segPrevRootId = getPrevRootGivenId(leafReaderContext, rootDocId, idBytes);
    }

    if (segPrevRootId == (segRootId - 1)) {
      // doc has no children, return fast
      return null;
    }

    // we'll need this soon...
    final int segFirstId = segPrevRootId + 1;
    final BlockPaths blockPaths = blockPaths(leafReaderContext, rootDocId, segFirstId, segRootId);
    // passing a different reader since the child documents which come after are of
    // smaller docIDs, and doc values can not be reversed. The root doc is the input document to
    // be transformed, and is not necessarily the root doc of the block of docs.
    final String rootDocPath =
        blockPaths(leafReaderContext, rootDocId, segFirstId, segRootId).path(segRootId);

    // the key in the Map is the document's ancestors key (one above the parent), while the key in
    // the intermediate Map is the direct child document's key(of the parent document)
    final Map<String, Map<String, List<SolrDocument>>> pendingParentPathsToChildren =
        new HashMap<>();

    SolrDocumentFetcher docFetcher = context.getDocFetcher();
    final int firstChildId = segBaseId + segPrevRootId + 1;
    final DocIdSetIterator childFilterIterator =
        pageDocs != null && pageDocs.get(rootDocId)
            ? null // matched beforehand, with the rest of the page
            : childFilterIterator(leafReaderContext, segRootId - segPrevRootId - 1);
    // with a sort or a start, the page of matched descendants is chosen first, by rank
    final IntIntHashMap ranks =
        sort == null && start == 0
            ? null
            : rankMatches(
                leafReaderContext,
                firstChildId,
                rootDocId,
                rootDocPath,
                blockPaths(leafReaderContext, rootDocId, segFirstId, segRootId),
                childFilterIterator);
    final ObjectIntIdentityHashMap<SolrDocument> docRanks =
        ranks == null ? null : new ObjectIntIdentityHashMap<>();
    if (ranks != null && ranks.isEmpty()) {
      return null;
    }
    // an ancestor follows its descendants: nothing before the first chosen doc is needed
    int firstDocId = firstChildId;
    if (ranks != null) {
      firstDocId = Integer.MAX_VALUE;
      for (IntCursor chosen : ranks.keys()) {
        firstDocId = Math.min(firstDocId, chosen.value);
      }
    }
    // the key under which the transformed doc's own children wait
    final String ownChildrenKey = !isNestedSchema || rootDocPath.isEmpty() ? null : rootDocPath;
    int chosenLeft = ranks == null ? -1 : ranks.size();
    int matches = 0;
    // Loop each child ID up to the parent (exclusive).
    for (int docId = firstDocId; docId < rootDocId; ++docId) {
      final int segDocId = docId - segBaseId;

      // check whether doc is "live"
      if (liveDocs != null && !liveDocs.get(segDocId)) {
        // doc is not "live"; return fast
        continue;
      }

      // Do we need to do anything with this doc (either ancestor or matched the child query)
      boolean selected =
          ranks == null
              ? matchesChildFilter(docId, segDocId, childFilterIterator)
              : ranks.containsKey(docId);
      if (pendingParentPathsToChildren.isEmpty()
          || (pendingParentPathsToChildren.size() == 1
              && pendingParentPathsToChildren.containsKey(ownChildrenKey))) {
        // no pending doc waits for an ancestor: only a selected doc can matter
        if (ranks == null ? limit != -1 && matches >= limit : chosenLeft == 0) {
          break; // and none is wanted any more
        }
        if (!selected) {
          continue;
        }
      }

      // get the path.  (note will default to ANON_CHILD_KEY if schema is not nested or empty
      // string if blank)
      final String fullDocPath = blockPaths.path(segDocId);

      if (isNestedSchema && !fullDocPath.startsWith(rootDocPath)) {
        // is not a descendant of the transformed doc; return fast.
        continue;
      }

      // Is this doc a direct ancestor of another doc we've seen?
      boolean isAncestor = pendingParentPathsToChildren.containsKey(fullDocPath);

      if (isAncestor || selected) {
        if (ranks != null && selected) {
          chosenLeft--;
        }

        // If we reached the limit, only add if it's an ancestor
        if (ranks == null && limit != -1 && matches >= limit && !isAncestor) {
          continue;
        }
        ++matches; // note: includes ancestors that are not necessarily in childDocSet

        // load the doc
        SolrDocument doc = docFetcher.solrDoc(docId, childReturnFields);
        if (childReturnFields.getTransformer() != null) {
          if (childReturnFields.getTransformer().context == null) {
            childReturnFields.getTransformer().setContext(context);
          }
          childReturnFields.getTransformer().transform(doc, docId, docInfo);
        }

        if (docRanks != null) {
          // an ancestor ranks as its best ranked descendant, and its children are put in order
          int rank = ranks.getOrDefault(docId, Integer.MAX_VALUE);
          if (isAncestor) {
            for (List<SolrDocument> children :
                pendingParentPathsToChildren.get(fullDocPath).values()) {
              children.sort(Comparator.comparingInt(docRanks::get));
              rank = Math.min(rank, docRanks.get(children.get(0)));
            }
          }
          docRanks.put(doc, rank);
        }

        if (isAncestor) {
          // if this path has pending child docs, add them.
          if (!multiValuedFLoatVectorFields.isEmpty() || !multiValuedByteVectorFields.isEmpty()) {
            addFlatMultiValuedVectorsToParent(
                rootDoc,
                pendingParentPathsToChildren.values().iterator().next(),
                multiValuedFLoatVectorFields,
                VectorEncoding.FLOAT32);
            addFlatMultiValuedVectorsToParent(
                rootDoc,
                pendingParentPathsToChildren.values().iterator().next(),
                multiValuedByteVectorFields,
                VectorEncoding.BYTE);
          } else {
            addChildrenToParent(
                doc, pendingParentPathsToChildren.remove(fullDocPath)); // no longer pending
          }
        }

        // get parent path
        String parentDocPath = getParentPath(fullDocPath);
        String lastPath = getLastPath(fullDocPath);
        // put into pending:
        // trim path if the doc was inside array, see trimPathIfArrayDoc()
        // e.g. toppings#1/ingredients#1 -> outer map key toppings#1
        // -> inner Map key ingredients
        // or lonely#/lonelyGrandChild# -> outer map key lonely#
        // -> inner Map key lonelyGrandChild#
        pendingParentPathsToChildren
            .computeIfAbsent(parentDocPath, x -> new HashMap<>())
            .computeIfAbsent(trimLastPoundIfArray(lastPath), k -> new ArrayList<>())
            .add(doc);
      }
    }

    if (pendingParentPathsToChildren.isEmpty()) {
      // no child docs matched the child filter; return fast.
      return null;
    }

    // only children of parent remain
    assert pendingParentPathsToChildren.keySet().size() == 1;

    // size == 1, so get the last remaining entry
    if (docRanks != null) {
      for (List<SolrDocument> children :
          pendingParentPathsToChildren.values().iterator().next().values()) {
        children.sort(Comparator.comparingInt(docRanks::get));
      }
    }
    if (!multiValuedFLoatVectorFields.isEmpty() || !multiValuedByteVectorFields.isEmpty()) {
      addFlatMultiValuedVectorsToParent(
          rootDoc,
          pendingParentPathsToChildren.values().iterator().next(),
          multiValuedFLoatVectorFields,
          VectorEncoding.FLOAT32);
      addFlatMultiValuedVectorsToParent(
          rootDoc,
          pendingParentPathsToChildren.values().iterator().next(),
          multiValuedByteVectorFields,
          VectorEncoding.BYTE);
      return null;
    }
    return pendingParentPathsToChildren.values().iterator().next();
  }

  /**
   * Finds the multi-valued vector fields of the child fl, the same for every doc of the request.
   */
  private void lookUpMultiValuedVectorFields(IndexSchema schema) {
    if (multiValuedFloatVectorFieldsOfRequest == null) {
      multiValuedFloatVectorFieldsOfRequest =
          getMultiValuedVectorFields(schema, childReturnFields, VectorEncoding.FLOAT32);
      multiValuedByteVectorFieldsOfRequest =
          getMultiValuedVectorFields(schema, childReturnFields, VectorEncoding.BYTE);
    }
  }

  @Override
  public void setContext(ResultContext context) {
    super.setContext(context);
    pageDocs = null;
    pageChildFilterMatches = null;
    pagePathOrds = null;
    pageChildren = null;
    leafPaths.clear();
    boolean matchFilter = childFilterWeight != null;
    if ((matchFilter || isNestedSchema)
        && parentsFilter != null
        && context != null
        && context.getDocList() != null
        && context.getDocList().size() > 0) { // an empty page, or index, has nothing to read
      try {
        readPageBlocks(context.getSearcher(), context.getDocList(), matchFilter);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      lookUpMultiValuedVectorFields(context.getSearcher().getSchema());
      if (multiValuedFloatVectorFieldsOfRequest.isEmpty()
          && multiValuedByteVectorFieldsOfRequest.isEmpty()) {
        findPageChildren(context.getDocList());
      }
    }
  }

  /**
   * Finds the children of the page's docs in doc order, so that the doc values the children's
   * fields are read from are visited forward once, instead of again for each doc of the page in its
   * order. A doc whose children could not be read is left to {@link #transform}, which reports it.
   */
  private void findPageChildren(DocList page) {
    // what the page's iterator says of each doc, as transform would be given it
    int size = page.size();
    float[] scores = new float[size];
    Float[] originalScores = new Float[size];
    // each doc with its place on the page, in doc order: the doc in the high bits, the place in the
    // low
    long[] docsAndPlaces = new long[size];
    DocIterator iterator = page.iterator();
    for (int i = 0; i < size; i++) {
      int doc = iterator.nextDoc();
      scores[i] = page.hasScores() ? iterator.score() : 0f;
      originalScores[i] = iterator.originalScore();
      docsAndPlaces[i] = ((long) doc << 32) | i;
    }
    Arrays.sort(docsAndPlaces);
    IntObjectHashMap<Map<String, List<SolrDocument>>> children = new IntObjectHashMap<>(size);
    for (long docAndPlace : docsAndPlaces) {
      final int doc = (int) (docAndPlace >>> 32);
      final int place = (int) docAndPlace;
      DocIterationInfo docInfo =
          new DocIterationInfo() {
            @Override
            public float score() {
              return scores[place];
            }

            @Override
            public Float originalScore() {
              return originalScores[place];
            }
          };
      try {
        children.put(doc, findChildren(null, doc, docInfo));
      } catch (IOException e) {
        // transform finds and reports it
      }
    }
    pageChildren = children;
  }

  /**
   * Reads the blocks of the result page in doc order, with one iterator per segment: the paths of
   * their docs and, with a childFilter that is not cached, its matches. Doing it for each doc in
   * the page's order would recreate the iterators for each.
   */
  private void readPageBlocks(SolrIndexSearcher searcher, DocList page, boolean matchFilter)
      throws IOException {
    int[] docs = new int[page.size()];
    DocIterator iterator = page.iterator();
    for (int i = 0; i < docs.length; i++) {
      docs[i] = iterator.nextDoc();
    }
    Arrays.sort(docs);
    SparseFixedBitSet matches = matchFilter ? new SparseFixedBitSet(searcher.maxDoc()) : null;
    SparseFixedBitSet readDocs = new SparseFixedBitSet(searcher.maxDoc());
    IntObjectHashMap<int[]> pathOrds = isNestedSchema ? new IntObjectHashMap<>() : null;
    List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
    for (int i = 0; i < docs.length; ) {
      LeafReaderContext leaf = leaves.get(ReaderUtil.subIndex(docs[i], leaves));
      int leafEnd = leaf.docBase + leaf.reader().maxDoc();
      int end = i;
      while (end < docs.length && docs[end] < leafEnd) {
        end++;
      }
      // where each block starts, and how many docs the blocks hold
      BitSet roots = parentsFilter.getBitSet(leaf);
      int[] firsts = new int[end - i];
      long blockDocs = 0;
      int covered = 0;
      for (int k = i; k < end; k++) {
        int segDoc = docs[k] - leaf.docBase;
        firsts[k - i] = roots == null || segDoc == 0 ? 0 : roots.prevSetBit(segDoc - 1) + 1;
        blockDocs += Math.max(0, segDoc - Math.max(firsts[k - i], covered));
        covered = Math.max(covered, segDoc);
      }
      ScorerSupplier supplier =
          !matchFilter || blockDocs == 0 ? null : childFilterWeight.scorerSupplier(leaf);
      if (supplier != null) {
        DocIdSetIterator leafMatches = supplier.get(blockDocs).iterator();
        int position = 0;
        for (int k = i; k < end; k++) {
          int segDoc = docs[k] - leaf.docBase;
          int from = Math.max(firsts[k - i], position);
          int match = leafMatches.docID() < from ? leafMatches.advance(from) : leafMatches.docID();
          while (match < segDoc) {
            matches.set(leaf.docBase + match);
            match = leafMatches.nextDoc();
          }
          position = Math.max(position, segDoc);
        }
      }
      if (pathOrds != null) {
        SortedDocValues values = null;
        int read = -1;
        for (int k = i; k < end; k++) {
          int segDoc = docs[k] - leaf.docBase;
          int first = firsts[k - i];
          if (values == null || first <= read) {
            // a block that overlaps the one before (a doc and its ancestor) starts over
            values = DocValues.getSorted(leaf.reader(), NEST_PATH_FIELD_NAME);
          }
          int[] ords = new int[segDoc - first + 1];
          for (int doc = first; doc <= segDoc; doc++) {
            ords[doc - first] = values.advanceExact(doc) ? values.ordValue() : -1;
          }
          read = segDoc;
          pathOrds.put(docs[k], ords);
        }
      }
      for (int k = i; k < end; k++) {
        readDocs.set(docs[k]);
      }
      i = end;
    }
    pageDocs = readDocs;
    pageChildFilterMatches = matches;
    pagePathOrds = pathOrds;
  }

  /** Reads the nest paths of the docs of one block. */
  @FunctionalInterface
  private interface BlockPaths {
    /** The path of the doc, empty for a root; docs are asked in increasing order. */
    String path(int segDocId) throws IOException;
  }

  /**
   * The paths of the block {@code segFirstId..segRootId}: read beforehand for the page's docs,
   * otherwise from doc values. Either way each distinct path is decoded once per request.
   */
  private BlockPaths blockPaths(
      LeafReaderContext leafReaderContext, int rootDocId, int segFirstId, int segRootId)
      throws IOException {
    if (!isNestedSchema) {
      return segDocId -> ANON_CHILD_KEY;
    }
    LeafPaths paths = leafPaths.get(leafReaderContext.ord);
    if (paths == null) {
      paths = new LeafPaths(leafReaderContext.reader());
      leafPaths.put(leafReaderContext.ord, paths);
    }
    final LeafPaths leaf = paths;
    final int[] ords = pagePathOrds == null ? null : pagePathOrds.get(rootDocId);
    if (ords != null && ords.length == segRootId - segFirstId + 1) {
      return segDocId -> leaf.ofOrd(ords[segDocId - segFirstId]);
    }
    final SortedDocValues values =
        DocValues.getSorted(leafReaderContext.reader(), NEST_PATH_FIELD_NAME);
    return segDocId -> leaf.ofOrd(values.advanceExact(segDocId) ? values.ordValue() : -1);
  }

  /** The nest paths of a segment's ords, each decoded once. */
  private static final class LeafPaths {
    private static final int MAX_CACHED_ORDS = 1 << 16;
    private final SortedDocValues lookup;
    private final String[] byOrd; // null when the segment has too many distinct paths

    LeafPaths(LeafReader reader) throws IOException {
      lookup = DocValues.getSorted(reader, NEST_PATH_FIELD_NAME);
      int count = lookup.getValueCount();
      byOrd = count <= MAX_CACHED_ORDS ? new String[count] : null;
    }

    String ofOrd(int ord) throws IOException {
      if (ord < 0) {
        return "";
      }
      if (byOrd == null) {
        return lookup.lookupOrd(ord).utf8ToString();
      }
      String path = byOrd[ord];
      if (path == null) {
        path = lookup.lookupOrd(ord).utf8ToString();
        byOrd[ord] = path;
      }
      return path;
    }
  }

  /**
   * The ranks of the descendants of the doc on the requested page ({@code start} and {@code limit})
   * of its matched descendants in {@code sort} order, by doc id.
   */
  private IntIntHashMap rankMatches(
      LeafReaderContext leafReaderContext,
      int firstChildId,
      int rootDocId,
      String rootDocPath,
      BlockPaths blockPaths,
      DocIdSetIterator childFilterIterator)
      throws IOException {
    long numHits = Math.min((long) start + limit, rootDocId - firstChildId);
    if (numHits <= 0) {
      return new IntIntHashMap();
    }
    TopFieldCollector collector =
        new TopFieldCollectorManager(
                sort == null ? Sort.INDEXORDER : sort, (int) numHits, null, Integer.MAX_VALUE)
            .newCollector();
    LeafCollector leafCollector = collector.getLeafCollector(leafReaderContext);
    final ChildScores scores =
        childScoreWeight == null
            ? null
            : new ChildScores(childScoreWeight, leafReaderContext, rootDocId - firstChildId);
    leafCollector.setScorer(scores == null ? NO_SCORE : scores);
    final int segBaseId = leafReaderContext.docBase;
    final Bits liveDocs = leafReaderContext.reader().getLiveDocs();
    // every doc of a root's block descends from it
    final boolean checkPath = isNestedSchema && !rootDocPath.isEmpty();
    for (int docId = firstChildId; docId < rootDocId; ++docId) {
      final int segDocId = docId - segBaseId;
      if ((liveDocs != null && !liveDocs.get(segDocId))
          || (checkPath && !blockPaths.path(segDocId).startsWith(rootDocPath))
          || !matchesChildFilter(docId, segDocId, childFilterIterator)) {
        continue;
      }
      if (scores != null) {
        scores.moveTo(segDocId);
      }
      leafCollector.collect(segDocId);
    }
    ScoreDoc[] page = collector.topDocs(start, limit).scoreDocs;
    IntIntHashMap ranks = new IntIntHashMap(page.length);
    for (int rank = 0; rank < page.length; rank++) {
      ranks.put(page[rank].doc, rank);
    }
    return ranks;
  }

  /**
   * The scores of a block's children by the childFilter, for a sort by score: the children are
   * matched as for any sort, and each matched one is then scored, in increasing doc order.
   */
  private static final class ChildScores extends Scorable {
    private final Scorer scorer;
    private float score;

    ChildScores(Weight weight, LeafReaderContext leaf, int blockSize) throws IOException {
      ScorerSupplier supplier = weight.scorerSupplier(leaf);
      // the block is what leads: the scorer is asked only for the block's matched children
      this.scorer = supplier == null ? null : supplier.get(blockSize);
    }

    /** Scores {@code segDocId}, which the childFilter matched; docs come in increasing order. */
    void moveTo(int segDocId) throws IOException {
      if (scorer == null) {
        score = 0f;
        return;
      }
      DocIdSetIterator iterator = scorer.iterator();
      int doc = iterator.docID();
      if (doc < segDocId) {
        doc = iterator.advance(segDocId);
      }
      score = doc == segDocId ? scorer.score() : 0f;
    }

    @Override
    public float score() {
      return score;
    }
  }

  /** The children sorted by fields and functions only, which reads no score. */
  private static final Scorable NO_SCORE =
      new Scorable() {
        @Override
        public float score() {
          return 0f;
        }
      };

  /**
   * Iterates the docs of this segment matching a childFilter that is not cached, for a block of
   * {@code blockSize} docs; null when there is no such filter.
   */
  private DocIdSetIterator childFilterIterator(LeafReaderContext leafReaderContext, int blockSize)
      throws IOException {
    if (childFilterWeight == null) {
      return null;
    }
    ScorerSupplier supplier = childFilterWeight.scorerSupplier(leafReaderContext);
    // the block is what leads: a query that can check docs one at a time need not visit the segment
    return supplier == null ? DocIdSetIterator.empty() : supplier.get(blockSize).iterator();
  }

  /** Whether the doc matches the childFilter; docs are asked in increasing order. */
  private boolean matchesChildFilter(int docId, int segDocId, DocIdSetIterator childFilterIterator)
      throws IOException {
    if (childDocSet != null) {
      return childDocSet.exists(docId);
    }
    if (childFilterWeight == null) {
      return true;
    }
    if (childFilterIterator == null) {
      return pageChildFilterMatches.get(docId);
    }
    int match = childFilterIterator.docID();
    if (match < segDocId) {
      match = childFilterIterator.advance(segDocId);
    }
    return match == segDocId;
  }

  private Set<String> getMultiValuedVectorFields(
      IndexSchema schema, SolrReturnFields childReturnFields, VectorEncoding encoding) {
    Set<String> multiValuedVectorsFields = new HashSet<>();
    Set<String> explicitlyRequestedFieldNames =
        childReturnFields.getExplicitlyRequestedFieldNames();
    if (explicitlyRequestedFieldNames != null) {
      for (String fieldName : explicitlyRequestedFieldNames) {
        SchemaField sfield = schema.getFieldOrNull(fieldName);
        if (sfield != null
            && sfield.getType() instanceof DenseVectorField
            && sfield.multiValued()
            && ((DenseVectorField) sfield.getType()).getVectorEncoding() == encoding) {
          multiValuedVectorsFields.add(fieldName);
        }
      }
    }
    return multiValuedVectorsFields;
  }

  private static void addChildrenToParent(
      SolrDocument parent, Map<String, List<SolrDocument>> children) {
    for (Map.Entry<String, List<SolrDocument>> entry : children.entrySet()) {
      addChildrenToParent(parent, entry.getValue(), entry.getKey());
    }
  }

  private static void addChildrenToParent(
      SolrDocument parent, List<SolrDocument> children, String cDocsPath) {
    // if no paths; we do not need to add the child document's relation to its parent document.
    if (cDocsPath.equals(ANON_CHILD_KEY)) {
      parent.addChildDocuments(children);
      return;
    }
    // lookup leaf key for these children using path
    // depending on the label, add to the parent at the right key/label
    String trimmedPath = trimLastPound(cDocsPath);
    // if the child doc's path does not end with #, it is an array(same string is returned by
    // ChildDocTransformer#trimLastPound)
    if (!parent.containsKey(trimmedPath) && (trimmedPath.equals(cDocsPath))) {
      List<SolrDocument> list = new ArrayList<>(children);
      parent.setField(trimmedPath, list);
      return;
    }
    // is single value
    parent.setField(trimmedPath, children.get(0));
  }

  private void addFlatMultiValuedVectorsToParent(
      SolrDocument parent,
      Map<String, List<SolrDocument>> children,
      Set<String> multiValuedVectorFields,
      VectorEncoding encoding) {
    for (String multiValuedVectorField : multiValuedVectorFields) {
      List<SolrDocument> solrDocuments = children.get(multiValuedVectorField);
      if (solrDocuments == null || solrDocuments.isEmpty()) {
        continue;
      }

      List<List<Number>> multiValuedVectors = new ArrayList<>(solrDocuments.size());
      for (SolrDocument singleVectorDocument : solrDocuments) {
        var values = singleVectorDocument.getFieldValues(multiValuedVectorField);
        if (values == null || values.isEmpty()) {
          continue;
        }

        multiValuedVectors.add(extractVector(encoding, values));
      }
      parent.setField(multiValuedVectorField, multiValuedVectors);
    }
  }

  private List<Number> extractVector(VectorEncoding encoding, Collection<Object> values) {
    return switch (encoding) {
      case FLOAT32 -> extractFloatVector(values);
      case BYTE -> extractByteVector(values);
      default ->
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, "Unsupported vector encoding: " + encoding);
    };
  }

  private List<Number> extractFloatVector(Collection<Object> fieldValues) {
    return fieldValues.stream()
        // If field values are Number instances that means they come from the vector values
        // On the other hand, if they are StoredField instances, they come from the stored field
        .map(
            value ->
                value instanceof StoredField storedField
                    ? storedField.numericValue()
                    : (Number) value)
        .toList();
  }

  private List<Number> extractByteVector(Collection<Object> singleVector) {
    if (singleVector.iterator().next() instanceof StoredField storedVector) {
      BytesRef byteVector = storedVector.binaryValue();
      List<Number> extractedVector = new ArrayList<>(byteVector.length);
      for (int i = byteVector.offset; i < byteVector.offset + byteVector.length; i++) {
        extractedVector.add(byteVector.bytes[i]);
      }
      return extractedVector;
    } else {
      // If field values are Number instances that means they come from the vector values
      return singleVector.stream().map(Number.class::cast).<Number>map(Number::byteValue).toList();
    }
  }

  private static String getLastPath(String path) {
    int lastIndexOfPathSepChar = path.lastIndexOf(PATH_SEP_CHAR);
    if (lastIndexOfPathSepChar == -1) {
      return path;
    }
    return path.substring(lastIndexOfPathSepChar + 1);
  }

  private static String trimLastPoundIfArray(String path) {
    // remove index after last pound sign and if there is an array index e.g. toppings#1 -> toppings
    // or return original string if child doc is not in an array ingredients# -> ingredients#
    final int indexOfSepChar = path.lastIndexOf(NUM_SEP_CHAR);
    if (indexOfSepChar == -1) {
      return path;
    }
    int lastIndex = path.length() - 1;
    boolean singleDocVal = indexOfSepChar == lastIndex;
    return singleDocVal ? path : path.substring(0, indexOfSepChar);
  }

  private static String trimLastPound(String path) {
    // remove index after last pound sign and index from e.g. toppings#1 -> toppings
    int lastIndex = path.lastIndexOf('#');
    return lastIndex == -1 ? path : path.substring(0, lastIndex);
  }

  /** Returns the *parent* path for this document. Children of the root will yield null. */
  private static String getParentPath(String currDocPath) {
    // chop off leaf (after last '/')
    // if child of leaf then return null (special value)
    int lastPathIndex = currDocPath.lastIndexOf(PATH_SEP_CHAR);
    return lastPathIndex == -1 ? null : currDocPath.substring(0, lastPathIndex);
  }
}
