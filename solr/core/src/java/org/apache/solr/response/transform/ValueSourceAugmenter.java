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

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.internal.hppc.IntFloatHashMap;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.queries.function.FunctionValues;
import org.apache.lucene.queries.function.ValueSource;
import org.apache.lucene.search.Scorable;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.response.ResultContext;
import org.apache.solr.search.DocIterationInfo;
import org.apache.solr.search.QParser;
import org.apache.solr.search.SolrIndexSearcher;

/**
 * Adds the value of a {@link ValueSource} (e.g. a function query in {@code fl}) to each document.
 *
 * <p>Values for up to {@code preFetchDocs} (default 1000) documents of the {@code DocList} are
 * computed up front in docid order; any others are computed on demand.
 *
 * @since solr 4.0
 */
public class ValueSourceAugmenter extends DocTransformer {
  private static final Object NULL_SENTINEL = new Object();
  private static final String PREFETCH_DOCS_PARAM = "preFetchDocs";
  private static final int DEFAULT_MAX_PREFETCH_SIZE = 1000;
  public final String name;
  public final QParser qparser;
  public final ValueSource valueSource;
  private final int maxPrefetchSize;

  public ValueSourceAugmenter(String name, QParser qparser, ValueSource valueSource) {
    this.name = name;
    this.qparser = qparser;
    this.valueSource = valueSource;
    this.maxPrefetchSize = parseMaxPrefetchSize(qparser);
  }

  private static int parseMaxPrefetchSize(QParser qparser) {
    if (qparser == null) {
      return DEFAULT_MAX_PREFETCH_SIZE;
    }
    SolrParams params = SolrParams.wrapDefaults(qparser.getLocalParams(), qparser.getParams());
    int value = params.getInt(PREFETCH_DOCS_PARAM, DEFAULT_MAX_PREFETCH_SIZE);
    if (value < 0) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          PREFETCH_DOCS_PARAM + " must be non-negative: " + value);
    }
    return value;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public void setContext(ResultContext context) {
    cachedValuesById = null; // drop any values cached against a previous context/searcher
    super.setContext(context);
    int docid = -1; // the doc being prefetched, named in the error message
    try {
      searcher = context.getSearcher();
      readerContexts = searcher.getIndexReader().leaves();
      fcontext = ValueSource.newContext(searcher);
      this.valueSource.createWeight(fcontext, searcher);
      final var docList = context.getDocList();
      final int prefetchSize = docList == null ? 0 : Math.min(docList.size(), maxPrefetchSize);
      if (prefetchSize == 0) {
        return;
      }

      // Check if scores are wanted and initialize the Scorable if so
      final MutableScorable scorable; // stored in fcontext (when not null)
      final IntFloatHashMap docToScoreMap;
      if (context.wantsScores()) { // TODO switch to ValueSource.needsScores once it exists
        docToScoreMap = new IntFloatHashMap(prefetchSize);
        scorable =
            new MutableScorable() {
              @Override
              public float score() throws IOException {
                return docToScoreMap.get(docBase + localDocId);
              }
            };
        fcontext.put("scorer", scorable);
      } else {
        scorable = null;
        docToScoreMap = null;
      }

      // Get the IDs and scores
      final int[] ids = new int[prefetchSize];
      int i = 0;
      var iter = docList.iterator();
      while (iter.hasNext() && i < prefetchSize) {
        ids[i] = iter.nextDoc();
        if (docToScoreMap != null) {
          docToScoreMap.put(ids[i], iter.score());
        }
        i++;
      }
      Arrays.sort(ids);

      // Get the values in docId order.  Store in cachedValuesById
      cachedValuesById = new IntObjectHashMap<>(ids.length);
      FunctionValues values = null;
      int docBase = -1;
      int nextDocBase = 0; // i.e. this segment's maxDoc
      for (int id : ids) {
        docid = id;
        if (docid >= nextDocBase) {
          int idx = ReaderUtil.subIndex(docid, readerContexts);
          LeafReaderContext rcontext = readerContexts.get(idx);
          docBase = rcontext.docBase;
          nextDocBase = docBase + rcontext.reader().maxDoc();
          values = valueSource.getValues(fcontext, rcontext);
        }

        int localId = docid - docBase;

        if (scorable != null) {
          scorable.docBase = docBase;
          scorable.localDocId = localId;
        }
        var value = values.objectVal(localId); // note: might use the Scorable

        cachedValuesById.put(docid, value != null ? value : NULL_SENTINEL);
      }
      fcontext.remove("scorer"); // remove ours; it was there only for prefetching
    } catch (IOException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          (docid < 0 ? "exception" : "exception at docid " + docid)
              + " for valuesource "
              + valueSource,
          e);
    }
  }

  Map<Object, Object> fcontext;
  SolrIndexSearcher searcher;
  List<LeafReaderContext> readerContexts;
  IntObjectHashMap<Object> cachedValuesById;

  @Override
  public void transform(SolrDocument doc, int docid, DocIterationInfo docIterationInfo) {
    Object cacheValue = (cachedValuesById != null) ? cachedValuesById.get(docid) : null;
    if (cacheValue != null) {
      setValue(doc, cacheValue != NULL_SENTINEL ? cacheValue : null);
    } else {
      // Fallback to on-demand calculation for documents not in the pre-calculated set, RTG use case
      try {
        int idx = ReaderUtil.subIndex(docid, readerContexts);
        LeafReaderContext rcontext = readerContexts.get(idx);
        int localId = docid - rcontext.docBase;

        if (context.wantsScores() && docIterationInfo != null) {
          fcontext.put("scorer", new ScoreAndDoc(localId, docIterationInfo.score()));
        }

        FunctionValues values = valueSource.getValues(fcontext, rcontext);
        setValue(doc, values.objectVal(localId));
      } catch (IOException e) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "exception at docid " + docid + " for valuesource " + valueSource,
            e);
      }
    }
  }

  @Override
  public void transform(SolrDocument doc, int docid) {
    transform(doc, docid, null);
  }

  private abstract static class MutableScorable extends Scorable {

    int docBase;
    int localDocId;

    @Override
    public int docID() {
      return localDocId;
    }
  }

  /** Always returns true */
  @Override
  public boolean needsSolrIndexSearcher() {
    return true;
  }

  protected void setValue(SolrDocument doc, Object val) {
    if (val != null) {
      doc.setField(name, val);
    }
  }

  /** Fake scorer for a single document */
  protected static class ScoreAndDoc extends Scorable {
    final int docid;
    final float score;

    ScoreAndDoc(int docid, float score) {
      this.docid = docid;
      this.score = score;
    }

    @Override
    public int docID() {
      return docid;
    }

    @Override
    public float score() throws IOException {
      return score;
    }
  }
}
