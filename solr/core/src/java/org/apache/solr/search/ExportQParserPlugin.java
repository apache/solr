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
package org.apache.solr.search;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.handler.component.MergeStrategy;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestInfo;

public class ExportQParserPlugin extends QParserPlugin {

  public static final String NAME = "xport";

  @Override
  public QParser createParser(
      String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest request) {
    return new ExportQParser(qstr, localParams, params, request);
  }

  public static class ExportQParser extends QParser {

    public ExportQParser(
        String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest request) {
      super(qstr, localParams, params, request);
    }

    @Override
    public Query parse() throws SyntaxError {
      try {
        return new ExportQuery(localParams, params, req);
      } catch (Exception e) {
        throw new SyntaxError(e.getMessage(), e);
      }
    }
  }

  public static class ExportQuery extends RankQuery {
    private Query mainQuery;
    private Object id;

    @Override
    public RankQuery clone() {
      ExportQuery clone = new ExportQuery();
      clone.id = id;
      return clone;
    }

    @Override
    public RankQuery wrap(Query mainQuery) {
      this.mainQuery = mainQuery;
      return this;
    }

    @Override
    public MergeStrategy getMergeStrategy() {
      return null;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
        throws IOException {
      return mainQuery.createWeight(searcher, scoreMode, boost);
    }

    @Override
    public Query rewrite(IndexSearcher searcher) throws IOException {
      Query q = mainQuery.rewrite(searcher);
      if (q.equals(mainQuery)) {
        return super.rewrite(searcher);
      } else {
        return clone().wrap(q);
      }
    }

    @Override
    public TopDocsCollector<? extends ScoreDoc> getTopDocsCollector(
        int len, QueryCommand cmd, IndexSearcher searcher) throws IOException {
      return new ExportCollector(id, searcher.getTopReaderContext().leaves());
    }

    @Override
    public int hashCode() {
      return classHash() + 31 * id.hashCode() + 31 * Objects.hash(mainQuery);
    }

    @Override
    public boolean equals(Object other) {
      return sameClassAs(other) && equalsTo(getClass().cast(other));
    }

    private boolean equalsTo(ExportQuery other) {
      return Objects.equals(id, other.id) && Objects.equals(mainQuery, other.mainQuery);
    }

    @Override
    public String toString(String s) {
      return s;
    }

    @Override
    public void visit(QueryVisitor visitor) {
      visitor.visitLeaf(this);
    }

    public ExportQuery() {}

    public ExportQuery(SolrParams localParams, SolrParams params, SolrQueryRequest request)
        throws IOException {
      id = new Object();
    }
  }

  /**
   * Collects the matching documents as one bitset per leaf, and puts them in the request context. A
   * multi-threaded search uses one collector per slice, and their results are combined there.
   */
  private static class ExportCollector extends TopDocsCollector<ScoreDoc> {

    private final Object queryId;
    private final List<LeafReaderContext> leaves;
    private final FixedBitSet[] sets; // null for leaves that this collector did not visit

    public ExportCollector(Object queryId, List<LeafReaderContext> leaves) {
      super(null);
      this.queryId = queryId;
      this.leaves = leaves;
      this.sets = new FixedBitSet[leaves.size()];
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
      final FixedBitSet set = new FixedBitSet(context.reader().maxDoc());
      this.sets[context.ord] = set;
      return new LeafCollector() {

        @Override
        public void setScorer(Scorable scorer) throws IOException {}

        @Override
        public void collect(int docId) throws IOException {
          ++totalHits;
          set.set(docId);
        }
      };
    }

    /** Returns the first matches in index order. */
    private ScoreDoc[] getScoreDocs(int howMany) {
      ScoreDoc[] docs = new ScoreDoc[Math.min(totalHits, howMany)];
      int count = 0;
      for (int ord = 0; ord < sets.length && count < docs.length; ord++) {
        if (sets[ord] == null) {
          continue;
        }
        BitSetIterator matches = new BitSetIterator(sets[ord], 0);
        int doc;
        while (count < docs.length && (doc = matches.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          docs[count++] = new ScoreDoc(leaves.get(ord).docBase + doc, 0);
        }
      }
      return docs;
    }

    /** Adds the matches of this collector to those of the other slices, if there are any. */
    private void addToContext(Map<Object, Object> context) {
      if (!queryId.equals(context.put("exportQueryId", queryId))) {
        // the first slice of this search, drop the results of an earlier one
        context.put("export", new FixedBitSet[sets.length]);
        context.put("totalHits", 0);
      }
      FixedBitSet[] allSets = (FixedBitSet[]) context.get("export");
      int allHits = (Integer) context.get("totalHits");
      for (int ord = 0; ord < sets.length; ord++) {
        if (sets[ord] == null) {
          continue;
        }
        if (allSets[ord] == null) {
          allSets[ord] = sets[ord];
        } else {
          allHits -= allSets[ord].cardinality();
          allSets[ord].or(sets[ord]);
        }
        allHits += allSets[ord].cardinality();
      }
      context.put("totalHits", allHits);
    }

    @Override
    public TopDocs topDocs(int start, int howMany) {
      SolrRequestInfo info = SolrRequestInfo.getRequestInfo();

      SolrQueryRequest req = null;
      if (info != null && ((req = info.getReq()) != null)) {
        addToContext(req.getContext());
      }

      ScoreDoc[] scoreDocs = getScoreDocs(howMany);
      assert scoreDocs.length <= totalHits;
      return new TopDocs(new TotalHits(totalHits, totalHitsRelation), scoreDocs);
    }

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }
  }
}
