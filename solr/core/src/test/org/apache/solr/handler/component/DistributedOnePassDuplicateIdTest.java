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
package org.apache.solr.handler.component;

import java.util.ArrayList;
import java.util.List;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.params.ShardParams;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A distributed query where the same id is indexed on two shards with different scores. The merge
 * keeps one copy per id; the returned document must be that copy, whether or not the query runs in
 * one pass.
 */
public class DistributedOnePassDuplicateIdTest extends SolrCloudTestCase {

  private static final String COLLECTION = "onepass_dup";
  private static final String DUP_ID = "dup";

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();

    CollectionAdminRequest.createCollectionWithImplicitRouter(COLLECTION, "conf", "a,b", 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 2, 2);

    // rank_s is the score each copy gets from the query below.
    index("a", DUP_ID, 9);
    index("b", DUP_ID, 1);
    for (int rank = 2; rank <= 8; rank++) {
      index(rank % 2 == 0 ? "a" : "b", "d" + rank, rank);
    }
    cluster.getSolrClient().commit(COLLECTION);
  }

  private static void index(String shard, String id, int rank) throws Exception {
    UpdateRequest req = new UpdateRequest();
    req.add(sdoc("id", id, "rank_s", Integer.toString(rank)));
    req.setParam(ShardParams._ROUTE_, shard);
    req.process(cluster.getSolrClient(), COLLECTION);
  }

  private static String rankQuery() {
    List<String> clauses = new ArrayList<>();
    for (int rank = 1; rank <= 9; rank++) {
      clauses.add("rank_s:" + rank + "^=" + rank);
    }
    return String.join(" ", clauses);
  }

  @Test
  public void testIdAndScoreOnePass() throws Exception {
    assertRankedCopyReturned(query("fl", "id,score"), false);
  }

  @Test
  public void testDistribSinglePass() throws Exception {
    assertRankedCopyReturned(
        query("fl", "id,score,rank_s", ShardParams.DISTRIB_SINGLE_PASS, "true"), true);
  }

  @Test
  public void testTwoPass() throws Exception {
    assertRankedCopyReturned(query("fl", "id,score,rank_s"), true);
  }

  private static SolrDocumentList query(String... extra) throws Exception {
    String[] base = {"q", rankQuery(), "rows", "10", "shards.tolerant", "false"};
    String[] all = new String[base.length + extra.length];
    System.arraycopy(base, 0, all, 0, base.length);
    System.arraycopy(extra, 0, all, base.length, extra.length);
    QueryResponse rsp = cluster.getSolrClient().query(COLLECTION, params(all));
    return rsp.getResults();
  }

  private static void assertRankedCopyReturned(SolrDocumentList docs, boolean checkFields) {
    assertEquals(docs.toString(), 8, docs.size());
    float previous = Float.MAX_VALUE;
    int dupCount = 0;
    for (SolrDocument doc : docs) {
      float score = ((Number) doc.getFieldValue("score")).floatValue();
      assertTrue("results not sorted by score: " + docs, score <= previous);
      previous = score;
      if (checkFields) {
        assertEquals(
            "fields and score come from different copies: " + doc,
            Float.parseFloat((String) doc.getFirstValue("rank_s")),
            score,
            0f);
      }
      if (DUP_ID.equals(doc.getFieldValue("id"))) {
        dupCount++;
        assertTrue("unexpected score for " + doc, score == 9f || score == 1f);
      }
    }
    assertEquals(docs.toString(), 1, dupCount);
  }
}
