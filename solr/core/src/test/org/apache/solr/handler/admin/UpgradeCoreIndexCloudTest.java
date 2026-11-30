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
package org.apache.solr.handler.admin;

import static org.hamcrest.CoreMatchers.containsString;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.util.Version;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.SolrCore;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.util.RefCounted;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests the CoreAdmin UPGRADEINDEX action in SolrCloud, where re-adds go through the distributed
 * update path and the shard leader arbitrates versions.
 */
public class UpgradeCoreIndexCloudTest extends SolrCloudTestCase {
  private static final String CONFIG = "conf";
  private static final String SHARD = "shard1";
  private static final String INPLACE_FIELD = "inplace_updatable_int";
  private static final String UPDATED_DOC_ID = "0";
  private static final int NUM_DOCS = 10;
  private static final int INPLACE_INCREMENT = 100;
  private static final int REPLICATION_TIMEOUT_SECS = 30;

  private static VarHandle segmentInfoMinVersionHandle;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig(CONFIG, configset("cloud-minimal-inplace-updates")).configure();
    segmentInfoMinVersionHandle =
        MethodHandles.privateLookupIn(SegmentInfo.class, MethodHandles.lookup())
            .findVarHandle(SegmentInfo.class, "minVersion", Version.class);
  }

  @After
  public void restoreUpgradeFactory() {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;
  }

  @Test
  public void testLeaderUpgradeAlsoUpgradesNrtFollower() throws Exception {
    final String collection = "leader_upgrade";
    createCollectionWithOldSegments(collection, 2, 0);

    NamedList<Object> rsp = upgradeIndex(leader(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(1, rsp.get("numPasses"));

    // The leader forwarded every re-add, which deleted the older copies on the follower too.
    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
  }

  @Test
  public void testInPlaceUpdateDuringPassIsRetriedInNextPass() throws Exception {
    final String collection = "inplace_retry";
    createCollectionWithOldSegments(collection, 2, 0);
    updateInPlaceBeforePass(collection, pass -> pass == 1);

    NamedList<Object> rsp = upgradeIndex(leader(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(2, rsp.get("numPasses"));

    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
    // The concurrent in-place update was not overwritten by the stale re-add from pass 1.
    for (Replica replica : getCollectionState(collection).getSlice(SHARD).getReplicas()) {
      assertEquals(
          Integer.parseInt(UPDATED_DOC_ID) + INPLACE_INCREMENT,
          inPlaceFieldValue(replica, UPDATED_DOC_ID));
    }
  }

  @Test
  public void testPassWithoutProgressFails() throws Exception {
    final String collection = "no_progress";
    createCollectionWithOldSegments(collection, 1, 0);
    updateInPlaceBeforePass(collection, pass -> true);

    SolrException e = expectThrows(SolrException.class, () -> upgradeIndex(leader(collection)));
    assertThat(e.getMessage(), containsString("made no progress in pass 2"));
  }

  @Test
  public void testMaxPassesExceededFails() throws Exception {
    final String collection = "max_passes";
    createCollectionWithOldSegments(collection, 1, 0);
    updateInPlaceBeforePass(collection, pass -> pass == 1);

    SolrException e =
        expectThrows(SolrException.class, () -> upgradeIndex(leader(collection), "maxPasses", "1"));
    assertThat(e.getMessage(), containsString("maxPasses=1"));
  }

  @Test
  public void testPullReplicaCannotReindexButCanBeChecked() throws Exception {
    final String collection = "pull_guard";
    createCollectionWithOldSegments(collection, 1, 1);
    Replica pull =
        getCollectionState(collection)
            .getSlice(SHARD)
            .getReplicas(EnumSet.of(Replica.Type.PULL))
            .get(0);

    SolrException e = expectThrows(SolrException.class, () -> upgradeIndex(pull));
    assertThat(e.getMessage(), containsString("is a PULL replica"));
    e =
        expectThrows(
            SolrException.class, () -> upgradeIndex(pull, "latestVersionMergePolicy", "enable"));
    assertThat(e.getMessage(), containsString("is a PULL replica"));

    NamedList<Object> rsp = upgradeIndex(pull, "checkOnly", "true");
    assertEquals("UPGRADE_NEEDED", rsp.get("upgradeStatus"));
  }

  @Test
  public void testReadOnlyCollectionIsRejected() throws Exception {
    final String collection = "read_only";
    createCollectionWithDocs(collection, 1, 0);
    // Setting readOnly reloads the cores, so mark the segments afterwards.
    CollectionAdminRequest.modifyCollection(collection, Map.of("readOnly", true))
        .process(cluster.getSolrClient());
    waitForState("collection did not become read-only", collection, DocCollection::isReadOnly);
    markSegmentsAsPreviousMajor(collection);

    SolrException e = expectThrows(SolrException.class, () -> upgradeIndex(leader(collection)));
    assertThat(e.getMessage(), containsString("read-only"));
  }

  private void createCollectionWithOldSegments(String collection, int numNrt, int numPull)
      throws Exception {
    createCollectionWithDocs(collection, numNrt, numPull);
    markSegmentsAsPreviousMajor(collection);
  }

  private void createCollectionWithDocs(String collection, int numNrt, int numPull)
      throws Exception {
    CollectionAdminRequest.createCollection(collection, CONFIG, 1, numNrt, 0, numPull)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, numNrt + numPull);

    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < NUM_DOCS; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.setField("id", Integer.toString(i));
      doc.setField(INPLACE_FIELD, i);
      docs.add(doc);
    }
    cluster.getSolrClient().add(collection, docs);
    cluster.getSolrClient().commit(collection);
    if (numPull > 0) {
      Replica pull =
          getCollectionState(collection)
              .getSlice(SHARD)
              .getReplicas(EnumSet.of(Replica.Type.PULL))
              .get(0);
      new TimeOut(REPLICATION_TIMEOUT_SECS, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor("PULL replica did not replicate the documents", () -> numDocs(pull) == NUM_DOCS);
    }
  }

  /** Simulates an index written by the previous Lucene major version on every replica. */
  private void markSegmentsAsPreviousMajor(String collection) {
    Version previousMajor = Version.fromBits(Version.LATEST.major - 1, 0, 0);
    for (Replica replica : getCollectionState(collection).getSlice(SHARD).getReplicas()) {
      try (SolrCore core =
          cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName())) {
        RefCounted<SolrIndexSearcher> searcherRef = core.getSearcher();
        try {
          for (LeafReaderContext ctx : searcherRef.get().getTopReaderContext().leaves()) {
            SegmentReader reader = (SegmentReader) FilterLeafReader.unwrap(ctx.reader());
            segmentInfoMinVersionHandle.set(reader.getSegmentInfo().info, previousMajor);
          }
        } finally {
          searcherRef.decref();
        }
      }
    }
  }

  /** Makes the leader's upgrade update {@link #UPDATED_DOC_ID} in place before matching passes. */
  private void updateInPlaceBeforePass(String collection, IntPredicate onPass) {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY =
        (coreContainer, asyncTracker, req, rsp) ->
            new UpgradeCoreIndex(coreContainer, asyncTracker, req, rsp) {
              @Override
              protected void beforeReindexPass(SolrCore core, int pass) {
                if (!onPass.test(pass)) {
                  return;
                }
                SolrInputDocument doc = new SolrInputDocument();
                doc.setField("id", UPDATED_DOC_ID);
                doc.setField(INPLACE_FIELD, Map.of("inc", INPLACE_INCREMENT));
                try {
                  cluster.getSolrClient().add(collection, doc);
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              }
            };
  }

  private Replica leader(String collection) throws Exception {
    return cluster.getZkStateReader().getLeaderRetry(collection, SHARD);
  }

  private NamedList<Object> upgradeIndex(Replica replica, String... params) throws Exception {
    ModifiableSolrParams requestParams = new ModifiableSolrParams();
    requestParams.set(
        CoreAdminParams.ACTION, CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString());
    requestParams.set(CoreAdminParams.CORE, replica.getCoreName());
    for (int i = 0; i < params.length; i += 2) {
      requestParams.set(params[i], params[i + 1]);
    }
    return cluster
        .getReplicaJetty(replica)
        .getSolrClient()
        .request(
            new GenericSolrRequest(
                SolrRequest.METHOD.GET,
                "/admin/cores",
                SolrRequest.SolrRequestType.ADMIN,
                requestParams));
  }

  private void assertAllReplicasUpgraded(String collection) throws Exception {
    for (Replica replica : getCollectionState(collection).getSlice(SHARD).getReplicas()) {
      NamedList<Object> rsp = upgradeIndex(replica, "checkOnly", "true");
      assertEquals(replica.getCoreName(), Boolean.TRUE, rsp.get("indexUpgraded"));
      assertEquals(replica.getCoreName(), NUM_DOCS, numDocs(replica));
    }
  }

  private long numDocs(Replica replica) {
    return query(replica, "*:*").getResults().getNumFound();
  }

  private int inPlaceFieldValue(Replica replica, String id) {
    SolrDocument doc = query(replica, "id:" + id).getResults().get(0);
    return ((Number) doc.getFieldValue(INPLACE_FIELD)).intValue();
  }

  private QueryResponse query(Replica replica, String q) {
    JettySolrRunner jetty = cluster.getReplicaJetty(replica);
    try (var client = jetty.newSolrClient(replica.getCoreName())) {
      return client.query(
          new ModifiableSolrParams()
              .add("q", q)
              .add("fl", "id," + INPLACE_FIELD)
              .add("distrib", "false"));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
