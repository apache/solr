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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.IOContext;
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
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.CommitUpdateCommand;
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
  private static final String BASE_CONFIGSET = "cloud-minimal-inplace-updates";
  private static final String CUSTOM_CHAIN_CONFIG = "custom_chain_conf";
  private static final String CUSTOM_CHAIN = "mark-reindexed";
  private static final String CHAIN_FIELD = "reindexed_by";
  private static final String SHARD = "shard1";
  private static final String INPLACE_FIELD = "inplace_updatable_int";
  private static final String UPDATED_DOC_ID = "0";
  private static final int NUM_DOCS = 10;
  private static final int INPLACE_INCREMENT = 100;
  private static final int REPLICATION_TIMEOUT_SECS = 30;
  private static final int OVERWRITTEN_VALUE = 999;
  private static final long MISPLACED_DOC_VERSION = 1234L;

  private static VarHandle segmentInfoMinVersionHandle;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2)
        .addConfig(CONFIG, configset(BASE_CONFIGSET))
        .addConfig(CUSTOM_CHAIN_CONFIG, configsetWithCustomChain())
        .configure();
    segmentInfoMinVersionHandle =
        MethodHandles.privateLookupIn(SegmentInfo.class, MethodHandles.lookup())
            .findVarHandle(SegmentInfo.class, "minVersion", Version.class);
  }

  /**
   * The base configset plus an update chain with a processor after the distributed one, which
   * therefore runs on every replica and not only where a document is first received.
   */
  private static Path configsetWithCustomChain() throws Exception {
    String customChain =
        String.format(
            Locale.ROOT,
            """
        <updateRequestProcessorChain name="%s">
          <processor class="solr.DistributedUpdateProcessorFactory"/>
          <processor class="solr.DefaultValueUpdateProcessorFactory">
            <str name="fieldName">%s</str>
            <str name="value">%s</str>
          </processor>
          <processor class="solr.RunUpdateProcessorFactory"/>
        </updateRequestProcessorChain>
        </config>""",
            CUSTOM_CHAIN,
            CHAIN_FIELD,
            CUSTOM_CHAIN);
    Path source = configset(BASE_CONFIGSET);
    Path copy = createTempDir();
    Files.copy(source.resolve("schema.xml"), copy.resolve("schema.xml"));
    String solrConfig = Files.readString(source.resolve("solrconfig.xml"));
    Files.writeString(copy.resolve("solrconfig.xml"), solrConfig.replace("</config>", customChain));
    return copy;
  }

  @After
  public void restoreUpgradeFactory() {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;
  }

  /**
   * Both replicas hold the same documents in one older segment, with no merges, so their segment
   * layouts are identical. The leader's run re-adds every document and forwards each one, which
   * replaces the follower's older copy by id. The follower's run must commit before it reads, to
   * see those forwarded re-adds; it then finds nothing left and reports 0 passes. Without that
   * commit it would read its stale view, re-send all the documents (which the leader drops as
   * stale), and report 1 pass.
   *
   * <p>0 passes holds only because the layouts match. In general a follower still needs passes for
   * documents that its own merges put into older-stamped segments; see {@link
   * #testFollowerReindexesSegmentsOldOnlyOnFollower}.
   */
  @Test
  public void testFollowerRunAfterLeaderSeesForwardedReAdds() throws Exception {
    final String collection = "leader_then_follower";
    createCollectionWithOldSegments(collection, 2, 0);

    NamedList<Object> rsp = upgradeIndex(leader(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(1, rsp.get("numPasses"));

    NamedList<Object> followerRsp = upgradeIndex(follower(collection));
    assertEquals("UPGRADE_SUCCESSFUL", followerRsp.get("upgradeStatus"));
    assertEquals(0, followerRsp.get("numPasses"));

    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
    assertVersionsMatchAcrossReplicas(collection);
  }

  /**
   * Only the follower holds older-stamped segments, while the leader's copies of the same documents
   * are current. This is the layout left when a follower's own merge combined an older segment with
   * documents written after the binary upgrade: the merged segment takes the oldest {@code
   * minVersion} of its inputs, but the leader still holds those documents in current-format
   * segments, so the leader's run skips them. The follower's run must re-add them itself; each
   * re-add goes to the leader, which checks the version, assigns a new one and forwards it back, so
   * all replicas end up with the same version for every document.
   */
  @Test
  public void testFollowerReindexesSegmentsOldOnlyOnFollower() throws Exception {
    final String collection = "old_only_on_follower";
    createCollectionWithDocs(collection, 2, 0);
    markSegmentsAsPreviousMajor(List.of(follower(collection)));

    NamedList<Object> rsp = upgradeIndex(follower(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(1, rsp.get("numPasses"));

    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
    assertVersionsMatchAcrossReplicas(collection);
  }

  @Test
  public void testInPlaceUpdateDuringFollowerPassIsRetried() throws Exception {
    final String collection = "follower_inplace_retry";
    createCollectionWithDocs(collection, 2, 0);
    markSegmentsAsPreviousMajor(List.of(follower(collection)));
    beforePass(pass -> pass == 1, () -> incrementInPlace(collection));

    NamedList<Object> rsp = upgradeIndex(follower(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(2, rsp.get("numPasses"));

    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
    assertInPlaceUpdatePreserved(collection);
  }

  @Test
  public void testConcurrentDeletesAndOverwriteWin() throws Exception {
    final String collection = "concurrent_writes";
    createCollectionWithOldSegments(collection, 2, 0);
    beforePass(
        pass -> pass == 1,
        () -> {
          cluster.getSolrClient().deleteByQuery(collection, "id:1");
          cluster.getSolrClient().deleteById(collection, "2");
          SolrInputDocument overwrite = new SolrInputDocument();
          overwrite.setField("id", "3");
          overwrite.setField(INPLACE_FIELD, OVERWRITTEN_VALUE);
          cluster.getSolrClient().add(collection, overwrite);
        });

    NamedList<Object> rsp = upgradeIndex(leader(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));

    cluster.getSolrClient().commit(collection);
    for (Replica replica : replicas(collection)) {
      assertEquals(replica.getCoreName(), NUM_DOCS - 2, numDocs(replica));
      assertEquals(0, query(replica, "id:1").getResults().getNumFound());
      assertEquals(0, query(replica, "id:2").getResults().getNumFound());
      assertEquals(OVERWRITTEN_VALUE, inPlaceFieldValue(replica, "3"));
      assertEquals(Boolean.TRUE, upgradeIndex(replica, "checkOnly", "true").get("indexUpgraded"));
    }
  }

  @Test
  public void testDocumentInWrongShardIsRejected() throws Exception {
    final String collection = "wrong_shard";
    CollectionAdminRequest.createCollection(collection, CONFIG, 2, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 2, 2);
    DocCollection state = getCollectionState(collection);

    // Write a document straight into the core of the shard its id does not route to.
    final String id = "misplaced";
    String routedShard =
        state
            .getRouter()
            .getTargetSlice(id, null, null, new ModifiableSolrParams(), state)
            .getName();
    String otherShard = "shard1".equals(routedShard) ? "shard2" : "shard1";
    Replica wrongLeader = cluster.getZkStateReader().getLeaderRetry(collection, otherShard);
    try (SolrCore core =
        cluster
            .getReplicaJetty(wrongLeader)
            .getCoreContainer()
            .getCore(wrongLeader.getCoreName())) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.setField("id", id);
      doc.setField("_version_", MISPLACED_DOC_VERSION);
      try (SolrQueryRequestBase req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
        AddUpdateCommand cmd = new AddUpdateCommand(req);
        cmd.solrDoc = doc;
        cmd.setVersion(MISPLACED_DOC_VERSION);
        core.getUpdateHandler().addDoc(cmd);
        core.getUpdateHandler().commit(new CommitUpdateCommand(req, false));
      }
    }
    markSegmentsAsPreviousMajor(List.of(wrongLeader));

    SolrException e = expectThrows(SolrException.class, () -> upgradeIndex(wrongLeader));
    assertThat(e.getMessage(), containsString("does not match the collection's document routing"));
  }

  @Test
  public void testInPlaceUpdateDuringPassIsRetriedInNextPass() throws Exception {
    final String collection = "inplace_retry";
    createCollectionWithOldSegments(collection, 2, 0);
    beforePass(pass -> pass == 1, () -> incrementInPlace(collection));

    NamedList<Object> rsp = upgradeIndex(leader(collection));
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(2, rsp.get("numPasses"));

    cluster.getSolrClient().commit(collection);
    assertAllReplicasUpgraded(collection);
    assertInPlaceUpdatePreserved(collection);
  }

  @Test
  public void testPassWithoutProgressFails() throws Exception {
    final String collection = "no_progress";
    createCollectionWithOldSegments(collection, 1, 0);
    beforePass(pass -> true, () -> incrementInPlace(collection));

    SolrException e = expectThrows(SolrException.class, () -> upgradeIndex(leader(collection)));
    assertThat(e.getMessage(), containsString("made no progress in pass 2"));
  }

  @Test
  public void testMaxPassesExceededFails() throws Exception {
    final String collection = "max_passes";
    createCollectionWithOldSegments(collection, 1, 0);
    beforePass(pass -> pass == 1, () -> incrementInPlace(collection));

    SolrException e =
        expectThrows(SolrException.class, () -> upgradeIndex(leader(collection), "maxPasses", "1"));
    assertThat(e.getMessage(), containsString("maxPasses=1"));
  }

  @Test
  public void testPullReplicaCannotReindexButCanBeChecked() throws Exception {
    final String collection = "pull_guard";
    createCollectionWithOldSegments(collection, 1, 1);
    Replica pull = pullReplica(collection);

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
  public void testRequestedUpdateChainRunsOnAllReplicas() throws Exception {
    final String collection = "custom_chain";
    createCollectionWithDocs(collection, CUSTOM_CHAIN_CONFIG, 2, 0);
    markSegmentsAsPreviousMajor(collection);

    NamedList<Object> rsp = upgradeIndex(leader(collection), "update.chain", CUSTOM_CHAIN);
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));

    cluster.getSolrClient().commit(collection);
    for (Replica replica : replicas(collection)) {
      assertEquals(
          replica.getCoreName(),
          NUM_DOCS,
          query(replica, CHAIN_FIELD + ":" + CUSTOM_CHAIN).getResults().getNumFound());
    }
  }

  /**
   * After a soft commit, the follower's searcher no longer has the older segment, because the
   * leader's re-adds replaced all its documents, but the follower's last commit still does.
   */
  @Test
  public void testIndexIsNotUpgradedUntilCommitted() throws Exception {
    final String collection = "soft_commit";
    createCollectionWithOldSegments(collection, 2, 0);
    Replica follower = follower(collection);
    persistSegmentMinVersions(follower);
    assertEquals("UPGRADE_SUCCESSFUL", upgradeIndex(leader(collection)).get("upgradeStatus"));
    softCommit(follower);

    NamedList<Object> rsp = upgradeIndex(follower, "checkOnly", "true");
    assertEquals("UPGRADE_NEEDED", rsp.get("upgradeStatus"));
    assertEquals(Boolean.FALSE, rsp.get("indexUpgraded"));

    rsp = upgradeIndex(follower);
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(0, rsp.get("numPasses"));
    assertAllReplicasUpgraded(collection);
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
    createCollectionWithDocs(collection, CONFIG, numNrt, numPull);
  }

  private void createCollectionWithDocs(String collection, String config, int numNrt, int numPull)
      throws Exception {
    CollectionAdminRequest.createCollection(collection, config, 1, numNrt, 0, numPull)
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
      Replica pull = pullReplica(collection);
      new TimeOut(REPLICATION_TIMEOUT_SECS, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor("PULL replica did not replicate the documents", () -> numDocs(pull) == NUM_DOCS);
    }
  }

  /** Simulates an index written by the previous Lucene major version on every replica. */
  private void markSegmentsAsPreviousMajor(String collection) {
    markSegmentsAsPreviousMajor(replicas(collection));
  }

  private void markSegmentsAsPreviousMajor(List<Replica> replicas) {
    Version previousMajor = Version.fromBits(Version.LATEST.major - 1, 0, 0);
    for (Replica replica : replicas) {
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

  /**
   * Rewrites the segment info files of a replica, so that its last commit reports the versions set
   * by {@link #markSegmentsAsPreviousMajor}, which otherwise only exist in memory.
   */
  private void persistSegmentMinVersions(Replica replica) throws Exception {
    try (SolrCore core =
        cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName())) {
      core.withSearcher(
          searcher -> {
            for (LeafReaderContext ctx : searcher.getTopReaderContext().leaves()) {
              SegmentInfo info =
                  ((SegmentReader) FilterLeafReader.unwrap(ctx.reader())).getSegmentInfo().info;
              info.dir.deleteFile(IndexFileNames.segmentFileName(info.name, "", "si"));
              info.getCodec().segmentInfoFormat().write(info.dir, info, IOContext.DEFAULT);
            }
            return null;
          });
    }
  }

  private void softCommit(Replica replica) throws Exception {
    try (SolrCore core =
            cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName());
        SolrQueryRequestBase req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      CommitUpdateCommand cmd = new CommitUpdateCommand(req, false);
      cmd.softCommit = true;
      core.getUpdateHandler().commit(cmd);
    }
  }

  /** Runs {@code action} at the start of each upgrade pass that {@code onPass} matches. */
  private void beforePass(IntPredicate onPass, ThrowingRunnable action) {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY =
        (coreContainer, asyncTracker, req, rsp) ->
            new UpgradeCoreIndex(coreContainer, asyncTracker, req, rsp) {
              @Override
              protected void beforeReindexPass(SolrCore core, int pass) {
                if (!onPass.test(pass)) {
                  return;
                }
                try {
                  action.run();
                } catch (Throwable t) {
                  throw new RuntimeException(t);
                }
              }
            };
  }

  private void incrementInPlace(String collection) throws Exception {
    SolrInputDocument doc = new SolrInputDocument();
    doc.setField("id", UPDATED_DOC_ID);
    doc.setField(INPLACE_FIELD, Map.of("inc", INPLACE_INCREMENT));
    cluster.getSolrClient().add(collection, doc);
  }

  /** The concurrent in-place update was not overwritten by the stale re-add of the first pass. */
  private void assertInPlaceUpdatePreserved(String collection) {
    for (Replica replica : replicas(collection)) {
      assertEquals(
          Integer.parseInt(UPDATED_DOC_ID) + INPLACE_INCREMENT,
          inPlaceFieldValue(replica, UPDATED_DOC_ID));
    }
  }

  /** Every re-add got its version from the leader, so all replicas agree on each document. */
  private void assertVersionsMatchAcrossReplicas(String collection) {
    List<Replica> replicas = replicas(collection);
    for (int i = 0; i < NUM_DOCS; i++) {
      String id = Integer.toString(i);
      Object expected = query(replicas.get(0), "id:" + id).getResults().get(0).get("_version_");
      for (Replica replica : replicas) {
        assertEquals(
            replica.getCoreName() + " id=" + id,
            expected,
            query(replica, "id:" + id).getResults().get(0).get("_version_"));
      }
    }
  }

  private List<Replica> replicas(String collection) {
    return new ArrayList<>(getCollectionState(collection).getSlice(SHARD).getReplicas());
  }

  private Replica follower(String collection) throws Exception {
    Replica leader = leader(collection);
    for (Replica replica : getCollectionState(collection).getSlice(SHARD).getReplicas()) {
      if (replica.getType() == Replica.Type.NRT && !replica.getName().equals(leader.getName())) {
        return replica;
      }
    }
    throw new AssertionError("No NRT follower in " + collection);
  }

  private Replica pullReplica(String collection) {
    return getCollectionState(collection)
        .getSlice(SHARD)
        .getReplicas(EnumSet.of(Replica.Type.PULL))
        .get(0);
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
              .add("fl", "id,_version_," + INPLACE_FIELD)
              .add("distrib", "false"));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
