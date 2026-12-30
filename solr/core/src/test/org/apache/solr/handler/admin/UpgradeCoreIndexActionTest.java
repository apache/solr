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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.Version;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CommonAdminParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.apache.solr.index.LatestVersionMergePolicy;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.util.RefCounted;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class UpgradeCoreIndexActionTest extends SolrTestCaseJ4 {
  private static final int DOCS_PER_SEGMENT = 3;
  private static final String DV_FIELD = "dvonly_i_dvo";
  private static final String UPDATE_LOG_PROP = "enable.update.log";

  private static VarHandle segmentInfoMinVersionHandle;

  @BeforeClass
  public static void beforeClass() throws Exception {
    initCoreWithUpdateLog(true);
    segmentInfoMinVersionHandle =
        MethodHandles.privateLookupIn(SegmentInfo.class, MethodHandles.lookup())
            .findVarHandle(SegmentInfo.class, "minVersion", Version.class);
  }

  private static void initCoreWithUpdateLog(boolean enabled) throws Exception {
    System.setProperty(UPDATE_LOG_PROP, Boolean.toString(enabled));
    initCore("solrconfig-nomergepolicyfactory.xml", "schema.xml");
  }

  @Before
  public void resetIndex() {
    assertU(delQ("*:*"));
    assertU(commit("openSearcher", "true"));
  }

  @Test
  public void testUpgradeCoreIndexSelectiveReindexDeletesOldSegments() throws Exception {
    final SolrCore core = h.getCore();
    final String coreName = core.getName();

    final SegmentLayout layout = buildThreeSegments(coreName);
    final Version simulatedOldMinVersion = Version.fromBits(Version.LATEST.major - 1, 0, 0);

    // Simulate:
    // - seg1: "pure 9x" (minVersion=9)
    // - seg2: "pure 10x" (minVersion=10)
    // - seg3: "minVersion 9x, version 10x" (merged segment; minVersion=9)
    setMinVersionForSegments(core, Set.of(layout.seg1, layout.seg3), simulatedOldMinVersion);

    final Set<String> segmentsBeforeUpgrade = listSegmentNames(core);

    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      admin.handleRequestBody(
          req(
              CoreAdminParams.ACTION,
              CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
              CoreAdminParams.CORE,
              coreName),
          resp);

      assertNull("Unexpected exception: " + resp.getException(), resp.getException());
      assertEquals(coreName, resp.getValues().get("core"));
      assertEquals(2, resp.getValues().get("numSegmentsEligibleForUpgrade"));
      assertEquals(2, resp.getValues().get("numSegmentsUpgraded"));
      assertEquals("UPGRADE_SUCCESSFUL", resp.getValues().get("upgradeStatus"));
    } finally {
      admin.shutdown();
      admin.close();
    }

    // The action commits internally and reopens the searcher; verify segments on disk.
    final Set<String> segmentsAfter = listSegmentNames(core);
    final Set<String> newSegments = new HashSet<>(segmentsAfter);
    newSegments.removeAll(segmentsBeforeUpgrade);
    assertFalse(
        "Expected at least one new segment to be created by reindexing", newSegments.isEmpty());
    assertTrue("Expected seg2 to remain", segmentsAfter.contains(layout.seg2));
    assertFalse("Expected seg1 to be dropped", segmentsAfter.contains(layout.seg1));
    assertFalse("Expected seg3 to be dropped", segmentsAfter.contains(layout.seg3));

    // Searcher was reopened by the action's commit; verify document count and field values.
    assertQ(req("q", "*:*"), "//result[@numFound='" + (3 * DOCS_PER_SEGMENT) + "']");

    // Validate docValues-only (non-stored) fields were preserved for reindexed documents.
    // seg1 and seg3 were reindexed; seg2 was not.
    assertDocValuesOnlyFieldPreserved();
    assertPolyFieldsPreserved();
  }

  @Test
  @SuppressWarnings({"unchecked"})
  public void testUpgradeCoreIndexAsyncRequestStatusContainsOperationResponse() throws Exception {
    final SolrCore core = h.getCore();
    final String coreName = core.getName();

    final SegmentLayout layout = buildThreeSegments(coreName);
    final Version simulatedOldMinVersion = Version.fromBits(Version.LATEST.major - 1, 0, 0);
    setMinVersionForSegments(core, Set.of(layout.seg1, layout.seg3), simulatedOldMinVersion);

    final Set<String> segmentsBeforeUpgrade = listSegmentNames(core);

    final String requestId = "upgradeindex_async_1";
    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      SolrQueryResponse submitResp = new SolrQueryResponse();
      admin.handleRequestBody(
          req(
              CoreAdminParams.ACTION,
              CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
              CoreAdminParams.CORE,
              coreName,
              CommonAdminParams.ASYNC,
              requestId),
          submitResp);
      assertNull(submitResp.getException());

      SolrQueryResponse statusResp = new SolrQueryResponse();
      int maxRetries = 60;
      while (maxRetries-- > 0) {
        statusResp = new SolrQueryResponse();
        admin.handleRequestBody(
            req(
                CoreAdminParams.ACTION,
                CoreAdminParams.CoreAdminAction.REQUESTSTATUS.toString(),
                CoreAdminParams.REQUESTID,
                requestId),
            statusResp);

        if ("completed".equals(statusResp.getValues().get("STATUS"))) {
          break;
        }
        Thread.sleep(250);
      }

      assertEquals("completed", statusResp.getValues().get("STATUS"));
      Object opResponse = statusResp.getValues().get("response");
      assertNotNull(opResponse);
      assertTrue("Expected map response, got: " + opResponse.getClass(), opResponse instanceof Map);

      Map<String, Object> opResponseMap = (Map<String, Object>) opResponse;
      assertEquals(coreName, opResponseMap.get("core"));
      assertEquals(2, ((Number) opResponseMap.get("numSegmentsEligibleForUpgrade")).intValue());
      assertEquals(2, ((Number) opResponseMap.get("numSegmentsUpgraded")).intValue());
      assertEquals("UPGRADE_SUCCESSFUL", opResponseMap.get("upgradeStatus"));
    } finally {
      admin.shutdown();
      admin.close();
    }

    final Set<String> segmentsAfter = listSegmentNames(core);
    final Set<String> newSegments = new HashSet<>(segmentsAfter);
    newSegments.removeAll(segmentsBeforeUpgrade);
    assertFalse(
        "Expected at least one new segment to be created by reindexing", newSegments.isEmpty());
    assertTrue("Expected seg2 to remain", segmentsAfter.contains(layout.seg2));
    assertFalse("Expected seg1 to be dropped", segmentsAfter.contains(layout.seg1));
    assertFalse("Expected seg3 to be dropped", segmentsAfter.contains(layout.seg3));

    // Validate docValues-only (non-stored) fields were preserved for reindexed documents.
    assertDocValuesOnlyFieldPreserved();
    assertPolyFieldsPreserved();
  }

  @Test
  public void testNoUpgradeNeededWhenAllSegmentsCurrent() throws Exception {
    final SolrCore core = h.getCore();
    final String coreName = core.getName();

    // Index documents and commit - all segments will be at the current Lucene version
    for (int i = 0; i < DOCS_PER_SEGMENT; i++) {
      assertU(adoc("id", Integer.toString(i)));
    }
    assertU(commit("openSearcher", "true"));

    final Set<String> segmentsBefore = listSegmentNames(core);
    assertFalse("Expected at least one segment", segmentsBefore.isEmpty());

    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      admin.handleRequestBody(
          req(
              CoreAdminParams.ACTION,
              CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
              CoreAdminParams.CORE,
              coreName),
          resp);

      assertNull("Unexpected exception: " + resp.getException(), resp.getException());
      assertEquals(coreName, resp.getValues().get("core"));
      assertEquals(0, resp.getValues().get("numSegmentsEligibleForUpgrade"));
      assertEquals("NO_UPGRADE_NEEDED", resp.getValues().get("upgradeStatus"));
    } finally {
      admin.shutdown();
      admin.close();
    }

    // Verify no segments were modified
    final Set<String> segmentsAfter = listSegmentNames(core);
    assertEquals("Segments should remain unchanged", segmentsBefore, segmentsAfter);

    // Verify documents are still queryable
    assertQ(req("q", "*:*"), "//result[@numFound='" + DOCS_PER_SEGMENT + "']");
  }

  @Test
  public void testLatestVersionMergePolicyToggle() throws Exception {
    final SolrCore core = h.getCore();
    final String coreName = core.getName();
    final Class<?> configuredPolicy = currentMergePolicy(core).getClass();

    assertEquals(Boolean.TRUE, toggleMergePolicy(coreName, "enable"));
    assertTrue(currentMergePolicy(core) instanceof LatestVersionMergePolicy);
    // Enabling twice does not wrap the policy again.
    assertEquals(Boolean.TRUE, toggleMergePolicy(coreName, "enable"));
    assertFalse(
        ((LatestVersionMergePolicy) currentMergePolicy(core)).unwrap()
            instanceof LatestVersionMergePolicy);

    // An upgrade run while the policy is enabled leaves it enabled for whoever enabled it.
    final SegmentLayout layout = buildThreeSegments(coreName);
    setMinVersionForSegments(
        core, Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));
    assertEquals("UPGRADE_SUCCESSFUL", upgradeIndex(coreName).get("upgradeStatus"));
    assertTrue(currentMergePolicy(core) instanceof LatestVersionMergePolicy);

    assertEquals(Boolean.FALSE, toggleMergePolicy(coreName, "disable"));
    assertEquals(configuredPolicy, currentMergePolicy(core).getClass());

    SolrException e = assertThrows(SolrException.class, () -> toggleMergePolicy(coreName, "on"));
    assertThat(e.getMessage(), containsString("must be 'enable' or 'disable'"));
  }

  @Test
  public void testUpgradeRemovesMergePolicyItInstalled() throws Exception {
    final SolrCore core = h.getCore();
    final Class<?> configuredPolicy = currentMergePolicy(core).getClass();
    final SegmentLayout layout = buildThreeSegments(core.getName());
    setMinVersionForSegments(
        core, Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));

    final NamedList<Object> rsp = upgradeIndex(core.getName());
    assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
    assertEquals(1, rsp.get("numPasses"));
    assertEquals(configuredPolicy, currentMergePolicy(core).getClass());
  }

  /**
   * While an upgrade runs, {@code checkOnly} reports it, a second one is rejected, and the merge
   * policy it relies on can't be taken away. None of that may outlast an upgrade that fails.
   */
  @Test
  public void testRunningUpgrade() throws Exception {
    final String coreName = h.getCore().getName();
    final Class<?> configuredPolicy = currentMergePolicy(h.getCore()).getClass();
    toggleMergePolicy(coreName, "enable");
    final SegmentLayout layout = buildThreeSegments(coreName);
    setMinVersionForSegments(
        h.getCore(), Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));

    final AtomicBoolean checkedWhileRunning = new AtomicBoolean();
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY =
        (coreContainer, asyncTracker, req, rsp) ->
            new UpgradeCoreIndex(coreContainer, asyncTracker, req, rsp) {
              @Override
              protected void beforeReindexPass(SolrCore core, int pass) {
                try {
                  assertCheckOnly(coreName, false, true);
                  final SolrException e =
                      assertThrows(SolrException.class, () -> upgradeIndex(coreName));
                  assertEquals(SolrException.ErrorCode.CONFLICT.code, e.code());
                  toggleMergePolicy(coreName, "disable");
                  assertTrue(currentMergePolicy(core) instanceof LatestVersionMergePolicy);
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
                checkedWhileRunning.set(true);
                throw new IllegalStateException("simulated failure");
              }
            };
    try {
      final SolrException e = assertThrows(SolrException.class, () -> upgradeIndex(coreName));
      assertThat(e.getMessage(), containsString("simulated failure"));
      assertTrue(checkedWhileRunning.get());
    } finally {
      UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;
    }
    assertCheckOnly(coreName, false, false);
    assertEquals(configuredPolicy, currentMergePolicy(h.getCore()).getClass());

    upgradeIndex(coreName);
    assertCheckOnly(coreName, true, false);
  }

  /**
   * A merge that was already running when the upgrade starts can move documents of current segments
   * into an older-format one, so that a pass leaves more documents to upgrade than it started with.
   */
  @Test
  public void testMergeAlreadyRunningWhenUpgradeStarts() throws Exception {
    final SegmentLayout layout = buildThreeSegments(h.getCore().getName());
    setMinVersionForSegments(
        h.getCore(), Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));
    persistSegmentInfo(h.getCore(), layout.seg1);
    // Merges take the version from the segment readers, which only read it when they are opened.
    h.reload();

    final SolrCore core = h.getCore();
    final MergePolicy configuredPolicy = currentMergePolicy(core);
    final BlockedMergePolicy blockedMerge = new BlockedMergePolicy(configuredPolicy);
    final RefCounted<IndexWriter> iwRef = core.getSolrCoreState().getIndexWriter(core);
    try {
      iwRef.get().getConfig().setMergePolicy(blockedMerge);
      iwRef.get().maybeMerge();
    } finally {
      iwRef.decref();
    }

    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY =
        (coreContainer, asyncTracker, req, rsp) ->
            new UpgradeCoreIndex(coreContainer, asyncTracker, req, rsp) {
              @Override
              protected void beforeReindexPass(SolrCore core, int pass) {
                blockedMerge.finish();
              }
            };
    try {
      assertTrue(blockedMerge.started.await(30, TimeUnit.SECONDS));
      final NamedList<Object> rsp = upgradeIndex(core.getName());
      assertEquals("UPGRADE_SUCCESSFUL", rsp.get("upgradeStatus"));
      assertEquals(2, rsp.get("numPasses"));
    } finally {
      UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;
      blockedMerge.mayFinish.countDown();
      final RefCounted<IndexWriter> ref = core.getSolrCoreState().getIndexWriter(core);
      try {
        ref.get().getConfig().setMergePolicy(configuredPolicy);
      } finally {
        ref.decref();
      }
    }

    assertCheckOnly(core.getName(), true, false);
    assertQ(req("q", "*:*"), "//result[@numFound='" + (3 * DOCS_PER_SEGMENT) + "']");
    assertDocValuesOnlyFieldPreserved();
    assertPolyFieldsPreserved();
  }

  /** Merges all segments once, and keeps that merge running until {@link #finish} is called. */
  private static class BlockedMergePolicy extends FilterMergePolicy {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch mayFinish = new CountDownLatch(1);
    final CountDownLatch finished = new CountDownLatch(1);
    private boolean selected;

    BlockedMergePolicy(MergePolicy in) {
      super(in);
    }

    void finish() {
      mayFinish.countDown();
      awaitUnchecked(finished);
    }

    @Override
    public MergeSpecification findMerges(
        MergeTrigger trigger, SegmentInfos infos, MergeContext context) {
      if (selected) {
        return null;
      }
      selected = true;
      final List<SegmentCommitInfo> segments = new ArrayList<>(infos.asList());
      final MergeSpecification spec = new MergeSpecification();
      spec.add(
          new OneMerge(segments) {
            @Override
            public CodecReader wrapForMerge(CodecReader reader) {
              started.countDown();
              awaitUnchecked(mayFinish);
              return reader;
            }

            @Override
            public void mergeFinished(boolean success, boolean segmentDropped) {
              finished.countDown();
            }
          });
      return spec;
    }

    private static void awaitUnchecked(CountDownLatch latch) {
      try {
        assertTrue(latch.await(30, TimeUnit.SECONDS));
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  /** Rewrites the info file of a segment, so that its minVersion survives a core reload. */
  private void persistSegmentInfo(SolrCore core, String segment) throws Exception {
    core.withSearcher(
        searcher -> {
          for (LeafReaderContext ctx : searcher.getTopReaderContext().leaves()) {
            final SegmentReader reader = (SegmentReader) FilterLeafReader.unwrap(ctx.reader());
            if (reader.getSegmentName().equals(segment)) {
              final SegmentInfo info = reader.getSegmentInfo().info;
              info.dir.deleteFile(IndexFileNames.segmentFileName(info.name, "", "si"));
              info.getCodec().segmentInfoFormat().write(info.dir, info, IOContext.DEFAULT);
            }
          }
          return null;
        });
  }

  private void assertCheckOnly(String coreName, boolean upgraded, boolean running)
      throws Exception {
    final NamedList<Object> rsp = upgradeIndex(coreName, "checkOnly", "true");
    assertEquals(upgraded, rsp.get("indexUpgraded"));
    assertEquals(running, rsp.get("upgradeRunning"));
  }

  @Test
  public void testInvalidMaxPassesRejected() {
    SolrException e =
        assertThrows(
            SolrException.class, () -> upgradeIndex(h.getCore().getName(), "maxPasses", "0"));
    assertThat(e.getMessage(), containsString("maxPasses must be at least 1"));
  }

  @Test
  public void testReadOnlyCoreRejected() throws Exception {
    final SolrCore core = h.getCore();
    final SegmentLayout layout = buildThreeSegments(core.getName());
    setMinVersionForSegments(
        core, Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));

    core.readOnly = true;
    try {
      SolrException e = assertThrows(SolrException.class, () -> upgradeIndex(core.getName()));
      assertThat(e.getMessage(), containsString("read-only"));
    } finally {
      core.readOnly = false;
    }
  }

  @Test
  public void testCoreWithoutUpdateLogRejected() throws Exception {
    deleteCore();
    initCoreWithUpdateLog(false);
    try {
      final SolrCore core = h.getCore();
      assertNull(core.getUpdateHandler().getUpdateLog());
      final SegmentLayout layout = buildThreeSegments(core.getName());

      // Nothing to reindex, so nothing to reject.
      assertEquals("NO_UPGRADE_NEEDED", upgradeIndex(core.getName()).get("upgradeStatus"));

      setMinVersionForSegments(
          core, Set.of(layout.seg1), Version.fromBits(Version.LATEST.major - 1, 0, 0));
      final Set<String> segmentsBefore = listSegmentNames(core);
      SolrException e = assertThrows(SolrException.class, () -> upgradeIndex(core.getName()));
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
      assertThat(e.getMessage(), containsString("has no update log"));
      e = assertThrows(SolrException.class, () -> toggleMergePolicy(core.getName(), "enable"));
      assertThat(e.getMessage(), containsString("has no update log"));
      assertEquals(segmentsBefore, listSegmentNames(core));

      assertEquals(
          "UPGRADE_NEEDED", upgradeIndex(core.getName(), "checkOnly", "true").get("upgradeStatus"));
    } finally {
      deleteCore();
      initCoreWithUpdateLog(true);
    }
  }

  private NamedList<Object> upgradeIndex(String coreName, String... params) throws Exception {
    final ModifiableSolrParams requestParams = new ModifiableSolrParams();
    requestParams.set(
        CoreAdminParams.ACTION, CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString());
    requestParams.set(CoreAdminParams.CORE, coreName);
    for (int i = 0; i < params.length; i += 2) {
      requestParams.set(params[i], params[i + 1]);
    }
    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      admin.handleRequestBody(req(requestParams), resp);
      assertNull("Unexpected exception: " + resp.getException(), resp.getException());
      return resp.getValues();
    } finally {
      admin.shutdown();
      admin.close();
    }
  }

  private Object toggleMergePolicy(String coreName, String mode) throws Exception {
    return upgradeIndex(coreName, "latestVersionMergePolicy", mode)
        .get("latestVersionMergePolicyEnabled");
  }

  private MergePolicy currentMergePolicy(SolrCore core) throws Exception {
    RefCounted<IndexWriter> iwRef = core.getSolrCoreState().getIndexWriter(core);
    try {
      return iwRef.get().getConfig().getMergePolicy();
    } finally {
      iwRef.decref();
    }
  }

  private SegmentLayout buildThreeSegments(String coreName) throws Exception {
    final SolrCore core = h.getCore();

    Set<String> segmentsBefore = listSegmentNames(core);
    indexDocs(0);
    final String seg1 = commitAndGetNewSegment(core, segmentsBefore);
    segmentsBefore = listSegmentNames(core);

    indexDocs(1000);
    final String seg2 = commitAndGetNewSegment(core, segmentsBefore);
    segmentsBefore = listSegmentNames(core);

    indexDocs(2000);
    final String seg3 = commitAndGetNewSegment(core, segmentsBefore);

    Set<String> allSegments = listSegmentNames(core);
    assertTrue(allSegments.contains(seg1));
    assertTrue(allSegments.contains(seg2));
    assertTrue(allSegments.contains(seg3));

    return new SegmentLayout(coreName, seg1, seg2, seg3);
  }

  private void indexDocs(int baseId) {
    for (int i = 0; i < DOCS_PER_SEGMENT; i++) {
      // schema.xml copies id into numeric fields; use numeric IDs to avoid parsing errors
      final String id = Integer.toString(baseId + i);
      assertU(
          adoc(
              "id",
              id,
              DV_FIELD,
              Integer.toString(baseId + i + 10_000),
              "title",
              "t" + id,
              // poly fields whose sub-fields have docValues (home, geo_bbox) or are stored
              "home",
              id + ",1",
              "homed",
              id + ",2",
              "geo_bbox",
              "ENVELOPE(" + i + ", " + (i + 1) + ", 2, 1)",
              "amount",
              id + ".00,USD"));
    }
  }

  private void assertPolyFieldsPreserved() {
    for (int id : new int[] {0, 1000, 2000}) {
      assertQ(
          req(
              "q",
              "id:" + id,
              "fq",
              "{!field f=home}" + id + ",1",
              "fq",
              "{!field f=homed}" + id + ",2",
              "fq",
              "{!field f=geo_bbox}Intersects(ENVELOPE(0.5, 0.5, 1.5, 1.5))",
              "fq",
              "amount:[" + id + ".00,USD TO " + id + ".00,USD]",
              "fl",
              "geo_bbox"),
          "//result[@numFound='1']",
          "//result/doc/str[@name='geo_bbox'][.='ENVELOPE(0, 1, 2, 1)']");
    }
  }

  private void assertDocValuesOnlyFieldPreserved() {
    // Assert one doc that must have been reindexed (seg1) and one from seg3.
    assertDocHasDvFieldValue(0, 10_000);
    assertDocHasDvFieldValue(2000, 12_000);

    // Also sanity-check a doc from the untouched segment (seg2) still has its value.
    assertDocHasDvFieldValue(1000, 11_000);
  }

  private void assertDocHasDvFieldValue(int id, int expected) {
    assertQ(
        req("q", "id:" + id, "fl", "id," + DV_FIELD),
        "//result[@numFound='1']",
        "//result/doc/int[@name='" + DV_FIELD + "'][.='" + expected + "']");
  }

  private String commitAndGetNewSegment(SolrCore core, Set<String> segmentsBefore)
      throws Exception {
    assertU(commit("openSearcher", "true"));
    Set<String> segmentsAfter = new HashSet<>(listSegmentNames(core));
    segmentsAfter.removeAll(new HashSet<>(segmentsBefore));
    assertEquals("Expected exactly one new segment", 1, segmentsAfter.size());
    return segmentsAfter.iterator().next();
  }

  private Set<String> listSegmentNames(SolrCore core) throws Exception {
    return core.withSearcher(
        searcher -> {
          final Set<String> segmentNames = new HashSet<>();
          for (LeafReaderContext ctx : searcher.getTopReaderContext().leaves()) {
            SegmentReader segmentReader = (SegmentReader) FilterLeafReader.unwrap(ctx.reader());
            segmentNames.add(segmentReader.getSegmentName());
          }
          return segmentNames;
        });
  }

  private void setMinVersionForSegments(SolrCore core, Set<String> segments, Version minVersion) {
    RefCounted<SolrIndexSearcher> searcherRef = core.getSearcher();
    try {
      final List<LeafReaderContext> leaves = searcherRef.get().getTopReaderContext().leaves();
      for (LeafReaderContext ctx : leaves) {
        SegmentReader segmentReader = (SegmentReader) FilterLeafReader.unwrap(ctx.reader());
        if (!segments.contains(segmentReader.getSegmentName())) {
          continue;
        }
        final SegmentInfo segmentInfo = segmentReader.getSegmentInfo().info;
        segmentInfoMinVersionHandle.set(segmentInfo, minVersion);
      }
    } finally {
      searcherRef.decref();
    }
  }

  private record SegmentLayout(String coreName, String seg1, String seg2, String seg3) {}

  @Test
  public void testUpgradeCoreIndexFailsWithChildDocuments() throws Exception {
    final SolrCore core = h.getCore();
    final String coreName = core.getName();

    // Create a parent document with a child document
    SolrInputDocument parentDoc = new SolrInputDocument();
    parentDoc.addField("id", "100");
    parentDoc.addField("title", "Parent Document");

    SolrInputDocument childDoc = new SolrInputDocument();
    childDoc.addField("id", "101");
    childDoc.addField("title", "Child Document");

    parentDoc.addChildDocument(childDoc);

    // Index the parent+child document
    try (SolrQueryRequestBase req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      AddUpdateCommand cmd = new AddUpdateCommand(req);
      cmd.solrDoc = parentDoc;
      core.getUpdateHandler().addDoc(cmd);
    }
    assertU(commit("openSearcher", "true"));

    // Verify documents were indexed (parent + child = 2 docs)
    assertQ(req("q", "*:*"), "//result[@numFound='2']");

    // Attempt to upgrade the index - should fail because of child documents
    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      SolrException thrown =
          assertThrows(
              SolrException.class,
              () ->
                  admin.handleRequestBody(
                      req(
                          CoreAdminParams.ACTION,
                          CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
                          CoreAdminParams.CORE,
                          coreName),
                      resp));

      // Verify the exception message indicates child documents are not supported
      assertThat(
          thrown.getMessage(),
          containsString("does not support indexes containing child/nested documents"));
    } finally {
      admin.shutdown();
      admin.close();
    }
  }

  @Test
  public void testChildDocsDetection_noChildDocs() throws Exception {
    addDocsWithRandomUpdatesAndDeletes();

    final String coreName = h.getCore().getName();
    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      admin.handleRequestBody(
          req(
              CoreAdminParams.ACTION,
              CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
              CoreAdminParams.CORE,
              coreName),
          resp);
      assertNull("Unexpected exception: " + resp.getException(), resp.getException());
    } finally {
      admin.shutdown();
      admin.close();
    }
  }

  @Test
  public void testChildDocsDetection_withChildDocs() throws Exception {
    addChildDoc("100", "101");
    addDocsWithRandomUpdatesAndDeletes();

    final String coreName = h.getCore().getName();
    CoreAdminHandler admin = new CoreAdminHandler(h.getCoreContainer());
    try {
      final SolrQueryResponse resp = new SolrQueryResponse();
      SolrException thrown =
          assertThrows(
              SolrException.class,
              () ->
                  admin.handleRequestBody(
                      req(
                          CoreAdminParams.ACTION,
                          CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString(),
                          CoreAdminParams.CORE,
                          coreName),
                      resp));
      assertThat(
          thrown.getMessage(),
          containsString("does not support indexes containing child/nested documents"));
    } finally {
      admin.shutdown();
      admin.close();
    }
  }

  /**
   * Add non-child docs with a random number of within-commit updates and deletes. This exercises
   * the false-positive scenario for child doc detection: updates and deletes leave behind deleted
   * entries in the same segment, causing multiple docs to share the same {@code _root_} value.
   *
   * <p>With NoMergePolicy and a 100MB RAM buffer (from SolrIndexConfig defaults), no flush or merge
   * occurs mid-batch, guaranteeing co-location in a single segment.
   */
  private void addDocsWithRandomUpdatesAndDeletes() {
    int numDocs = 10;
    for (int i = 0; i < numDocs; i++) {
      assertU(adoc("id", String.valueOf(i), "title", "doc" + i));
    }
    int numUpdates = random().nextInt(4);
    for (int i = 0; i < numUpdates; i++) {
      assertU(adoc("id", String.valueOf(i), "title", "updated_doc" + i));
    }
    int numDeletes = random().nextInt(4);
    for (int i = 0; i < numDeletes; i++) {
      assertU(delI(String.valueOf(numDocs - 1 - i)));
    }
    assertU(commit("openSearcher", "true"));
  }

  /** Index a parent document with a single child via the update handler. */
  private void addChildDoc(String parentId, String childId) throws Exception {
    SolrCore core = h.getCore();
    SolrInputDocument parentDoc = new SolrInputDocument();
    parentDoc.addField("id", parentId);
    parentDoc.addField("title", "Parent " + parentId);

    SolrInputDocument childDoc = new SolrInputDocument();
    childDoc.addField("id", childId);
    childDoc.addField("title", "Child " + childId);
    parentDoc.addChildDocument(childDoc);

    try (SolrQueryRequestBase solrReq =
        new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      AddUpdateCommand cmd = new AddUpdateCommand(solrReq);
      cmd.solrDoc = parentDoc;
      core.getUpdateHandler().addDoc(cmd);
    }
  }
}
