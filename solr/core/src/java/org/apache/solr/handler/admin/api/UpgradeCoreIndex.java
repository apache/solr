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
package org.apache.solr.handler.admin.api;

import static org.apache.solr.common.SolrException.ErrorCode.BAD_REQUEST;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Terms;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.Version;
import org.apache.solr.client.api.model.UpgradeCoreIndexRequestBody;
import org.apache.solr.client.api.model.UpgradeCoreIndexResponse;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.DirectoryFactory;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.index.LatestVersionMergePolicy;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.search.DocValuesIteratorCache;
import org.apache.solr.search.SolrDocumentFetcher;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.DocumentBuilder;
import org.apache.solr.update.SolrCoreState;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessorChain;
import org.apache.solr.util.RefCounted;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implements the UPGRADEINDEX CoreAdmin action, which upgrades an existing core's index in-place by
 * reindexing documents from segments belonging to older Lucene versions, so that they get written
 * into latest version segments.
 *
 * <p>The upgrade process:
 *
 * <ul>
 *   <li>Installs {@link LatestVersionMergePolicy} in memory (unless one is already in place) to
 *       keep older-version segments out of merges until the upgrade finishes.
 *   <li>Iterates each segment whose {@code minVersion} is older than the current Lucene major
 *       version. For each live document, rebuilds a {@link SolrInputDocument} from stored fields,
 *       decorates it with non-stored DocValues fields (excluding copyField targets), and re-adds it
 *       through Solr's update chain carrying the {@code _version_} it was read with.
 *   <li>A re-add is dropped when the document changed after it was read, so concurrent updates and
 *       deletes win. Documents that a concurrent in-place update left in an older segment are
 *       retried in further passes, up to {@code maxPasses}; a pass that makes no progress fails.
 *   <li>Commits, validates that no older-format segments remain, and removes the merge policy it
 *       installed.
 * </ul>
 *
 * <p>In SolrCloud, the re-adds go through the normal distributed update path: the shard leader
 * checks versions and forwards accepted documents to the other replicas. Only NRT replicas and the
 * shard leader can be upgraded this way; PULL and non-leader TLOG replicas receive the upgraded
 * index by replication. {@link #setLatestVersionMergePolicy} lets the Collections API protect every
 * replica of a shard with the in-memory merge policy for the duration of a collection upgrade.
 * Users can only upgrade whole collections; see {@link #COLLECTION_UPGRADE_PARAM}.
 *
 * @see LatestVersionMergePolicy
 * @see UpgradeCoreIndexRequestBody
 * @see UpgradeCoreIndexResponse
 */
public class UpgradeCoreIndex extends CoreAdminAPIBase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  public enum CoreIndexUpgradeStatus {
    UPGRADE_SUCCESSFUL,
    ERROR,
    NO_UPGRADE_NEEDED,
    /** Returned by {@code checkOnly=true} when old-format segments are present. */
    UPGRADE_NEEDED
  }

  /** Default for {@link UpgradeCoreIndexRequestBody#maxPasses}. */
  public static final int DEFAULT_MAX_PASSES = 5;

  /**
   * Internal parameter that the Collections API UPGRADEINDEX command sets to {@code true} on the
   * upgrades it requests. In SolrCloud, upgrades without it are rejected.
   */
  public static final String COLLECTION_UPGRADE_PARAM = "collectionUpgrade";

  /**
   * The cores being upgraded, keyed by the core state because that outlives a core reload. The
   * value tells whether the in-memory merge policy must be removed when the upgrade ends, because
   * it was asked to be disabled in the meantime.
   */
  private static final Map<SolrCoreState, Boolean> RUNNING_UPGRADES = new ConcurrentHashMap<>();

  public UpgradeCoreIndex(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp) {
    super(coreContainer, coreAdminAsyncTracker, req, rsp);
  }

  @Override
  public boolean isExpensive() {
    return true;
  }

  public UpgradeCoreIndexResponse upgradeCoreIndex(
      String coreName, UpgradeCoreIndexRequestBody requestBody) throws Exception {
    ensureRequiredParameterProvided("coreName", coreName);

    final UpgradeCoreIndexResponse response =
        instantiateJerseyResponse(UpgradeCoreIndexResponse.class);

    return handlePotentiallyAsynchronousTask(
        response,
        coreName,
        requestBody.async,
        "upgrade-index",
        () -> performUpgrade(coreName, requestBody, response));
  }

  private UpgradeCoreIndexResponse performUpgrade(
      String coreName, UpgradeCoreIndexRequestBody requestBody, UpgradeCoreIndexResponse response) {

    try (SolrCore core = coreContainer.getCore(coreName)) {
      ensureCoreExists(core, coreName);
      if (Boolean.TRUE.equals(requestBody.checkOnly)) {
        return performCheckOnly(core, response);
      }
      final SolrCoreState coreState = core.getSolrCoreState();
      if (RUNNING_UPGRADES.putIfAbsent(coreState, false) != null) {
        throw new SolrException(
            SolrException.ErrorCode.CONFLICT,
            "UPGRADEINDEX is already running on core '"
                + coreName
                + "'. Use checkOnly=true to find out when it has ended.");
      }
      try {
        return performUpgradeImpl(core, requestBody, response);
      } finally {
        RUNNING_UPGRADES.computeIfPresent(
            coreState,
            (k, removeMergePolicy) -> {
              if (removeMergePolicy) {
                removeMergePolicyAfterUpgrade(core);
              }
              return null;
            });
      }
    } catch (IOException e) {
      throw new CoreAdminAPIBaseException(e);
    }
  }

  private static void ensureCoreExists(SolrCore core, String coreName) {
    if (core == null) {
      throw new SolrException(BAD_REQUEST, "Core '" + coreName + "' not found");
    }
  }

  private UpgradeCoreIndexResponse performUpgradeImpl(
      SolrCore core, UpgradeCoreIndexRequestBody requestBody, UpgradeCoreIndexResponse response)
      throws IOException {

    ensureReplicaCanReindex(core);

    final int maxPasses =
        requestBody.maxPasses == null ? DEFAULT_MAX_PASSES : requestBody.maxPasses;
    if (maxPasses < 1) {
      throw new SolrException(BAD_REQUEST, "maxPasses must be at least 1, but was " + maxPasses);
    }

    boolean installedMergePolicy = false;
    String coreName = core.getName();
    try {
      final int numSegmentsEligibleForUpgrade;
      RefCounted<SolrIndexSearcher> searcherRef = core.getSearcher();
      try {
        // Check for child documents before processing - we don't support them
        if (indexContainsChildDocs(searcherRef.get())) {
          throw new SolrException(
              BAD_REQUEST,
              "UPGRADEINDEX does not support indexes containing child/nested documents. "
                  + " Consider reindexing your data "
                  + "from the original source.");
        }
        // Older segments can still be in the last commit after a soft commit dropped them from the
        // searcher; the commit below then makes the upgraded index durable.
        numSegmentsEligibleForUpgrade =
            Math.max(
                countSegmentsNeedingUpgrade(searcherRef.get()),
                countSegmentsNeedingUpgradeInLastCommit(core));
      } finally {
        searcherRef.decref();
      }

      if (numSegmentsEligibleForUpgrade == 0) {
        response.core = coreName;
        response.upgradeStatus = CoreIndexUpgradeStatus.NO_UPGRADE_NEEDED.toString();
        response.numSegmentsEligibleForUpgrade = 0;
        return response;
      }

      ensureUpdateLogEnabled(core);
      ensureNotReadOnly(core);

      // Keep older-format segments out of merges until the upgrade finishes: merging an older
      // segment produces a segment that still reports the older minVersion, undoing the work.
      installedMergePolicy = installLatestVersionMergePolicy(core);

      // Make updates this core has already applied but not committed visible before reading. On
      // an NRT follower these include the re-adds forwarded during the leader's upgrade, which
      // already replaced most of its older documents.
      doCommit(core);
      long remainingDocs = core.withSearcher(this::countLiveDocsInSegmentsNeedingUpgrade);

      UpdateRequestProcessorChain updateProcessorChain =
          getUpdateProcessorChain(core, requestBody.updateChain);

      // Each pass re-adds the live documents of the older-format segments as seen by a fresh
      // searcher. A re-add is dropped when the document changed after the pass read it; if the
      // change left the document in its older segment (an in-place docValues update), the next
      // pass picks up the new version. New writes always land in current-format segments, but a
      // merge that was already running when the merge policy was installed can still combine
      // them with an older segment. The merged segment counts as older, so the next pass
      // reindexes it.
      int numPasses = 0;
      while (remainingDocs > 0) {
        if (numPasses == maxPasses) {
          log.error(
              "UPGRADEINDEX on core [{}] stopped after maxPasses={} passes with {} live documents"
                  + " still in older-format segments, because concurrent updates kept changing"
                  + " them while they were being reindexed. Re-run UPGRADEINDEX with a higher"
                  + " maxPasses value.",
              coreName,
              maxPasses,
              remainingDocs);
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              "UPGRADEINDEX on core '"
                  + coreName
                  + "' stopped after maxPasses="
                  + maxPasses
                  + " passes with "
                  + remainingDocs
                  + " live documents still in older-format segments. Re-run it with a higher"
                  + " maxPasses value.");
        }
        numPasses++;
        // A core reload or recovery replaces the IndexWriter and with it the merge policy.
        installLatestVersionMergePolicy(core);
        reindexSegmentsNeedingUpgrade(
            core, updateProcessorChain, requestBody.updateChain, numPasses);
        doCommit(core);

        final long docsAfterPass = core.withSearcher(this::countLiveDocsInSegmentsNeedingUpgrade);
        log.info(
            "UPGRADEINDEX on core [{}]: pass {} left {} of {} live documents in older-format"
                + " segments",
            coreName,
            numPasses,
            docsAfterPass,
            remainingDocs);
        // Rejected re-adds leave the count unchanged. If it went up, older segments came in some
        // other way, such as the merge described above, and another pass can upgrade them.
        if (docsAfterPass == remainingDocs) {
          log.error(
              "UPGRADEINDEX on core [{}]: pass {} made no progress; {} live documents remain in"
                  + " older-format segments. The remaining re-adds were rejected, either because"
                  + " the documents were updated in-place again during the pass, or because the"
                  + " shard leader does not hold them at the version this core has. In SolrCloud"
                  + " it can also mean that this replica was not active during the pass, so the"
                  + " leader did not send it the re-added documents.",
              coreName,
              numPasses,
              docsAfterPass);
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              "UPGRADEINDEX on core '"
                  + coreName
                  + "' made no progress in pass "
                  + numPasses
                  + "; "
                  + docsAfterPass
                  + " live documents remain in older-format segments. This can happen when a"
                  + " replica of the shard went down or the leader changed during the upgrade."
                  + " Re-run UPGRADEINDEX when all replicas are active."
                  + (isFollower(core)
                      ? " If it keeps failing, this replica may hold documents that its leader"
                          + " does not have."
                      : ""));
        }
        remainingDocs = docsAfterPass;
      }

      final int segmentsLeftInCommit = countSegmentsNeedingUpgradeInLastCommit(core);
      if (segmentsLeftInCommit > 0) {
        log.error(
            "Validation failed for core '{}'. {} segments are still in the older (<{}.x) Lucene index"
                + " format, possibly because a merge that started before the upgrade is still using"
                + " them.",
            coreName,
            segmentsLeftInCommit,
            Version.LATEST.major);
        throw new CoreAdminAPIBaseException(
            new SolrException(
                SolrException.ErrorCode.SERVER_ERROR,
                "Validation failed for core '"
                    + coreName
                    + "'. Some data is still present in the older (<"
                    + Version.LATEST.major
                    + ".x) Lucene index format. This can happen when a merge that started before the"
                    + " upgrade is still running. Retry UPGRADEINDEX later; it only processes what is"
                    + " left, not the whole index again."));
      }

      response.core = coreName;
      response.upgradeStatus = CoreIndexUpgradeStatus.UPGRADE_SUCCESSFUL.toString();
      response.numSegmentsEligibleForUpgrade = numSegmentsEligibleForUpgrade;
      response.numSegmentsUpgraded = numSegmentsEligibleForUpgrade;
      response.numPasses = numPasses;
    } catch (Exception ex) {
      // Avoid double-wrapping if already a CoreAdminAPIBaseException
      if (ex instanceof CoreAdminAPIBaseException) {
        throw (CoreAdminAPIBaseException) ex;
      }
      if (ex instanceof SolrException) {
        throw new CoreAdminAPIBaseException(ex);
      }
      // Any other type would reach the user as a generic message without the cause.
      throw new CoreAdminAPIBaseException(
          new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              "UPGRADEINDEX failed on core '" + coreName + "': " + ex,
              ex));

    } finally {
      if (installedMergePolicy) {
        removeMergePolicyAfterUpgrade(core);
      }
    }

    return response;
  }

  /**
   * Test hook invoked once per pass, after the pass has acquired the searcher it reads documents
   * from and before it re-adds any of them.
   */
  @VisibleForTesting
  protected void beforeReindexPass(SolrCore core, int pass) {}

  private void reindexSegmentsNeedingUpgrade(
      SolrCore core,
      UpdateRequestProcessorChain updateProcessorChain,
      String requestedUpdateChain,
      int pass)
      throws Exception {
    RefCounted<SolrIndexSearcher> searcherRef = core.getSearcher();
    try {
      SolrIndexSearcher searcher = searcherRef.get();
      beforeReindexPass(core, pass);
      DocValuesIteratorCache dvICache = new DocValuesIteratorCache(searcher);
      for (LeafReaderContext lrc : searcher.getIndexReader().leaves()) {
        if (shouldUpgradeSegment(lrc)) {
          processSegment(lrc, updateProcessorChain, requestedUpdateChain, core, searcher, dvICache);
        }
      }
    } finally {
      searcherRef.decref();
    }
  }

  /**
   * In SolrCloud, rejects replicas that do not index documents themselves: PULL replicas, and TLOG
   * replicas other than the shard leader. Their index is replicated from the leader, so they are
   * upgraded by upgrading the leader.
   */
  private void ensureReplicaCanReindex(SolrCore core) {
    CloudDescriptor cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
    if (cloudDescriptor == null) {
      return;
    }
    Replica.Type type = cloudDescriptor.getReplicaType();
    if (type == Replica.Type.PULL || (type == Replica.Type.TLOG && !cloudDescriptor.isLeader())) {
      throw new SolrException(
          BAD_REQUEST,
          "UPGRADEINDEX can only reindex on an NRT replica or on the shard leader, but core '"
              + core.getName()
              + "' is a "
              + type
              + " replica"
              + (type == Replica.Type.TLOG ? " that is not the leader" : "")
              + ". It replicates its index from the shard leader and is upgraded when the leader"
              + " is. To upgrade a whole collection, use the Collections API action=UPGRADEINDEX.");
    }
  }

  /** Whether the core is a replica in SolrCloud that is not the shard leader. */
  private static boolean isFollower(SolrCore core) {
    CloudDescriptor cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
    return cloudDescriptor != null && !cloudDescriptor.isLeader();
  }

  /**
   * Rejects cores without an update log. Without one, versions are not checked, so a re-add could
   * overwrite a concurrent update or bring back a deleted document.
   */
  private void ensureUpdateLogEnabled(SolrCore core) {
    if (core.getUpdateHandler().getUpdateLog() == null) {
      throw new SolrException(
          BAD_REQUEST,
          "UPGRADEINDEX cannot run on core '"
              + core.getName()
              + "' because it has no update log, so documents changed during the upgrade could be"
              + " overwritten with older data. Enabling the update log only helps documents indexed"
              + " afterwards; reindex the existing data from its original source instead.");
    }
  }

  /**
   * Rejects a read-only core or collection upfront: the upgrade re-adds documents through the
   * update chain, which refuses writes to read-only collections.
   */
  private void ensureNotReadOnly(SolrCore core) {
    boolean readOnly = core.readOnly;
    CloudDescriptor cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
    if (!readOnly && cloudDescriptor != null) {
      DocCollection collection =
          core.getCoreContainer()
              .getZkController()
              .getClusterState()
              .getCollectionOrNull(cloudDescriptor.getCollectionName());
      readOnly = collection != null && collection.isReadOnly();
    }
    if (readOnly) {
      throw new SolrException(
          BAD_REQUEST,
          "UPGRADEINDEX cannot run on core '"
              + core.getName()
              + "' because it or its collection is read-only. The upgrade re-adds documents"
              + " through the update chain, so writes must be allowed.");
    }
  }

  /**
   * Internal entry point used by the Collections API UPGRADEINDEX command to enable or disable an
   * in-memory {@link LatestVersionMergePolicy} on a replica, without reindexing, so that the
   * replica's own merges keep older-format segments apart for the duration of a shard upgrade.
   * While the core itself is being upgraded, disabling only takes effect when that upgrade ends.
   *
   * @return whether a {@link LatestVersionMergePolicy} is active after the call
   */
  public boolean setLatestVersionMergePolicy(String coreName, boolean enable) throws IOException {
    try (SolrCore core = coreContainer.getCore(coreName)) {
      ensureCoreExists(core, coreName);
      ensureReplicaCanReindex(core);
      final boolean upgradeRunning =
          RUNNING_UPGRADES.computeIfPresent(core.getSolrCoreState(), (k, remove) -> !enable)
              != null;
      if (enable) {
        ensureUpdateLogEnabled(core);
        installLatestVersionMergePolicy(core);
      } else if (!upgradeRunning) {
        removeInstalledLatestVersionMergePolicy(core);
      }
      RefCounted<IndexWriter> iwRef = core.getSolrCoreState().getIndexWriter(core);
      try {
        return iwRef.get().getConfig().getMergePolicy() instanceof LatestVersionMergePolicy;
      } finally {
        iwRef.decref();
      }
    }
  }

  /**
   * Wraps the core's merge policy in a {@link LatestVersionMergePolicy}, unless one is already in
   * place (installed earlier, or configured in solrconfig.xml). Only holds the IndexWriter for the
   * duration of the call, since a held reference blocks core reloads and recovery.
   *
   * @return true if this call installed it
   */
  private static boolean installLatestVersionMergePolicy(SolrCore core) throws IOException {
    RefCounted<IndexWriter> iwRef = core.getSolrCoreState().getIndexWriter(core);
    try {
      IndexWriter iw = iwRef.get();
      synchronized (iw) {
        MergePolicy current = iw.getConfig().getMergePolicy();
        if (current instanceof LatestVersionMergePolicy) {
          return false;
        }
        iw.getConfig().setMergePolicy(new InstalledLatestVersionMergePolicy(current));
        return true;
      }
    } finally {
      iwRef.decref();
    }
  }

  /**
   * Removes a {@link LatestVersionMergePolicy} installed by {@link
   * #installLatestVersionMergePolicy}. One configured in solrconfig.xml is left alone.
   */
  private static void removeInstalledLatestVersionMergePolicy(SolrCore core) throws IOException {
    RefCounted<IndexWriter> iwRef = core.getSolrCoreState().getIndexWriter(core);
    try {
      IndexWriter iw = iwRef.get();
      synchronized (iw) {
        MergePolicy current = iw.getConfig().getMergePolicy();
        if (current instanceof InstalledLatestVersionMergePolicy) {
          iw.getConfig().setMergePolicy(((InstalledLatestVersionMergePolicy) current).unwrap());
        }
      }
    } finally {
      iwRef.decref();
    }
  }

  private static void removeMergePolicyAfterUpgrade(SolrCore core) {
    try {
      removeInstalledLatestVersionMergePolicy(core);
    } catch (IOException e) {
      log.warn("Failed to remove LatestVersionMergePolicy from core [{}]", core.getName(), e);
    }
  }

  /**
   * A {@link LatestVersionMergePolicy} installed in memory by UPGRADEINDEX. The distinct type tells
   * it apart from one configured through {@code LatestVersionMergePolicyFactory}.
   */
  private static final class InstalledLatestVersionMergePolicy extends LatestVersionMergePolicy {
    InstalledLatestVersionMergePolicy(MergePolicy in) {
      super(in);
    }
  }

  /**
   * Counts old-format segments without performing any writes. The index only counts as upgraded
   * once neither the current searcher nor the last commit has any: after a soft commit the searcher
   * can be ahead of what a restart would open.
   */
  private UpgradeCoreIndexResponse performCheckOnly(
      SolrCore core, UpgradeCoreIndexResponse response) throws IOException {
    // Read before the segments. The other way around, an upgrade that ends in between would look
    // like one that failed.
    response.upgradeRunning = RUNNING_UPGRADES.containsKey(core.getSolrCoreState());
    RefCounted<SolrIndexSearcher> searcherRef = core.getSearcher();
    try {
      int segmentsNeedingUpgrade =
          Math.max(
              countSegmentsNeedingUpgrade(searcherRef.get()),
              countSegmentsNeedingUpgradeInLastCommit(core));
      response.core = core.getName();
      response.numSegmentsEligibleForUpgrade = segmentsNeedingUpgrade;
      response.indexUpgraded = (segmentsNeedingUpgrade == 0);
      response.upgradeStatus =
          response.indexUpgraded
              ? CoreIndexUpgradeStatus.NO_UPGRADE_NEEDED.toString()
              : CoreIndexUpgradeStatus.UPGRADE_NEEDED.toString();
      return response;
    } finally {
      searcherRef.decref();
    }
  }

  private int countSegmentsNeedingUpgrade(SolrIndexSearcher searcher) {
    int count = 0;
    for (LeafReaderContext lrc : searcher.getIndexReader().leaves()) {
      if (shouldUpgradeSegment(lrc)) {
        count++;
      }
    }
    return count;
  }

  private long countLiveDocsInSegmentsNeedingUpgrade(SolrIndexSearcher searcher) {
    long count = 0;
    for (LeafReaderContext lrc : searcher.getIndexReader().leaves()) {
      if (shouldUpgradeSegment(lrc)) {
        count += lrc.reader().numDocs();
      }
    }
    return count;
  }

  private boolean shouldUpgradeSegment(LeafReaderContext lrc) {
    LeafReader leafReader = FilterLeafReader.unwrap(lrc.reader());
    return shouldUpgradeSegment(((SegmentReader) leafReader).getSegmentInfo());
  }

  private boolean shouldUpgradeSegment(SegmentCommitInfo segment) {
    Version segmentMinVersion = segment.info.getMinVersion();
    return (segmentMinVersion == null || segmentMinVersion.major < Version.LATEST.major);
  }

  private boolean indexContainsChildDocs(SolrIndexSearcher searcher) throws IOException {
    IndexSchema schema = searcher.getSchema();

    // First check if schema supports child docs
    if (!schema.isUsableForChildDocs()) {
      return false;
    }

    String uniqueKeyFieldName = schema.getUniqueKeyField().getName();

    // Compare unique _root_ values against unique id values per segment.
    // For non-child docs, every document's _root_ equals its own id, so the number of
    // distinct _root_ values equals the number of distinct id values. For child docs,
    // children share the parent's _root_ value, so there are fewer distinct _root_ values
    // than distinct id values.
    //
    // We intentionally compare against unique id values rather than Terms.getDocCount()
    // (the number of documents with the _root_ field) because segment-level term statistics
    // include deleted documents. Updates (delete + re-add of the same id) can leave multiple
    // documents with the same _root_ value within a segment, causing getDocCount() to exceed
    // the unique _root_ count even when no child docs exist.
    IndexReader reader = searcher.getIndexReader();
    for (LeafReaderContext leaf : reader.leaves()) {
      Terms rootTerms = leaf.reader().terms(IndexSchema.ROOT_FIELD_NAME);
      if (rootTerms != null) {
        long uniqueRootValues = rootTerms.size();
        if (uniqueRootValues == -1) {
          return true; // Codec doesn't report term count; assume child docs as a safe fallback
        }

        Terms idTerms = leaf.reader().terms(uniqueKeyFieldName);
        long uniqueIdValues = (idTerms != null) ? idTerms.size() : -1;
        if (uniqueIdValues == -1) {
          return true; // Codec doesn't report term count; assume child docs as a safe fallback
        }

        if (uniqueRootValues < uniqueIdValues) {
          return true; // Fewer distinct _root_ values than distinct ids means child docs exist
        }
      }
    }
    return false;
  }

  @SuppressWarnings({"rawtypes"})
  private UpdateRequestProcessorChain getUpdateProcessorChain(
      SolrCore core, String requestedUpdateChain) {

    // Try explicitly requested chain first
    if (requestedUpdateChain != null) {
      UpdateRequestProcessorChain resolvedChain =
          core.getUpdateProcessingChain(requestedUpdateChain);
      if (resolvedChain != null) {
        return resolvedChain;
      }
      throw new SolrException(
          BAD_REQUEST,
          "Requested update chain '"
              + requestedUpdateChain
              + "' not found for core "
              + core.getName());
    }

    // Try to find chain configured in /update handler
    String updateChainName = null;
    SolrRequestHandler reqHandler = core.getRequestHandler("/update");

    NamedList initArgs = ((RequestHandlerBase) reqHandler).getInitArgs();

    if (initArgs != null) {
      // Check invariants first
      Object invariants = initArgs.get("invariants");
      if (invariants instanceof NamedList) {
        updateChainName = (String) ((NamedList) invariants).get(UpdateParams.UPDATE_CHAIN);
      }

      // Check defaults if not found in invariants
      if (updateChainName == null) {
        Object defaults = initArgs.get("defaults");
        if (defaults instanceof NamedList) {
          updateChainName = (String) ((NamedList) defaults).get(UpdateParams.UPDATE_CHAIN);
        }
      }
    }

    // default chain is returned if updateChainName is null
    return core.getUpdateProcessingChain(updateChainName);
  }

  /** Counts the old-format segments in the last durable commit, which is what a restart opens. */
  private int countSegmentsNeedingUpgradeInLastCommit(SolrCore core) throws IOException {
    Directory dir =
        core.getDirectoryFactory()
            .get(
                core.getIndexDir(),
                DirectoryFactory.DirContext.DEFAULT,
                core.getSolrConfig().indexConfig.lockType);
    try {
      int count = 0;
      for (SegmentCommitInfo segment : SegmentInfos.readLatestCommit(dir)) {
        if (shouldUpgradeSegment(segment)) {
          count++;
        }
      }
      return count;
    } finally {
      core.getDirectoryFactory().release(dir);
    }
  }

  private void doCommit(SolrCore core) throws IOException {
    try (SolrQueryRequestBase req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      CommitUpdateCommand cmd = new CommitUpdateCommand(req, false); // optimize=false
      core.getUpdateHandler().commit(cmd);
    } catch (IOException ioEx) {
      log.warn("Error committing on core [{}] during index upgrade", core.getName(), ioEx);
      throw ioEx;
    }
  }

  /**
   * Fails when a document routes to a different shard than the one it is stored in, which means the
   * index does not match the collection's routing (for example, index files copied between shards).
   * Its re-add would be sent to the other shard and dropped there, so it could never be upgraded.
   */
  private static void ensureRoutesToShard(
      AddUpdateCommand cmd, DocCollection collection, String shardId, SolrParams params) {
    Slice target =
        collection
            .getRouter()
            .getTargetSlice(
                cmd.getIndexedIdStr(), cmd.getSolrInputDocument(), null, params, collection);
    if (target != null && !target.getName().equals(shardId)) {
      throw new SolrException(
          BAD_REQUEST,
          "Document "
              + cmd.getPrintableId()
              + " is stored in shard '"
              + shardId
              + "' but its id routes it to shard '"
              + target.getName()
              + "', so this shard's index does not match the collection's document routing and"
              + " UPGRADEINDEX cannot re-add it.");
    }
  }

  private void processSegment(
      LeafReaderContext leafReaderContext,
      UpdateRequestProcessorChain processorChain,
      String requestedUpdateChain,
      SolrCore core,
      SolrIndexSearcher solrIndexSearcher,
      DocValuesIteratorCache dvICache)
      throws Exception {

    String coreName = core.getName();
    IndexSchema indexSchema = core.getLatestSchema();

    LeafReader leafReader = leafReaderContext.reader();
    Bits liveDocs = leafReader.getLiveDocs();
    SolrDocumentFetcher docFetcher = solrIndexSearcher.getDocFetcher();

    // Exclude copy field targets to avoid duplicating values on reindex
    Set<String> nonStoredDVFields = docFetcher.getNonStoredDVsWithoutCopyTargets();

    CloudDescriptor cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
    DocCollection collection =
        cloudDescriptor == null
            ? null
            : core.getCoreContainer()
                .getZkController()
                .getClusterState()
                .getCollection(cloudDescriptor.getCollectionName());

    // A re-add whose _version_ no longer matches the document's current version means the
    // document changed after this pass read it. Drop it instead of failing the whole pass; the
    // parameter is forwarded to the shard leader, which is the one that checks versions.
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(CommonParams.FAIL_ON_VERSION_CONFLICTS, false);
    if (requestedUpdateChain != null) {
      // Forwarded with each re-add, so every replica runs the same chain as this core.
      params.set(UpdateParams.UPDATE_CHAIN, requestedUpdateChain);
    }

    try (SolrQueryRequestBase solrRequest = new SolrQueryRequestBase(core, params)) {
      SolrQueryResponse rsp = new SolrQueryResponse();
      // In SolrCloud the distributed update processor reports the achieved replication factor
      // in the response header.
      rsp.addResponseHeader(new SimpleOrderedMap<>());
      UpdateRequestProcessor processor = processorChain.createProcessor(solrRequest, rsp);
      try {
        StoredFields storedFields = leafReader.storedFields();
        for (int luceneDocId = 0; luceneDocId < leafReader.maxDoc(); luceneDocId++) {
          if (liveDocs != null && !liveDocs.get(luceneDocId)) {
            continue;
          }
          Document doc = storedFields.document(luceneDocId);
          SolrInputDocument solrDoc = DocumentBuilder.toSolrInputDocument(doc, indexSchema);

          docFetcher.decorateWithDocValueFields(
              solrDoc, leafReaderContext.docBase + luceneDocId, nonStoredDVFields, dvICache);
          DocumentBuilder.removeSubFields(solrDoc, indexSchema);

          AddUpdateCommand currDocCmd = new AddUpdateCommand(solrRequest);
          currDocCmd.solrDoc = solrDoc;
          // Carry the version this pass read, so the re-add only applies if the document is
          // still at that version. Without it the add would overwrite unconditionally.
          SolrInputField versionField = solrDoc.getField(CommonParams.VERSION_FIELD);
          if (versionField != null) {
            currDocCmd.setVersion(((Number) versionField.getValue()).longValue());
          } else {
            throw new SolrException(
                SolrException.ErrorCode.SERVER_ERROR,
                "Document "
                    + currDocCmd.getPrintableId()
                    + " in core '"
                    + coreName
                    + "' has no "
                    + CommonParams.VERSION_FIELD
                    + " value, so it cannot be re-added safely alongside concurrent updates.");
          }
          if (collection != null) {
            ensureRoutesToShard(
                currDocCmd, collection, cloudDescriptor.getShardId(), solrRequest.getParams());
          }
          processor.processAdd(currDocCmd);
        }
      } finally {
        // finish() must be called before close() to flush pending operations
        processor.finish();
        processor.close();
      }
    }
  }
}
