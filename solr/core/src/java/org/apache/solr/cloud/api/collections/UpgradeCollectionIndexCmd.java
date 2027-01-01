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
package org.apache.solr.cloud.api.collections;

import static org.apache.solr.common.params.CollectionAdminParams.FOLLOW_ALIASES;
import static org.apache.solr.common.params.CommonParams.NAME;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.cloud.api.collections.CollectionHandlingUtils.ShardRequestTracker;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.params.CommonAdminParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.handler.admin.CoreAdminHandler.CoreAdminAsyncTracker;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.apache.solr.handler.component.ShardHandler;
import org.apache.solr.util.IdUtils;
import org.apache.solr.util.TimeOut;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Upgrades a collection's index in place, by rewriting the documents of older-format Lucene
 * segments into the current format. The collection stays open for writes.
 *
 * <p>Requires every replica of the active shards to be up. Shards are upgraded one at a time:
 *
 * <ol>
 *   <li>Every replica that will reindex gets an in-memory merge policy that keeps older-format
 *       segments out of merges until the shard is done.
 *   <li>The leader is upgraded, then each other NRT replica in turn. Their re-adds go through the
 *       regular update path, where the leader drops those that lost to a concurrent update.
 *   <li>The other TLOG and PULL replicas copy the upgraded index from the leader. The shard is done
 *       once all of its replicas report that no older-format segments are left.
 * </ol>
 *
 * <p>The first shard that fails ends the command. A re-run skips the shards that are done, and in
 * the others only reads the documents that are still in older-format segments.
 *
 * @see org.apache.solr.handler.admin.api.UpgradeCoreIndex
 */
public class UpgradeCollectionIndexCmd implements CollApiCmds.CollectionApiCommand {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** How long to wait for a shard's TLOG and PULL replicas to copy the upgraded index. */
  public static final String REPLICA_CONVERGENCE_TIMEOUT_SECS_PARAM =
      "replicaConvergenceTimeoutSecs";

  /** Passed on to the upgrade of each core. */
  public static final String MAX_PASSES_PARAM = "maxPasses";

  static final int DEFAULT_REPLICA_CONVERGENCE_TIMEOUT_SECS = 1800;

  private static final long REPLICA_CONVERGENCE_POLL_MS = TimeUnit.SECONDS.toMillis(5);
  private static final int LEADER_TIMEOUT_MS = 30000;

  /** The time between status requests starts at the minimum and doubles up to the maximum. */
  private static final long CORE_STATUS_MIN_POLL_MS = TimeUnit.SECONDS.toMillis(1);

  private static final long CORE_STATUS_MAX_POLL_MS = TimeUnit.SECONDS.toMillis(30);
  private static final long CORE_STATUS_RETRY_MS = TimeUnit.SECONDS.toMillis(5);
  private static final int CORE_STATUS_REQUEST_TIMEOUT_SECS = 30;

  /**
   * How long a node may leave status requests unanswered before the upgrade of its core is given up
   * on. Long enough to outlast a network problem or a GC pause.
   */
  private static final int CORE_STATUS_UNANSWERED_TIMEOUT_SECS = 120;

  private static final String STATUS_NOT_STARTED = "not_started";
  private static final String STATUS_FAILED = "failed";
  private static final String STATUS_UPGRADED = "upgraded";
  private static final String STATUS_NO_UPGRADE_NEEDED = "no_upgrade_needed";

  private final CollectionCommandContext ccc;

  public UpgradeCollectionIndexCmd(CollectionCommandContext ccc) {
    this.ccc = ccc;
  }

  @Override
  public void call(AdminCmdContext adminCmdContext, ZkNodeProps message, NamedList<Object> results)
      throws Exception {
    final String requestedName = message.getStr(NAME);
    if (requestedName == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Collection name is required for UPGRADEINDEX");
    }
    final String collectionName =
        message.getBool(FOLLOW_ALIASES, false)
            ? ccc.getSolrCloudManager().getClusterStateProvider().resolveSimpleAlias(requestedName)
            : requestedName;

    final DocCollection collection = getCollection(collectionName);
    if (collection.isReadOnly()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "UPGRADEINDEX cannot run on collection '"
              + collectionName
              + "' because it is read-only. The upgrade re-adds documents through the update"
              + " chain, so writes must be allowed.");
    }
    ensureNoShardInRecovery(collection);
    final Map<String, String> shardStatuses = new LinkedHashMap<>();
    for (Slice slice : collection.getActiveSlices()) {
      ensureReplicasActive(collectionName, slice);
      shardStatuses.put(slice.getName(), STATUS_NOT_STARTED);
    }
    ensureNoCoreUpgradeRunning(adminCmdContext, collection);
    results.add("shards", shardStatuses);

    log.info("Starting UPGRADEINDEX for collection [{}]", collectionName);
    for (String shard : List.copyOf(shardStatuses.keySet())) {
      try {
        shardStatuses.put(shard, upgradeShard(adminCmdContext, message, collectionName, shard));
      } catch (Exception e) {
        shardStatuses.put(shard, STATUS_FAILED);
        if (SolrException.hasCause(e, InterruptedException.class)) {
          // Raised when this node shuts down. With the interrupt restored, the Overseer leaves the
          // command queued for its successor instead of recording it as failed.
          Thread.currentThread().interrupt();
        }
        throw new SolrException(
            SolrException.ErrorCode.getErrorCode(
                e instanceof SolrException se
                    ? se.code()
                    : SolrException.ErrorCode.SERVER_ERROR.code),
            "UPGRADEINDEX of collection '"
                + collectionName
                + "' failed on shard '"
                + shard
                + "'. Status of all shards: "
                + shardStatuses
                + ". Documents upgraded so far are not processed again when UPGRADEINDEX is"
                + " re-run. Cause: "
                + e.getMessage(),
            e);
      }
    }
    log.info("UPGRADEINDEX completed for collection [{}]: {}", collectionName, shardStatuses);
  }

  /**
   * @return the status to report for the shard
   */
  private String upgradeShard(
      AdminCmdContext adminCmdContext, ZkNodeProps message, String collectionName, String shard)
      throws Exception {
    // Earlier shards can take hours, so check again.
    ensureReplicasActive(collectionName, getSlice(collectionName, shard));
    final Replica leader =
        ccc.getZkStateReader().getLeaderRetry(collectionName, shard, LEADER_TIMEOUT_MS);
    final Slice slice = getSlice(collectionName, shard);

    if (replicasNotUpgraded(slice, checkReplicas(adminCmdContext, slice)).isEmpty()) {
      log.info("Shard [{}] of collection [{}] needs no upgrade", shard, collectionName);
      return STATUS_NO_UPGRADE_NEEDED;
    }

    final List<Replica> reindexingReplicas = new ArrayList<>();
    reindexingReplicas.add(leader);
    for (Replica replica : slice.getReplicas(EnumSet.of(Replica.Type.NRT))) {
      if (!replica.getName().equals(leader.getName())) {
        reindexingReplicas.add(replica);
      }
    }

    try {
      enableMergePolicy(adminCmdContext, reindexingReplicas);
      for (Replica replica : reindexingReplicas) {
        if (log.isInfoEnabled()) {
          log.info(
              "Upgrading core [{}] of shard [{}], collection [{}]",
              replica.getCoreName(),
              shard,
              collectionName);
        }
        upgradeCore(adminCmdContext, message, collectionName, replica);
      }
      waitForAllReplicasUpgraded(
          adminCmdContext,
          collectionName,
          shard,
          message.getInt(
              REPLICA_CONVERGENCE_TIMEOUT_SECS_PARAM, DEFAULT_REPLICA_CONVERGENCE_TIMEOUT_SECS));
    } finally {
      disableMergePolicy(adminCmdContext, reindexingReplicas);
    }
    log.info("Shard [{}] of collection [{}] is upgraded", shard, collectionName);
    return STATUS_UPGRADED;
  }

  /**
   * Upgrades one core and waits for it to finish. Always runs as an asynchronous core request, even
   * if the command itself is synchronous, since it can outlast any HTTP timeout.
   */
  private void upgradeCore(
      AdminCmdContext adminCmdContext, ZkNodeProps message, String collectionName, Replica replica)
      throws InterruptedException {
    final String requestId =
        "upgradeindex_" + collectionName + "_" + replica.getCoreName() + "_" + IdUtils.randomId();
    final ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(CommonAdminParams.ASYNC, requestId);
    params.set(UpgradeCoreIndex.COLLECTION_UPGRADE_PARAM, true);
    params.set(MAX_PASSES_PARAM, message.getStr(MAX_PASSES_PARAM));
    params.set(UpdateParams.UPDATE_CHAIN, message.getStr(UpdateParams.UPDATE_CHAIN));
    throwOnFailure(sendToReplicas(adminCmdContext, List.of(replica), params), "Upgrade");
    waitForCoreUpgrade(replica, requestId);
  }

  /**
   * Polls the status of a core's upgrade until it ends, however long that takes. The upgrade does
   * not depend on these requests, so they may fail for a while without failing the command.
   */
  private void waitForCoreUpgrade(Replica replica, String requestId) throws InterruptedException {
    final TimeSource timeSource = ccc.getSolrCloudManager().getTimeSource();
    long pollMs = CORE_STATUS_MIN_POLL_MS;
    TimeOut unanswered = null;
    while (true) {
      if (unanswered == null) {
        unanswered = new TimeOut(CORE_STATUS_UNANSWERED_TIMEOUT_SECS, TimeUnit.SECONDS, timeSource);
      }
      NamedList<Object> response = null;
      try {
        response = requestCoreStatus(replica, requestId);
        unanswered = null;
      } catch (InterruptedException e) {
        throw e;
      } catch (Exception e) {
        if (unanswered.hasTimedOut()) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              "Lost contact with the upgrade of core '"
                  + replica.getCoreName()
                  + "': node "
                  + replica.getNodeName()
                  + " did not answer any status request for "
                  + CORE_STATUS_UNANSWERED_TIMEOUT_SECS
                  + "s. The upgrade may still be running there; it is safe to re-run UPGRADEINDEX"
                  + " regardless. Last error: "
                  + e,
              e);
        }
        log.warn("Status request for core upgrade [{}] failed, will retry", requestId, e);
      }
      if (response == null) {
        timeSource.sleep(CORE_STATUS_RETRY_MS);
      } else {
        final String status = String.valueOf(response.get("STATUS"));
        switch (status) {
          case CoreAdminAsyncTracker.COMPLETED -> {
            return;
          }
          case CoreAdminAsyncTracker.FAILED ->
              throw new SolrException(
                  SolrException.ErrorCode.SERVER_ERROR,
                  "Upgrade failed on core '"
                      + replica.getCoreName()
                      + "': "
                      + response.get("response"));
          case CoreAdminAsyncTracker.RUNNING -> {
            timeSource.sleep(pollMs);
            pollMs = Math.min(pollMs * 2, CORE_STATUS_MAX_POLL_MS);
          }
          default ->
              throw new SolrException(
                  SolrException.ErrorCode.SERVER_ERROR,
                  "Node "
                      + replica.getNodeName()
                      + " no longer knows about the upgrade of core '"
                      + replica.getCoreName()
                      + "' (status '"
                      + status
                      + "'), probably because it restarted. Re-run UPGRADEINDEX to continue.");
        }
      }
    }
  }

  private NamedList<Object> requestCoreStatus(Replica replica, String requestId) throws Exception {
    final ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(CoreAdminParams.ACTION, CoreAdminParams.CoreAdminAction.REQUESTSTATUS.toString());
    params.set(CoreAdminParams.REQUESTID, requestId);
    final var request =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET, ccc.getAdminPath(), SolrRequest.SolrRequestType.ADMIN, params);
    final var client = (HttpJettySolrClient) ccc.getCoreContainer().getDefaultHttpSolrClient();
    // Asynchronous to be able to give up on it long before the client's idle timeout.
    return client
        .requestWithBaseUrl(
            ccc.getZkStateReader().getBaseUrlForNodeName(replica.getNodeName()),
            c -> c.requestAsync(request))
        .get(CORE_STATUS_REQUEST_TIMEOUT_SECS, TimeUnit.SECONDS);
  }

  /** Also fails, before anything is reindexed, if a replica has no update log. */
  private void enableMergePolicy(AdminCmdContext adminCmdContext, List<Replica> replicas) {
    throwOnFailure(sendMergePolicyRequests(adminCmdContext, replicas, "enable"), "Preparation");
  }

  /** Best effort: a merge policy that is left behind only lasts until the core reloads. */
  private void disableMergePolicy(AdminCmdContext adminCmdContext, List<Replica> replicas) {
    try {
      throwOnFailure(sendMergePolicyRequests(adminCmdContext, replicas, "disable"), "Cleanup");
    } catch (Exception e) {
      log.warn("Could not restore the merge policy after UPGRADEINDEX", e);
    }
  }

  private NamedList<Object> sendMergePolicyRequests(
      AdminCmdContext adminCmdContext, List<Replica> replicas, String mode) {
    return sendToReplicas(
        adminCmdContext,
        replicas,
        new ModifiableSolrParams().set("latestVersionMergePolicy", mode));
  }

  /**
   * Sends an UPGRADEINDEX core request to the replicas in parallel, and waits for the responses.
   */
  private NamedList<Object> sendToReplicas(
      AdminCmdContext adminCmdContext, List<Replica> replicas, SolrParams extraParams) {
    final NamedList<Object> results = new NamedList<>();
    final ShardHandler shardHandler = ccc.newShardHandler();
    final ShardRequestTracker tracker =
        CollectionHandlingUtils.syncRequestTracker(adminCmdContext, ccc);
    for (Replica replica : replicas) {
      final ModifiableSolrParams params = new ModifiableSolrParams(extraParams);
      params.set(CoreAdminParams.ACTION, CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString());
      params.set(CoreAdminParams.CORE, replica.getCoreName());
      tracker.sendShardRequest(replica, params, shardHandler);
    }
    tracker.processResponses(results, shardHandler, false, null);
    return results;
  }

  /**
   * Waits until every replica of the shard reports, in the same round, that it has no older-format
   * segments left. Fails right away if the leader still has some: every replica that can reindex
   * has done so, and the others copy the leader. That happens when leadership moved to a TLOG
   * replica that had not copied the upgraded index yet.
   */
  private void waitForAllReplicasUpgraded(
      AdminCmdContext adminCmdContext, String collectionName, String shard, int timeoutSecs)
      throws InterruptedException {
    final TimeOut timeout =
        new TimeOut(timeoutSecs, TimeUnit.SECONDS, ccc.getSolrCloudManager().getTimeSource());
    while (true) {
      final Slice slice = getSlice(collectionName, shard);
      final Map<String, Boolean> upgraded = checkReplicas(adminCmdContext, slice);
      final List<String> pending = replicasNotUpgraded(slice, upgraded);
      if (pending.isEmpty()) {
        return;
      }
      final Replica leader = slice.getLeader();
      if (leader != null && Boolean.FALSE.equals(upgraded.get(leader.getName()))) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "The shard leader, core '"
                + leader.getCoreName()
                + "', still has older-format segments after the upgrade, probably because it became"
                + " leader during the upgrade. Re-run UPGRADEINDEX to upgrade it.");
      }
      if (timeout.hasTimedOut()) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "The documents are reindexed, but these cores did not report an upgraded index within "
                + timeoutSecs
                + "s: "
                + pending
                + ". TLOG and PULL replicas keep copying the index from the leader in the"
                + " background. Re-run UPGRADEINDEX to check them again, with a higher "
                + REPLICA_CONVERGENCE_TIMEOUT_SECS_PARAM
                + " if they need more time.");
      }
      log.info("Shard [{}] is waiting for replicas to copy the upgraded index: {}", shard, pending);
      timeout.sleep(REPLICA_CONVERGENCE_POLL_MS);
    }
  }

  /**
   * Asks every replica whether its index is upgraded.
   *
   * @return the answers by replica name, without the replicas that did not respond
   */
  private Map<String, Boolean> checkReplicas(AdminCmdContext adminCmdContext, Slice slice) {
    return checkReplicas(adminCmdContext, slice.getReplicas(), "indexUpgraded");
  }

  private Map<String, Boolean> checkReplicas(
      AdminCmdContext adminCmdContext, Collection<Replica> replicas, String responseKey) {
    final Map<String, Object> responses =
        CollectionHandlingUtils.successMap(
            sendToReplicas(
                adminCmdContext,
                List.copyOf(replicas),
                new ModifiableSolrParams().set("checkOnly", "true")));
    final Map<String, Boolean> answers = new LinkedHashMap<>();
    for (Replica replica : replicas) {
      final String key =
          CollectionHandlingUtils.requestKey(
              replica, CoreAdminParams.CoreAdminAction.UPGRADEINDEX.toString());
      if (responses.get(key) instanceof NamedList<?> response) {
        answers.put(replica.getName(), Boolean.TRUE.equals(response.get(responseKey)));
      }
    }
    return answers;
  }

  private static List<String> replicasNotUpgraded(Slice slice, Map<String, Boolean> upgraded) {
    return slice.getReplicas().stream()
        .filter(replica -> !Boolean.TRUE.equals(upgraded.get(replica.getName())))
        .map(Replica::getCoreName)
        .toList();
  }

  private static void throwOnFailure(NamedList<Object> results, String step) {
    final Map<String, Object> failures = CollectionHandlingUtils.failureMap(results);
    if (failures.isEmpty()) {
      return;
    }
    final List<String> messages = new ArrayList<>();
    SolrException.ErrorCode code = SolrException.ErrorCode.SERVER_ERROR;
    for (Map.Entry<String, Object> failure : failures.entrySet()) {
      if (failure.getValue() instanceof SolrException e) {
        code = SolrException.ErrorCode.getErrorCode(e.code());
      }
      messages.add(
          failure.getKey()
              + ": "
              + (failure.getValue() instanceof Throwable t ? t.getMessage() : failure.getValue()));
    }
    throw new SolrException(code, step + " failed on " + String.join("; ", messages));
  }

  /**
   * A core can still be upgrading for an earlier run of this command that lost contact with its
   * node, or whose Overseer went away.
   */
  private void ensureNoCoreUpgradeRunning(
      AdminCmdContext adminCmdContext, DocCollection collection) {
    final List<Replica> replicas =
        collection.getActiveSlices().stream()
            .flatMap(slice -> slice.getReplicas().stream())
            .toList();
    final Map<String, Boolean> running = checkReplicas(adminCmdContext, replicas, "upgradeRunning");
    final List<String> busyCores =
        replicas.stream()
            .filter(replica -> Boolean.TRUE.equals(running.get(replica.getName())))
            .map(replica -> replica.getCoreName() + " on " + replica.getNodeName())
            .toList();
    if (!busyCores.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.CONFLICT,
          "UPGRADEINDEX cannot start on collection '"
              + collection.getName()
              + "' because an earlier upgrade is still running on these cores: "
              + busyCores
              + ". Wait until the CoreAdmin action=UPGRADEINDEX with checkOnly=true returns"
              + " upgradeRunning=false for them, then run the command again.");
    }
  }

  /**
   * A shard in recovery could become active during the upgrade without being upgraded. For example,
   * SPLITSHARD releases the collection lock while its sub-shards are still in recovery.
   */
  private static void ensureNoShardInRecovery(DocCollection collection) {
    final List<String> recovering =
        collection.getSlices().stream()
            .filter(slice -> slice.getState() == Slice.State.RECOVERY)
            .map(Slice::getName)
            .toList();
    if (!recovering.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "UPGRADEINDEX cannot run on collection '"
              + collection.getName()
              + "' while a shard is in recovery (e.g. due to an unfinished SPLITSHARD). Shards in"
              + " recovery: "
              + recovering
              + ". Retry when they are active.");
    }
  }

  private void ensureReplicasActive(String collectionName, Slice slice) {
    final Set<String> liveNodes = ccc.getZkStateReader().getClusterState().getLiveNodes();
    final List<String> inactive =
        slice.getReplicas().stream()
            .filter(replica -> !replica.isActive(liveNodes))
            .map(replica -> replica.getCoreName() + " on " + replica.getNodeName())
            .toList();
    if (!inactive.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "UPGRADEINDEX needs every replica to be active, but in shard '"
              + slice.getName()
              + "' of collection '"
              + collectionName
              + "' these are not: "
              + inactive
              + ". Bring them back, or delete them, and retry.");
    }
  }

  private DocCollection getCollection(String collectionName) {
    final ClusterState clusterState = ccc.getZkStateReader().getClusterState();
    final DocCollection collection = clusterState.getCollectionOrNull(collectionName);
    if (collection == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Collection '" + collectionName + "' not found");
    }
    return collection;
  }

  private Slice getSlice(String collectionName, String shard) {
    final Slice slice = getCollection(collectionName).getActiveSlicesMap().get(shard);
    if (slice == null) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Shard '" + shard + "' of collection '" + collectionName + "' is no longer active.");
    }
    return slice;
  }
}
