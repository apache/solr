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
package org.apache.solr.cloud;

import java.lang.invoke.MethodHandles;
import java.util.EnumSet;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.solr.cloud.api.collections.CollectionHandlingUtils;
import org.apache.solr.cloud.overseer.OverseerAction;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkCoreNodeProps;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.logging.MDCLoggingContext;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.update.PeerSync;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.RefCounted;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.SessionExpiredException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class ShardLeaderElectionContext extends ShardLeaderElectionContextBase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final EnumSet<Replica.Type> leaderEligibleReplicaTypes =
      CollectionHandlingUtils.leaderEligibleReplicaTypes();

  private final CoreContainer cc;
  private final SyncStrategy syncStrategy;
  private final DistributedClusterStateUpdater distributedClusterStateUpdater;

  private volatile boolean isClosed = false;

  public ShardLeaderElectionContext(
      LeaderElector leaderElector,
      final String shardId,
      final String collection,
      final String coreNodeName,
      ZkNodeProps props,
      ZkController zkController,
      CoreContainer cc) {
    super(leaderElector, shardId, collection, coreNodeName, props, zkController);
    this.cc = cc;
    this.syncStrategy = new SyncStrategy(cc);
    this.distributedClusterStateUpdater = zkController.getDistributedClusterStateUpdater();
  }

  @Override
  public void close() {
    super.close();
    this.isClosed = true;
    syncStrategy.close();
  }

  /**
   * Internally check whether we should abort the election process. This returns true if either this
   * context was explicitly closed, or Solr server is being shut down.
   */
  private boolean shouldAbort() {
    return isClosed || cc.isShutDown();
  }

  @Override
  public void cancelElection() throws InterruptedException, KeeperException {
    String coreName = leaderProps.getStr(ZkStateReader.CORE_NAME_PROP);
    try (SolrCore core = cc.getCore(coreName)) {
      if (core != null) {
        core.getCoreDescriptor().getCloudDescriptor().setLeader(false);
      }
    }

    super.cancelElection();
  }

  @Override
  public ElectionContext copy() {
    ShardLeaderElectionContext context =
        new ShardLeaderElectionContext(
            leaderElector, shardId, collection, id, leaderProps, zkController, cc);
    context.leaderSeqPath = this.leaderSeqPath;
    context.leaderZkNodeParentVersion = this.leaderZkNodeParentVersion;
    return context;
  }

  /*
   * weAreReplacement: has someone else been the leader already?
   */
  @Override
  void runLeaderProcess(boolean weAreReplacement) throws KeeperException, InterruptedException {
    String coreName = leaderProps.getStr(ZkStateReader.CORE_NAME_PROP);
    ActionThrottle lt;
    try (SolrCore core = cc.getCore(coreName)) {
      if (core == null) {
        // shutdown or removed
        return;
      }
      MDCLoggingContext.setCore(core);
      lt = core.getUpdateHandler().getSolrCoreState().getLeaderThrottle();
    }

    try {
      lt.minimumWaitBetweenActions();
      lt.markAttemptingAction();

      int leaderVoteWait = cc.getZkController().getLeaderVoteWait();

      log.debug(
          "Running the leader process for shard={} and weAreReplacement={} and leaderVoteWait={}",
          shardId,
          weAreReplacement,
          leaderVoteWait);
      if (zkController
              .getClusterState()
              .getCollection(collection)
              .getSlice(shardId)
              .getNumLeaderReplicas()
          > 1) {
        // Clear the leader in clusterstate. We only need to worry about this if there is actually
        // more than one replica.
        MapWriter m =
            ew ->
                ew.put(Overseer.QUEUE_OPERATION, OverseerAction.LEADER.toLower())
                    .put(ZkStateReader.SHARD_ID_PROP, shardId)
                    .put(ZkStateReader.COLLECTION_PROP, collection);
        if (distributedClusterStateUpdater.isDistributedStateUpdate()) {
          distributedClusterStateUpdater.doSingleStateUpdate(
              DistributedClusterStateUpdater.MutatingCommand.SliceSetShardLeader,
              new ZkNodeProps(m),
              zkController.getSolrCloudManager(),
              zkStateReader);
        } else {
          zkController.getOverseer().getStateUpdateQueue().offer(m);
        }
      }

      if (!weAreReplacement) {
        waitForReplicasToComeUp(leaderVoteWait);
      }

      if (shouldAbort()) {
        // Solr is shutting down or the ZooKeeper session expired while waiting for replicas. If the
        // later, we cannot be sure we are still the leader, so we should bail out. The OnReconnect
        // handler will re-register the cores and handle a new leadership election.
        return;
      }

      Replica.Type replicaType;
      String coreNodeName;
      boolean setTermToMax = false;
      boolean cancelledRecovery = false;
      try (SolrCore core = cc.getCore(coreName)) {

        if (core == null) {
          return;
        }

        replicaType = core.getCoreDescriptor().getCloudDescriptor().getReplicaType();
        coreNodeName = core.getCoreDescriptor().getCloudDescriptor().getCoreNodeName();
        // should I be leader?
        ZkShardTerms zkShardTerms = zkController.getShardTerms(collection, shardId);
        if (zkShardTerms.registered(coreNodeName) && !zkShardTerms.canBecomeLeader(coreNodeName)) {
          if (!waitForEligibleBecomeLeaderAfterTimeout(
              zkShardTerms, coreNodeName, leaderVoteWait)) {
            rejoinLeaderElection(core, false);
            return;
          } else {
            // only log an error if this replica win the election
            setTermToMax = true;
          }
        }

        if (shouldAbort()) {
          return;
        }

        log.info("I may be the new leader - try and sync");

        // we are going to attempt to be the leader
        // first cancel any current recovery
        cancelledRecovery = true;
        core.getUpdateHandler().getSolrCoreState().cancelRecovery();

        if (weAreReplacement && !core.readOnly) {
          // wait a moment for any floating updates to finish
          try {
            Thread.sleep(2500);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SolrException(SolrException.ErrorCode.SERVICE_UNAVAILABLE, e);
          }
        }

        boolean success = false;
        try {
          PeerSync.PeerSyncResult result =
              syncStrategy.sync(zkController, core, leaderProps, weAreReplacement, true);
          success = result.isSuccess();
        } catch (Exception e) {
          log.error("Exception while trying to sync", e);
        }

        // solrcloud_debug
        if (log.isDebugEnabled()) {
          try {
            RefCounted<SolrIndexSearcher> searchHolder = core.getNewestSearcher(false);
            SolrIndexSearcher searcher = searchHolder.get();
            try {
              if (log.isDebugEnabled()) {
                log.debug(
                    "{} synced {}",
                    core.getCoreContainer().getZkController().getNodeName(),
                    searcher.count(MatchAllDocsQuery.INSTANCE));
              }
            } finally {
              searchHolder.decref();
            }
          } catch (Exception e) {
            log.error("Error in solrcloud_debug block", e);
          }
        }
        if (!success) {
          rejoinLeaderElection(core, cancelledRecovery);
          return;
        }
      }

      if (!shouldAbort()) {
        try {
          if (replicaType.replicateFromLeader) {
            // stop replicate from old leader
            zkController.stopReplicationFromLeader(coreName);
          }
          if (replicaType == Replica.Type.TLOG) {
            if (weAreReplacement) {
              try (SolrCore core = cc.getCore(coreName)) {
                Future<UpdateLog.RecoveryInfo> future =
                    core.getUpdateHandler().getUpdateLog().recoverFromCurrentLog();
                if (future != null) {
                  log.info("Replaying tlog before become new leader");
                  future.get();
                } else {
                  log.info("New leader does not have old tlog to replay");
                }
              }
            }
          }
          // in case of leaderVoteWait timeout, a replica with lower term can win the election
          if (setTermToMax) {
            log.error(
                "WARNING: Potential data loss -- Replica {} became leader after timeout (leaderVoteWait) {}",
                "without being up-to-date with the previous leader",
                coreNodeName);
            zkController.getShardTerms(collection, shardId).setTermEqualsToLeader(coreNodeName);
          }
          super.runLeaderProcess(weAreReplacement);
          try (SolrCore core = cc.getCore(coreName)) {
            if (core != null) {
              core.getCoreDescriptor().getCloudDescriptor().setLeader(true);
              publishActiveIfRegisteredAndNotActive(core);
            } else {
              return;
            }
          }
          if (log.isInfoEnabled()) {
            log.info(
                "I am the new leader: {} {}", ZkCoreNodeProps.getCoreUrl(leaderProps), shardId);
          }

          // we made it as leader - send any recovery requests we need to
          syncStrategy.requestRecoveries();

        } catch (SessionExpiredException e) {
          throw new SolrException(
              ErrorCode.SERVER_ERROR,
              "ZK session expired - cancelling election for " + collection + " " + shardId);
        } catch (Exception e) {
          log.error("There was a problem trying to register as the leader", e);

          try (SolrCore core = cc.getCore(coreName)) {

            if (core == null) {
              if (log.isDebugEnabled()) {
                log.debug(
                    "SolrCore not found: {} in {}",
                    coreName,
                    CloudUtil.getLoadedCoreNamesAsString(cc));
              }
              return;
            }

            core.getCoreDescriptor().getCloudDescriptor().setLeader(false);

            // we could not publish ourselves as leader - try and rejoin election
            try {
              rejoinLeaderElection(core, cancelledRecovery);
            } catch (SessionExpiredException exc) {
              throw new SolrException(
                  ErrorCode.SERVER_ERROR,
                  "ZK session expired - cancelling election for " + collection + " " + shardId);
            }
          }
        }
      } else {
        // Any recovery cancelled above is not restarted here. Aborting means the core is closing,
        // or the ZooKeeper session expired, in which case the core is registered again and
        // recovers on reconnect.
        cancelElection();
      }
    } finally {
      MDCLoggingContext.clear();
    }
  }

  /**
   * Wait for other replicas with higher terms participate in the electioon
   *
   * @return true if after {@code timeout} there are no other replicas with higher term participate
   *     in the election, false if otherwise
   */
  private boolean waitForEligibleBecomeLeaderAfterTimeout(
      ZkShardTerms zkShardTerms, String coreNodeName, int timeout) throws InterruptedException {
    long timeoutAt =
        System.nanoTime() + TimeUnit.NANOSECONDS.convert(timeout, TimeUnit.MILLISECONDS);
    while (!shouldAbort()) {
      if (System.nanoTime() > timeoutAt) {
        log.warn(
            "After waiting for {}ms, no other potential leader was found, {} try to become leader anyway (core_term:{}, highest_term:{})",
            timeout,
            coreNodeName,
            zkShardTerms.getTerm(coreNodeName),
            zkShardTerms.getHighestTerm());
        return true;
      }
      if (replicasWithHigherTermParticipated(zkShardTerms, coreNodeName)) {
        log.info(
            "Can't become leader, other replicas with higher term participated in leader election");
        return false;
      }
      Thread.sleep(500L);
    }
    return false;
  }

  /**
   * Do other replicas with higher term participated in the election
   *
   * @return true if other replicas with higher term participated in the election, false if
   *     otherwise
   */
  private boolean replicasWithHigherTermParticipated(
      ZkShardTerms zkShardTerms, String coreNodeName) {
    ClusterState clusterState = zkController.getClusterState();
    DocCollection docCollection = clusterState.getCollectionOrNull(collection);
    Slice slices = (docCollection == null) ? null : docCollection.getSlice(shardId);
    if (slices == null) return false;

    long replicaTerm = zkShardTerms.getTerm(coreNodeName);
    boolean isRecovering = zkShardTerms.isRecovering(coreNodeName);

    for (Replica replica : slices.getReplicas()) {
      if (replica.getName().equals(coreNodeName)) continue;

      if (clusterState.getLiveNodes().contains(replica.getNodeName())) {
        long otherTerm = zkShardTerms.getTerm(replica.getName());
        boolean isOtherReplicaRecovering = zkShardTerms.isRecovering(replica.getName());

        if (isRecovering && !isOtherReplicaRecovering) return true;
        if (otherTerm > replicaTerm) return true;
      }
    }
    return false;
  }

  public void publishActiveIfRegisteredAndNotActive(SolrCore core) throws Exception {
    if (core.getCoreDescriptor().getCloudDescriptor().hasRegistered()) {
      ZkStateReader zkStateReader = zkController.getZkStateReader();
      zkStateReader.forceUpdateCollection(collection);
      ClusterState clusterState = zkStateReader.getClusterState();
      Replica rep =
          getReplica(
              clusterState, collection, leaderProps.getStr(ZkStateReader.CORE_NODE_NAME_PROP));
      if (rep == null) return;
      if (rep.getState() != Replica.State.ACTIVE
          || core.getCoreDescriptor().getCloudDescriptor().getLastPublished()
              != Replica.State.ACTIVE) {
        log.debug(
            "We have become the leader after core registration but are not in an ACTIVE state - publishing ACTIVE");
        zkController.publish(core.getCoreDescriptor(), Replica.State.ACTIVE);
      }
    }
  }

  private Replica getReplica(ClusterState clusterState, String collectionName, String replicaName) {
    if (clusterState == null) return null;
    final DocCollection docCollection = clusterState.getCollectionOrNull(collectionName);
    if (docCollection == null) return null;
    return docCollection.getReplica(replicaName);
  }

  // returns true if all replicas are found to be up, false if not
  private boolean waitForReplicasToComeUp(int timeoutms) throws InterruptedException {
    long timeoutAt =
        System.nanoTime() + TimeUnit.NANOSECONDS.convert(timeoutms, TimeUnit.MILLISECONDS);
    final String shardsElectZkPath = electionPath + LeaderElector.ELECTION_NODE;

    DocCollection docCollection = zkController.getClusterState().getCollectionOrNull(collection);
    Slice slices = (docCollection == null) ? null : docCollection.getSlice(shardId);
    int cnt = 0;
    while (!shouldAbort()) {
      // wait for everyone to be up
      if (slices != null) {
        int found = 0;
        try {
          found = zkClient.getChildren(shardsElectZkPath, null).size();
        } catch (KeeperException e) {
          if (e instanceof KeeperException.SessionExpiredException) {
            // if the session has expired, then another election will be launched, so
            // quit here
            throw new SolrException(
                ErrorCode.SERVER_ERROR,
                "ZK session expired - cancelling election for " + collection + " " + shardId);
          }
          log.error("Error checking for the number of election participants", e);
        }

        // on startup and after connection timeout, wait for all known shards
        if (found >= slices.getReplicas(leaderEligibleReplicaTypes).size()) {
          log.info("Enough replicas found to continue.");
          return true;
        } else {
          if (cnt % 40 == 0) {
            if (log.isInfoEnabled()) {
              log.info(
                  "Waiting until we see more replicas up for shard {}: total={} found={} timeout in={}ms",
                  shardId,
                  slices.getReplicas(leaderEligibleReplicaTypes).size(),
                  found,
                  TimeUnit.MILLISECONDS.convert(
                      timeoutAt - System.nanoTime(), TimeUnit.NANOSECONDS));
            }
          }
        }

        if (System.nanoTime() > timeoutAt) {
          log.info(
              "Was waiting for replicas to come up, but they are taking too long - assuming they won't come back till later");
          return false;
        }
      } else {
        log.warn("Shard not found: {} for collection {}", shardId, collection);

        return false;
      }

      Thread.sleep(500);
      docCollection = zkController.getClusterState().getCollectionOrNull(collection);
      slices = (docCollection == null) ? null : docCollection.getSlice(shardId);
      cnt++;
    }
    return false;
  }

  /**
   * @param cancelledRecovery whether this replica cancelled any running recovery to attempt to
   *     become leader. If it was recovering, the recovery is restarted here, since the new leader
   *     will not ask a replica that is already recovering at the current term to recover.
   */
  private void rejoinLeaderElection(SolrCore core, boolean cancelledRecovery)
      throws InterruptedException, KeeperException {
    // remove our ephemeral and re join the election
    if (cc.isShutDown()) {
      log.debug("Not rejoining election because CoreContainer is closed");
      return;
    }

    log.info("There may be a better leader candidate than us - rejoining the election");

    cancelElection();

    // Checked now rather than when cancelling, so that a recovery that published RECOVERING just
    // before it was cancelled is still restarted
    if (cancelledRecovery && isRecovering(core)) {
      log.info("Restarting the recovery that was cancelled to attempt to become leader");
      core.getUpdateHandler().getSolrCoreState().doRecovery(cc, core.getCoreDescriptor());
    }

    leaderElector.joinElection(this, true);
  }

  private boolean isRecovering(SolrCore core) {
    CloudDescriptor cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
    return cloudDescriptor.getLastPublished() == Replica.State.RECOVERING
        || zkController
            .getShardTerms(collection, shardId)
            .isRecovering(cloudDescriptor.getCoreNodeName());
  }
}
