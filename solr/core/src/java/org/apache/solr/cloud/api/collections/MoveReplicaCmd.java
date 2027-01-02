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

import static org.apache.solr.cloud.api.collections.CollectionHandlingUtils.SKIP_CREATE_REPLICA_IN_CLUSTER_STATE;
import static org.apache.solr.common.cloud.ZkStateReader.COLLECTION_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.REPLICA_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.SHARD_ID_PROP;
import static org.apache.solr.common.params.CollectionAdminParams.FOLLOW_ALIASES;
import static org.apache.solr.common.params.CommonAdminParams.IN_PLACE_MOVE;
import static org.apache.solr.common.params.CommonAdminParams.TIMEOUT;
import static org.apache.solr.common.params.CommonAdminParams.WAIT_FOR_FINAL_STATE;
import static org.apache.solr.common.params.CommonAdminParams.WAIT_FOR_FINAL_STATE_DEFAULT_PROP;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.solr.cloud.ActiveReplicaWatcher;
import org.apache.solr.common.SolrCloseableLatch;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MoveReplicaCmd implements CollApiCmds.CollectionApiCommand {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final CollectionCommandContext ccc;

  public MoveReplicaCmd(CollectionCommandContext ccc) {
    this.ccc = ccc;
  }

  @Override
  public void call(AdminCmdContext adminCmdContext, ZkNodeProps message, NamedList<Object> results)
      throws Exception {
    moveReplica(adminCmdContext, message, results);
  }

  private void moveReplica(
      AdminCmdContext adminCmdContext, ZkNodeProps message, NamedList<Object> results)
      throws Exception {
    if (log.isDebugEnabled()) {
      log.debug("moveReplica() : {}", Utils.toJSONString(message));
    }
    CollectionHandlingUtils.checkRequired(message, COLLECTION_PROP, CollectionParams.TARGET_NODE);
    String extCollection = message.getStr(COLLECTION_PROP);
    String targetNode = message.getStr(CollectionParams.TARGET_NODE);
    boolean waitForFinalState =
        CollectionHandlingUtils.getBoolWithEnvFallback(
            message, WAIT_FOR_FINAL_STATE, WAIT_FOR_FINAL_STATE_DEFAULT_PROP, false);
    boolean inPlaceMove = message.getBool(IN_PLACE_MOVE, true);
    int timeout = message.getInt(TIMEOUT, 10 * 60); // 10 minutes

    boolean followAliases = message.getBool(FOLLOW_ALIASES, false);
    String collection;
    if (followAliases) {
      collection =
          ccc.getSolrCloudManager().getClusterStateProvider().resolveSimpleAlias(extCollection);
    } else {
      collection = extCollection;
    }

    DocCollection coll = adminCmdContext.getClusterState().getCollection(collection);
    checkTargetNodeLive(adminCmdContext.getClusterState(), targetNode);
    Replica replica =
        selectReplica(
            coll,
            message.getStr(REPLICA_PROP),
            message.getStr(CollectionParams.SOURCE_NODE),
            message.getStr(SHARD_ID_PROP));

    log.info("Replica will be moved to node {}: {}", targetNode, replica);
    Slice slice = null;
    for (Slice s : coll.getSlices()) {
      if (s.getReplicas().contains(replica)) {
        slice = s;
      }
    }
    assert slice != null;
    Object dataDir = replica.get("dataDir");
    boolean isSharedFS =
        replica.getBool(ZkStateReader.SHARED_STORAGE_PROP, false) && dataDir != null;

    if (isSharedFS && inPlaceMove) {
      log.debug("-- moveSharedFsReplica");
      moveSharedFsReplica(
          adminCmdContext,
          results,
          dataDir.toString(),
          targetNode,
          replica,
          timeout,
          waitForFinalState);
    } else {
      log.debug("-- moveNormalReplica (inPlaceMove={}, isSharedFS={}", inPlaceMove, isSharedFS);
      moveNormalReplica(
          adminCmdContext, results, targetNode, coll, replica, slice, timeout, waitForFinalState);
    }
  }

  private void moveSharedFsReplica(
      AdminCmdContext adminCmdContext,
      NamedList<Object> results,
      String dataDir,
      String targetNode,
      Replica replica,
      int timeout,
      boolean waitForFinalState)
      throws Exception {
    String skipCreateReplicaInClusterState = "true";
    if (adminCmdContext.getClusterState().getLiveNodes().contains(replica.getNodeName())) {
      skipCreateReplicaInClusterState = "false";
      ZkNodeProps removeReplicasProps =
          new ZkNodeProps(
              COLLECTION_PROP, replica.getCollection(),
              SHARD_ID_PROP, replica.getShard(),
              REPLICA_PROP, replica.getName());
      removeReplicasProps.getProperties().put(CoreAdminParams.DELETE_DATA_DIR, false);
      removeReplicasProps.getProperties().put(CoreAdminParams.DELETE_INDEX, false);
      NamedList<Object> deleteResult = new SimpleOrderedMap<>();
      try {
        new DeleteReplicaCmd(ccc)
            .deleteReplica(
                adminCmdContext.subRequestContext(CollectionParams.CollectionAction.DELETEREPLICA),
                removeReplicasProps,
                deleteResult,
                null);
      } catch (SolrException e) {
        // assume this failed completely so there's nothing to roll back
        deleteResult.add("failure", e.toString());
      }
      if (deleteResult.get("failure") != null) {
        String errorString =
            String.format(
                Locale.ROOT,
                "Failed to cleanup replica collection=%s shard=%s name=%s, failure=%s",
                replica.getCollection(),
                replica.getShard(),
                replica.getName(),
                deleteResult.get("failure"));
        log.warn(errorString);
        results.add("failure", errorString);
        return;
      }

      try {
        ccc.getZkStateReader()
            .waitForState(
                replica.getCollection(),
                20L,
                TimeUnit.SECONDS,
                c -> c.getReplica(replica.getName()) != null);
      } catch (TimeoutException e) {
        results.add("failure", "Still see deleted replica in clusterstate!");
        return;
      }
    }

    String ulogDir = replica.getStr(CoreAdminParams.ULOG_DIR);
    ZkNodeProps addReplicasProps =
        new ZkNodeProps(
            COLLECTION_PROP,
            replica.getCollection(),
            SHARD_ID_PROP,
            replica.getShard(),
            CoreAdminParams.NODE,
            targetNode,
            CoreAdminParams.CORE_NODE_NAME,
            replica.getName(),
            CoreAdminParams.NAME,
            replica.getCoreName(),
            WAIT_FOR_FINAL_STATE,
            String.valueOf(waitForFinalState),
            SKIP_CREATE_REPLICA_IN_CLUSTER_STATE,
            skipCreateReplicaInClusterState,
            CoreAdminParams.ULOG_DIR,
            ulogDir,
            CoreAdminParams.DATA_DIR,
            dataDir,
            ZkStateReader.REPLICA_TYPE,
            replica.getType().name());

    NamedList<Object> addResult = new SimpleOrderedMap<>();
    try {
      new AddReplicaCmd(ccc)
          .addReplica(
              adminCmdContext
                  .subRequestContext(CollectionParams.CollectionAction.ADDREPLICA)
                  .withClusterState(ccc.getZkStateReader().getClusterState()),
              addReplicasProps,
              addResult,
              null);
    } catch (Exception e) {
      // fatal error - try rolling back
      String errorString =
          String.format(
              Locale.ROOT,
              "Failed to create replica for collection=%s shard=%s" + " on node=%s, failure=%s",
              replica.getCollection(),
              replica.getShard(),
              targetNode,
              addResult.get("failure"));
      results.add("failure", errorString);
      log.warn("Error adding replica {} - trying to roll back...", addReplicasProps, e);
      addReplicasProps = addReplicasProps.plus(CoreAdminParams.NODE, replica.getNodeName());
      NamedList<Object> rollback = new SimpleOrderedMap<>();
      new AddReplicaCmd(ccc)
          .addReplica(
              adminCmdContext
                  .subRequestContext(CollectionParams.CollectionAction.ADDREPLICA)
                  .withClusterState(ccc.getZkStateReader().getClusterState()),
              addReplicasProps,
              rollback,
              null);
      if (rollback.get("failure") != null) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Fatal error during MOVEREPLICA of "
                + replica
                + ", collection may be inconsistent: "
                + rollback.get("failure"));
      }
      return;
    }
    if (addResult.get("failure") != null) {
      String errorString =
          String.format(
              Locale.ROOT,
              "Failed to create replica for collection=%s shard=%s" + " on node=%s, failure=%s",
              replica.getCollection(),
              replica.getShard(),
              targetNode,
              addResult.get("failure"));
      log.warn(errorString);
      results.add("failure", errorString);
      log.debug("--- trying to roll back...");
      // try to roll back
      addReplicasProps = addReplicasProps.plus(CoreAdminParams.NODE, replica.getNodeName());
      NamedList<Object> rollback = new SimpleOrderedMap<>();
      try {
        new AddReplicaCmd(ccc)
            .addReplica(
                adminCmdContext
                    .subRequestContext(CollectionParams.CollectionAction.ADDREPLICA)
                    .withClusterState(ccc.getZkStateReader().getClusterState()),
                addReplicasProps,
                rollback,
                null);
      } catch (Exception e) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Fatal error during MOVEREPLICA of " + replica + ", collection may be inconsistent!",
            e);
      }
      if (rollback.get("failure") != null) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Fatal error during MOVEREPLICA of "
                + replica
                + ", collection may be inconsistent! Failure: "
                + rollback.get("failure"));
      }
    } else {
      String successString =
          String.format(
              Locale.ROOT,
              "MOVEREPLICA action completed successfully, moved replica=%s at node=%s "
                  + "to replica=%s at node=%s",
              replica.getCoreName(),
              replica.getNodeName(),
              replica.getCoreName(),
              targetNode);
      results.add("success", successString);
    }
  }

  private void moveNormalReplica(
      AdminCmdContext adminCmdContext,
      NamedList<Object> results,
      String targetNode,
      DocCollection coll,
      Replica replica,
      Slice slice,
      int timeout,
      boolean waitForFinalState)
      throws Exception {
    String newCoreName =
        Assign.buildSolrCoreName(
            ccc.getSolrCloudManager().getDistribStateManager(),
            coll,
            slice.getName(),
            replica.getType());
    ZkNodeProps addReplicasProps =
        new ZkNodeProps(
            COLLECTION_PROP,
            coll.getName(),
            SHARD_ID_PROP,
            slice.getName(),
            CoreAdminParams.NODE,
            targetNode,
            CoreAdminParams.NAME,
            newCoreName,
            ZkStateReader.REPLICA_TYPE,
            replica.getType().name(),
            // this method has its own watcher/latch below, conditioned on waitForFinalState;
            // don't let AddReplicaCmd's own wait run (and block on) first.
            WAIT_FOR_FINAL_STATE,
            "false");

    NamedList<Object> addResult = new SimpleOrderedMap<>();
    SolrCloseableLatch countDownLatch = new SolrCloseableLatch(1, ccc.getCloseableToLatchOn());
    ActiveReplicaWatcher watcher = null;
    ZkNodeProps props =
        new AddReplicaCmd(ccc)
            .addReplica(
                adminCmdContext.subRequestContext(CollectionParams.CollectionAction.ADDREPLICA),
                addReplicasProps,
                addResult,
                null)
            .get(0);
    log.debug("props {}", props);
    if (replica.equals(slice.getLeader()) || waitForFinalState) {
      watcher =
          new ActiveReplicaWatcher(coll.getName(), null, List.of(newCoreName), countDownLatch);
      log.debug("-- registered watcher {}", watcher);
      ccc.getZkStateReader().registerCollectionStateWatcher(coll.getName(), watcher);
    }
    if (addResult.get("failure") != null) {
      String errorString =
          String.format(
              Locale.ROOT,
              "Failed to create replica for collection=%s shard=%s" + " on node=%s, failure=%s",
              coll.getName(),
              slice.getName(),
              targetNode,
              addResult.get("failure"));
      log.warn(errorString);
      results.add("failure", errorString);
      if (watcher != null) { // unregister
        ccc.getZkStateReader().removeCollectionStateWatcher(coll.getName(), watcher);
      }
      return;
    }
    // wait for the other replica to be active if the source replica was a leader
    if (watcher != null) {
      try {
        log.debug("Waiting for leader's replica to recover.");
        if (!countDownLatch.await(timeout, TimeUnit.SECONDS)) {
          String errorString =
              String.format(
                  Locale.ROOT,
                  "Timed out waiting for leader's replica to recover, collection=%s shard=%s"
                      + " on node=%s",
                  coll.getName(),
                  slice.getName(),
                  targetNode);
          log.warn(errorString);
          results.add("failure", errorString);
          return;
        } else {
          if (log.isDebugEnabled()) {
            log.debug("Replica {} is active - deleting the source...", watcher.getActiveReplicas());
          }
        }
      } finally {
        ccc.getZkStateReader().removeCollectionStateWatcher(coll.getName(), watcher);
      }
    }

    ZkNodeProps removeReplicasProps =
        new ZkNodeProps(
            COLLECTION_PROP, coll.getName(),
            SHARD_ID_PROP, slice.getName(),
            REPLICA_PROP, replica.getName());
    NamedList<Object> deleteResult = new SimpleOrderedMap<>();
    try {
      new DeleteReplicaCmd(ccc)
          .deleteReplica(
              adminCmdContext.subRequestContext(CollectionParams.CollectionAction.DELETEREPLICA),
              removeReplicasProps,
              deleteResult,
              null);
    } catch (SolrException e) {
      deleteResult.add("failure", e.toString());
    }
    if (deleteResult.get("failure") != null) {
      String errorString =
          String.format(
              Locale.ROOT,
              "Failed to cleanup replica collection=%s shard=%s name=%s, failure=%s",
              coll.getName(),
              slice.getName(),
              replica.getName(),
              deleteResult.get("failure"));
      log.warn(errorString);
      results.add("failure", errorString);
    } else {
      String successString =
          String.format(
              Locale.ROOT,
              "MOVEREPLICA action completed successfully, moved replica=%s at node=%s "
                  + "to replica=%s at node=%s",
              replica.getCoreName(),
              replica.getNodeName(),
              newCoreName,
              targetNode);
      results.add("success", successString);
    }
  }

  /** Throws if {@code targetNode} is not a live node. */
  public static void checkTargetNodeLive(ClusterState clusterState, String targetNode) {
    if (!clusterState.getLiveNodes().contains(targetNode)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Target node: " + targetNode + " not in live nodes: " + clusterState.getLiveNodes());
    }
  }

  /**
   * Picks the replica to move: by name if {@code replicaName} is set, otherwise a random replica of
   * {@code shardId} hosted on {@code sourceNode}.
   */
  public static Replica selectReplica(
      DocCollection coll, String replicaName, String sourceNode, String shardId) {
    if (replicaName != null) {
      Replica replica = coll.getReplica(replicaName);
      if (replica == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Collection: " + coll.getName() + " replica: " + replicaName + " does not exist");
      }
      return replica;
    }
    if (sourceNode == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "'" + CollectionParams.SOURCE_NODE + "' is a required param");
    }
    if (shardId == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "'" + SHARD_ID_PROP + "' is a required param");
    }
    Slice slice = coll.getSlice(shardId);
    List<Replica> sliceReplicas =
        slice == null
            ? new ArrayList<>()
            : new ArrayList<>(slice.getReplicas(r -> sourceNode.equals(r.getNodeName())));
    if (sliceReplicas.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Collection: "
              + coll.getName()
              + " node: "
              + sourceNode
              + " does not have any replica belonging to shard: "
              + shardId);
    }
    Collections.shuffle(sliceReplicas, Utils.RANDOM);
    return sliceReplicas.iterator().next();
  }
}
