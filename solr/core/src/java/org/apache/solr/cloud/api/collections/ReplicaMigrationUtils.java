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

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.solr.cloud.ActiveReplicaWatcher;
import org.apache.solr.common.SolrCloseableLatch;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.CollectionStateWatcher;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.CommonAdminParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReplicaMigrationUtils {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * Code to migrate replicas to already chosen nodes. This will create new replicas, and delete the
   * old replicas after the creation is done.
   *
   * <p>If an error occurs during the creation of new replicas, all new replicas will be deleted.
   *
   * @param ccc The collection command context to use from the API that calls this method
   * @param adminCmdContext The context of the originating admin request
   * @param movements a map from replica to the new node that the replica should live on
   * @param parallel whether the replica creations should be done in parallel
   * @param waitForFinalState wait for the final state of all newly created replicas before
   *     continuing
   * @param timeout the amount of time to wait for new replicas to be created
   * @param results push results (successful and failure) onto this list
   * @return whether the command was successful
   */
  static boolean migrateReplicas(
      CollectionCommandContext ccc,
      AdminCmdContext adminCmdContext,
      Map<Replica, String> movements,
      boolean parallel,
      boolean waitForFinalState,
      int timeout,
      NamedList<Object> results)
      throws IOException, InterruptedException, KeeperException {
    // how many leaders are we moving? for these replicas we have to make sure that either:
    // * another existing replica can become a leader, or
    // * we wait until the newly created replica completes recovery (and can become the new leader)
    // If waitForFinalState=true we wait for all replicas
    int numLeaders = 0;
    for (Replica replica : movements.keySet()) {
      if (replica.isLeader() || waitForFinalState) {
        numLeaders++;
      }
    }
    // map of collectionName_coreNodeName to watchers
    Map<String, CollectionStateWatcher> watchers = new HashMap<>();
    List<ZkNodeProps> createdReplicas = new ArrayList<>();

    AtomicBoolean anyOneFailed = new AtomicBoolean(false);
    SolrCloseableLatch countDownLatch =
        new SolrCloseableLatch(movements.size(), ccc.getCloseableToLatchOn());

    SolrCloseableLatch replicasToRecover =
        new SolrCloseableLatch(numLeaders, ccc.getCloseableToLatchOn());

    for (Map.Entry<Replica, String> movement : movements.entrySet()) {
      Replica sourceReplica = movement.getKey();
      String targetNode = movement.getValue();
      String sourceCollection = sourceReplica.getCollection();
      if (log.isInfoEnabled()) {
        log.info(
            "Going to create replica for collection={} shard={} on node={}",
            sourceCollection,
            sourceReplica.getShard(),
            targetNode);
      }

      ZkNodeProps msg =
          sourceReplica
              .toFullProps()
              .plus("parallel", String.valueOf(parallel))
              .plus(CoreAdminParams.NODE, targetNode)
              // this method has its own watcher/latch below, conditioned on waitForFinalState;
              // don't let AddReplicaCmd's own wait run (and block on) first.
              .plus(CommonAdminParams.WAIT_FOR_FINAL_STATE, "false");
      NamedList<Object> nl = new SimpleOrderedMap<>();
      final ZkNodeProps addedReplica =
          new AddReplicaCmd(ccc)
              .addReplica(
                  adminCmdContext
                      .subRequestContext(CollectionParams.CollectionAction.ADDREPLICA)
                      .withClusterState(ccc.getZkStateReader().getClusterState()),
                  msg,
                  nl,
                  () -> {
                    countDownLatch.countDown();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> addFailure = (Map<String, Object>) nl.get("failure");
                    if (addFailure != null) {
                      log.warn(
                          "Failed to create replica for collection={} shard={} on node={}",
                          sourceCollection,
                          sourceReplica.getShard(),
                          targetNode);
                      // one replica creation failed. Make the best attempt to
                      // delete all the replicas created so far in the target
                      // and exit
                      synchronized (results) {
                        CollectionHandlingUtils.failureMap(results).putAll(addFailure);
                        anyOneFailed.set(true);
                      }
                    } else {
                      if (log.isDebugEnabled()) {
                        log.debug(
                            "Successfully created replica for collection={} shard={} on node={}",
                            sourceCollection,
                            sourceReplica.getShard(),
                            targetNode);
                      }
                    }
                  })
              .get(0);

      if (addedReplica != null) {
        createdReplicas.add(addedReplica);
        if (sourceReplica.isLeader() || waitForFinalState) {
          String shardName = sourceReplica.getShard();
          String replicaName = sourceReplica.getName();
          String key = sourceCollection + "_" + replicaName;
          CollectionStateWatcher watcher;
          if (waitForFinalState) {
            watcher =
                new ActiveReplicaWatcher(
                    sourceCollection,
                    null,
                    List.of(addedReplica.getStr(ZkStateReader.CORE_NAME_PROP)),
                    replicasToRecover);
          } else {
            watcher =
                new LeaderRecoveryWatcher(
                    sourceCollection,
                    shardName,
                    replicaName,
                    addedReplica.getStr(ZkStateReader.CORE_NAME_PROP),
                    replicasToRecover);
          }
          watchers.put(key, watcher);
          log.debug("--- adding {}, {}", key, watcher);
          ccc.getZkStateReader().registerCollectionStateWatcher(sourceCollection, watcher);
        } else {
          log.debug("--- not waiting for {}", addedReplica);
        }
      }
    }

    log.debug("Waiting for replicas to be added");
    if (!countDownLatch.await(timeout, TimeUnit.SECONDS)) {
      log.info("Timed out waiting for replicas to be added");
      anyOneFailed.set(true);
    } else {
      log.debug("Finished waiting for replicas to be added");
    }

    // now wait for leader replicas to recover
    log.debug("Waiting for {} leader replicas to recover", numLeaders);
    if (!replicasToRecover.await(timeout, TimeUnit.SECONDS)) {
      if (log.isInfoEnabled()) {
        log.info(
            "Timed out waiting for {} leader replicas to recover", replicasToRecover.getCount());
      }
      anyOneFailed.set(true);
    } else {
      log.debug("Finished waiting for leader replicas to recover");
    }
    // remove the watchers, we're done either way
    for (Map.Entry<String, CollectionStateWatcher> e : watchers.entrySet()) {
      ccc.getZkStateReader().removeCollectionStateWatcher(e.getKey(), e.getValue());
    }
    if (anyOneFailed.get()) {
      log.info("Failed to create some replicas. Cleaning up all newly created replicas.");
      SolrCloseableLatch cleanupLatch =
          new SolrCloseableLatch(createdReplicas.size(), ccc.getCloseableToLatchOn());
      for (ZkNodeProps createdReplica : createdReplicas) {
        NamedList<Object> deleteResult = new SimpleOrderedMap<>();
        try {
          new DeleteReplicaCmd(ccc)
              .deleteReplica(
                  adminCmdContext
                      .subRequestContext(CollectionParams.CollectionAction.DELETEREPLICA)
                      .withClusterState(ccc.getZkStateReader().getClusterState()),
                  createdReplica.plus("parallel", "true"),
                  deleteResult,
                  () -> {
                    cleanupLatch.countDown();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> deleteFailure =
                        (Map<String, Object>) deleteResult.get("failure");
                    if (deleteFailure != null) {
                      synchronized (results) {
                        CollectionHandlingUtils.failureMap(results).putAll(deleteFailure);
                      }
                    }
                  });
        } catch (KeeperException e) {
          cleanupLatch.countDown();
          log.warn("Error deleting replica ", e);
        } catch (Exception e) {
          log.warn("Error deleting replica ", e);
          cleanupLatch.countDown();
          throw e;
        }
      }
      cleanupLatch.await(5, TimeUnit.MINUTES);
      return false;
    }

    // we have reached this far, meaning all replicas should have been recreated.
    // now cleanup the original replicas
    return cleanupReplicas(results, adminCmdContext, movements.keySet(), ccc);
  }

  static boolean cleanupReplicas(
      NamedList<Object> results,
      AdminCmdContext adminCmdContext,
      Collection<Replica> sourceReplicas,
      CollectionCommandContext ccc)
      throws IOException, InterruptedException {
    SolrCloseableLatch cleanupLatch =
        new SolrCloseableLatch(sourceReplicas.size(), ccc.getCloseableToLatchOn());
    for (Replica sourceReplica : sourceReplicas) {
      String coll = sourceReplica.getCollection();
      String shard = sourceReplica.getShard();
      String type = sourceReplica.getType().toString();
      String node = sourceReplica.getNodeName();
      log.info(
          "Deleting replica type={} for collection={} shard={} on node={}",
          type,
          coll,
          shard,
          node);
      NamedList<Object> deleteResult = new SimpleOrderedMap<>();
      try {
        ZkNodeProps cmdMessage = sourceReplica.toFullProps();
        new DeleteReplicaCmd(ccc)
            .deleteReplica(
                adminCmdContext
                    .subRequestContext(CollectionParams.CollectionAction.DELETEREPLICA)
                    .withClusterState(ccc.getZkStateReader().getClusterState()),
                cmdMessage.plus("parallel", "true"),
                deleteResult,
                () -> {
                  cleanupLatch.countDown();
                  @SuppressWarnings("unchecked")
                  Map<String, Object> deleteFailure =
                      (Map<String, Object>) deleteResult.get("failure");
                  if (deleteFailure != null) {
                    log.warn(
                        "Failed to delete replica for collection={} shard={} on node={}",
                        coll,
                        shard,
                        node);
                    synchronized (results) {
                      CollectionHandlingUtils.failureMap(results).putAll(deleteFailure);
                    }
                  }
                });
      } catch (KeeperException e) {
        log.warn("Error deleting ", e);
        cleanupLatch.countDown();
      } catch (Exception e) {
        log.warn("Error deleting ", e);
        cleanupLatch.countDown();
        throw e;
      }
    }
    log.debug("Waiting for delete node action to complete");
    return cleanupLatch.await(5, TimeUnit.MINUTES);
  }

  static List<Replica> getReplicasOfNodes(Collection<String> nodeNames, ClusterState state) {
    return state
        .collectionStream()
        .flatMap(dc -> dc.getSlices().stream())
        .flatMap(s -> s.getReplicas().stream())
        .filter(r -> nodeNames.contains(r.getNodeName()))
        .toList();
  }

  static List<Replica> getReplicasOfNode(String nodeName, ClusterState state) {
    return state
        .collectionStream()
        .flatMap(dc -> dc.getSlices().stream())
        .flatMap(s -> s.getReplicas().stream())
        .filter(r -> nodeName.equals(r.getNodeName()))
        .toList();
  }
}
