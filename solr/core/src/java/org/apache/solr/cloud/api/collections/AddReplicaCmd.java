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

import static org.apache.solr.cloud.api.collections.CollectionHandlingUtils.CREATE_NODE_SET;
import static org.apache.solr.cloud.api.collections.CollectionHandlingUtils.SKIP_CREATE_REPLICA_IN_CLUSTER_STATE;
import static org.apache.solr.common.cloud.ZkStateReader.COLLECTION_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.CORE_NAME_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.SHARD_ID_PROP;
import static org.apache.solr.common.params.CollectionAdminParams.COLL_CONF;
import static org.apache.solr.common.params.CollectionAdminParams.FOLLOW_ALIASES;
import static org.apache.solr.common.params.CollectionParams.CollectionAction.ADDREPLICA;
import static org.apache.solr.common.params.CommonAdminParams.TIMEOUT;
import static org.apache.solr.common.params.CommonAdminParams.WAIT_FOR_FINAL_STATE;
import static org.apache.solr.response.SolrQueryResponse.RESPONSE_HEADER_KEY;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.solr.client.solrj.cloud.SolrCloudManager;
import org.apache.solr.cloud.ActiveReplicaWatcher;
import org.apache.solr.cloud.DistributedClusterStateUpdater;
import org.apache.solr.cloud.Overseer;
import org.apache.solr.cloud.api.collections.CollectionHandlingUtils.ShardRequestTracker;
import org.apache.solr.common.SolrCloseableLatch;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ReplicaCount;
import org.apache.solr.common.cloud.ReplicaPosition;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.CollectionAdminParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.ShardParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.component.ShardHandler;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AddReplicaCmd implements CollApiCmds.CollectionApiCommand {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final CollectionCommandContext ccc;

  public AddReplicaCmd(CollectionCommandContext ccc) {
    this.ccc = ccc;
  }

  @Override
  public void call(AdminCmdContext adminCmdContext, ZkNodeProps message, NamedList<Object> results)
      throws Exception {
    addReplica(adminCmdContext, message, results, null);
  }

  List<ZkNodeProps> addReplica(
      AdminCmdContext adminCmdContext,
      ZkNodeProps message,
      NamedList<Object> results,
      Runnable onComplete)
      throws IOException, InterruptedException, KeeperException {
    if (log.isDebugEnabled()) {
      log.debug("addReplica() : {}", Utils.toJSONString(message));
    }

    String extCollectionName = message.getStr(COLLECTION_PROP);
    boolean followAliases = message.getBool(FOLLOW_ALIASES, false);
    String shard = message.getStr(SHARD_ID_PROP);

    final String collectionName;
    if (followAliases) {
      collectionName =
          ccc.getSolrCloudManager().getClusterStateProvider().resolveSimpleAlias(extCollectionName);
    } else {
      collectionName = extCollectionName;
    }

    DocCollection coll = adminCmdContext.getClusterState().getCollection(collectionName);
    if (coll == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Collection: " + collectionName + " does not exist");
    }
    if (coll.getSlice(shard) == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Collection: " + collectionName + " shard: " + shard + " does not exist");
    }

    boolean waitForFinalState = message.getBool(WAIT_FOR_FINAL_STATE, false);
    boolean skipCreateReplicaInClusterState =
        message.getBool(SKIP_CREATE_REPLICA_IN_CLUSTER_STATE, false);

    String node = message.getStr(CoreAdminParams.NODE);
    String createNodeSetStr = message.getStr(CREATE_NODE_SET);

    if (node != null && createNodeSetStr != null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Both 'node' and 'createNodeSet' parameters cannot be specified together.");
    }

    int timeout = message.getInt(TIMEOUT, 10 * 60); // 10 minutes
    boolean parallel = message.getBool("parallel", false);

    ReplicaCount numReplicas = ReplicaCount.fromMessage(message, null, 1);

    int totalReplicas = numReplicas.total();
    if (totalReplicas > 1) {
      if (node != null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Cannot create " + totalReplicas + " replicas if 'name' parameter is specified");
      }
      if (message.getStr(CoreAdminParams.CORE_NODE_NAME) != null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Cannot create "
                + totalReplicas
                + " replicas if 'coreNodeName' parameter is specified");
      }
    }

    List<CreateReplica> createReplicas =
        buildReplicaPositions(
                ccc.getSolrCloudManager(),
                adminCmdContext.getClusterState(),
                collectionName,
                message,
                numReplicas,
                ccc.getCoreContainer())
            .stream()
            .map(
                replicaPosition ->
                    assignReplicaDetails(
                        ccc.getSolrCloudManager(),
                        adminCmdContext.getClusterState(),
                        message,
                        replicaPosition))
            .collect(Collectors.toList());

    ShardHandler shardHandler = ccc.newShardHandler();
    ZkStateReader zkStateReader = ccc.getZkStateReader();

    final ShardRequestTracker shardRequestTracker =
        CollectionHandlingUtils.requestTracker(
            Objects.requireNonNullElse(adminCmdContext.getAsyncId(), ADDREPLICA.toLower()),
            adminCmdContext.getLockId(),
            ccc.getAdminPath(),
            ccc);
    for (CreateReplica createReplica : createReplicas) {
      assert createReplica.coreName != null;
      ModifiableSolrParams params =
          getReplicaParams(
              message, collectionName, coll, skipCreateReplicaInClusterState, createReplica);
      shardRequestTracker.sendShardRequest(
          createReplica.node, createReplica.coreName, params, shardHandler);
    }

    Runnable runnable =
        () -> {
          shardRequestTracker.processResponses(
              results, shardHandler, true, "ADDREPLICA failed to create replica");
          if (adminCmdContext.getAsyncId() == null) {
            if (results.get("failure") != null) {
              throw new SolrException(
                  SolrException.ErrorCode.SERVER_ERROR,
                  "ADDREPLICA failed to create replica: "
                      + Utils.toJSONString(results.get("failure")));
            }
            Map<String, Object> success = CollectionHandlingUtils.successMap(results);
            for (CreateReplica replica : createReplicas) {
              success.computeIfPresent(
                  CollectionHandlingUtils.requestKey(
                      replica.node,
                      replica.coreName,
                      CoreAdminParams.CoreAdminAction.CREATE.toString()),
                  (key, status) -> {
                    SimpleOrderedMap<Object> created = new SimpleOrderedMap<>();
                    created.add(
                        RESPONSE_HEADER_KEY, ((NamedList<?>) status).get(RESPONSE_HEADER_KEY));
                    created.add(CoreAdminParams.CORE, replica.coreName);
                    return created;
                  });
            }
          }
          for (CreateReplica replica : createReplicas) {
            CollectionHandlingUtils.waitForCoreNodeName(
                collectionName, replica.node, replica.coreName, ccc.getZkStateReader());
          }
          if (onComplete != null) onComplete.run();
        };

    if (!parallel || waitForFinalState) {
      if (waitForFinalState) {
        SolrCloseableLatch latch =
            new SolrCloseableLatch(totalReplicas, ccc.getCloseableToLatchOn());
        ActiveReplicaWatcher watcher =
            new ActiveReplicaWatcher(
                collectionName,
                null,
                createReplicas.stream()
                    .map(createReplica -> createReplica.coreName)
                    .collect(Collectors.toList()),
                latch);
        try {
          zkStateReader.registerCollectionStateWatcher(collectionName, watcher);
          runnable.run();
          if (!latch.await(timeout, TimeUnit.SECONDS)) {
            throw new SolrException(
                SolrException.ErrorCode.SERVER_ERROR,
                "Timeout waiting " + timeout + " seconds for replica to become active.");
          }
        } finally {
          zkStateReader.removeCollectionStateWatcher(collectionName, watcher);
        }
      } else {
        runnable.run();
      }
    } else {
      ccc.getExecutorService().execute(runnable);
    }

    return createReplicas.stream()
        .map(
            createReplica ->
                new ZkNodeProps(
                    ZkStateReader.COLLECTION_PROP, createReplica.collectionName,
                    ZkStateReader.SHARD_ID_PROP, createReplica.sliceName,
                    ZkStateReader.CORE_NAME_PROP, createReplica.coreName,
                    ZkStateReader.NODE_NAME_PROP, createReplica.node))
        .collect(Collectors.toList());
  }

  private ModifiableSolrParams getReplicaParams(
      ZkNodeProps message,
      String collectionName,
      DocCollection coll,
      boolean skipCreateReplicaInClusterState,
      CreateReplica createReplica)
      throws InterruptedException, KeeperException {
    if (!skipCreateReplicaInClusterState) {
      Map<String, Object> replicaProps =
          Utils.makeMap(
              Overseer.QUEUE_OPERATION,
              (Object) ADDREPLICA.toLower(),
              ZkStateReader.COLLECTION_PROP,
              collectionName,
              ZkStateReader.SHARD_ID_PROP,
              createReplica.sliceName,
              ZkStateReader.CORE_NAME_PROP,
              createReplica.coreName,
              ZkStateReader.STATE_PROP,
              Replica.State.DOWN.toString(),
              ZkStateReader.NODE_NAME_PROP,
              createReplica.node,
              ZkStateReader.BASE_URL_PROP,
              ccc.getZkStateReader().getBaseUrlForNodeName(createReplica.node),
              ZkStateReader.REPLICA_TYPE,
              createReplica.replicaType.name());
      if (createReplica.coreNodeName != null) {
        replicaProps.put(ZkStateReader.CORE_NODE_NAME_PROP, createReplica.coreNodeName);
      }
      CollectionHandlingUtils.addPropertyParams(message, replicaProps);

      ZkNodeProps props = new ZkNodeProps(replicaProps);
      if (ccc.getDistributedClusterStateUpdater().isDistributedStateUpdate()) {
        ccc.getDistributedClusterStateUpdater()
            .doSingleStateUpdate(
                DistributedClusterStateUpdater.MutatingCommand.SliceAddReplica,
                props,
                ccc.getSolrCloudManager(),
                ccc.getZkStateReader());
      } else {
        try {
          ccc.offerStateUpdate(props);
        } catch (Exception e) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, "Exception updating Overseer state queue", e);
        }
      }
    }

    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(
        CoreAdminParams.CORE_NODE_NAME,
        CollectionHandlingUtils.waitToSeeReplicasInState(
                ccc.getZkStateReader(),
                ccc.getSolrCloudManager().getTimeSource(),
                collectionName,
                Set.of(createReplica.coreName))
            .get(createReplica.coreName)
            .getName());

    String configName = coll.getConfigName();
    String routeKey = message.getStr(ShardParams._ROUTE_);
    String dataDir = message.getStr(CoreAdminParams.DATA_DIR);
    String ulogDir = message.getStr(CoreAdminParams.ULOG_DIR);
    String instanceDir = message.getStr(CoreAdminParams.INSTANCE_DIR);

    params.set(CoreAdminParams.ACTION, CoreAdminParams.CoreAdminAction.CREATE.toString());
    params.set(CoreAdminParams.NAME, createReplica.coreName);
    params.set(COLL_CONF, configName);
    params.set(CoreAdminParams.COLLECTION, collectionName);
    params.set(CoreAdminParams.REPLICA_TYPE, createReplica.replicaType.name());
    if (createReplica.sliceName != null) {
      params.set(CoreAdminParams.SHARD, createReplica.sliceName);
    } else if (routeKey != null) {
      Collection<Slice> slices = coll.getRouter().getSearchSlicesSingle(routeKey, null, coll);
      if (slices.isEmpty()) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "No active shard serving _route_=" + routeKey + " found");
      } else {
        params.set(CoreAdminParams.SHARD, slices.iterator().next().getName());
      }
    } else {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Specify either 'shard' or _route_ param");
    }
    if (dataDir != null) {
      params.set(CoreAdminParams.DATA_DIR, dataDir);
    }
    if (ulogDir != null) {
      params.set(CoreAdminParams.ULOG_DIR, ulogDir);
    }
    if (instanceDir != null) {
      params.set(CoreAdminParams.INSTANCE_DIR, instanceDir);
    }
    if (createReplica.coreNodeName != null) {
      params.set(CoreAdminParams.CORE_NODE_NAME, createReplica.coreNodeName);
    }
    // Inherit user-defined properties from collection.
    CollectionHandlingUtils.addPropertyParams(coll, params);
    // Inherit user-defined properties from replica.
    CollectionHandlingUtils.addPropertyParams(message, params);

    return params;
  }

  public static CreateReplica assignReplicaDetails(
      SolrCloudManager cloudManager,
      ClusterState clusterState,
      ZkNodeProps message,
      ReplicaPosition replicaPosition) {
    boolean skipCreateReplicaInClusterState =
        message.getBool(SKIP_CREATE_REPLICA_IN_CLUSTER_STATE, false);

    String collection = message.getStr(COLLECTION_PROP);
    String node = replicaPosition.node;
    String shard = message.getStr(SHARD_ID_PROP);
    String coreName = message.getStr(CoreAdminParams.NAME);
    String coreNodeName = message.getStr(CoreAdminParams.CORE_NODE_NAME);
    Replica.Type replicaType = replicaPosition.type;

    if (StrUtils.isBlank(coreName)) {
      coreName = message.getStr(CoreAdminParams.PROPERTY_PREFIX + CoreAdminParams.NAME);
    }

    log.info(
        "Node Identified {} for creating new replica of shard {} for collection {}",
        node,
        shard,
        collection);
    if (!clusterState.liveNodesContain(node)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Node: " + node + " is not live");
    }
    DocCollection coll = clusterState.getCollection(collection);
    if (coreName == null) {
      coreName =
          Assign.buildSolrCoreName(cloudManager.getDistribStateManager(), coll, shard, replicaType);
    } else if (!skipCreateReplicaInClusterState) {
      // Validate that the core name is unique in that collection
      for (Slice slice : coll.getSlices()) {
        for (Replica replica : slice.getReplicas()) {
          String replicaCoreName = replica.getStr(CORE_NAME_PROP);
          if (coreName.equals(replicaCoreName)) {
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST,
                "Another replica with the same core name already exists" + " for this collection");
          }
        }
      }
    }
    log.info("Returning CreateReplica command.");
    return new CreateReplica(collection, shard, node, replicaType, coreName, coreNodeName);
  }

  public static List<ReplicaPosition> buildReplicaPositions(
      SolrCloudManager cloudManager,
      ClusterState clusterState,
      String collectionName,
      ZkNodeProps message,
      ReplicaCount numReplicas,
      CoreContainer coreContainer)
      throws IOException, InterruptedException {
    boolean skipCreateReplicaInClusterState =
        message.getBool(SKIP_CREATE_REPLICA_IN_CLUSTER_STATE, false);
    boolean skipNodeAssignment = message.getBool(CollectionAdminParams.SKIP_NODE_ASSIGNMENT, false);
    String sliceName = message.getStr(SHARD_ID_PROP);
    DocCollection collection = clusterState.getCollection(collectionName);
    int totalReplicas = numReplicas.total();

    String node = message.getStr(CoreAdminParams.NODE);
    Object createNodeSetStr = message.get(CollectionHandlingUtils.CREATE_NODE_SET);
    if (createNodeSetStr == null) {
      if (node != null) {
        message.getProperties().put(CollectionHandlingUtils.CREATE_NODE_SET, node);
        createNodeSetStr = node;
      }
    }

    List<ReplicaPosition> positions = null;
    if (!skipCreateReplicaInClusterState && !skipNodeAssignment) {

      positions =
          Assign.getNodesForNewReplicas(
              clusterState,
              collection.getName(),
              sliceName,
              numReplicas,
              createNodeSetStr,
              cloudManager,
              coreContainer);
    }

    if (positions == null) {
      assert node != null;
      if (node == null) {
        // in case asserts are disabled
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "A node should have been identified to add replica but wasn't. Please inform solr developers at SOLR-9317");
      }
      // it is unlikely that multiple replicas have been requested to be created on
      // the same node, but we've got to accommodate.
      positions = new ArrayList<>(totalReplicas);
      int i = 0;
      for (Replica.Type type : numReplicas.keySet()) {
        for (int j = 0; j < numReplicas.get(type); j++) {
          positions.add(new ReplicaPosition(collectionName, sliceName, i++, type, node));
        }
      }
    }
    return positions;
  }

  /**
   * A data structure to keep all information required to create a new replica in one place. Think
   * of it as a typed ZkNodeProps for replica creation.
   *
   * <p>This is <b>not</b> a public API and can be changed at any time without notice.
   */
  public static class CreateReplica {
    public final String collectionName;
    public final String sliceName;
    public final String node;
    public final Replica.Type replicaType;
    public String coreName;
    public String coreNodeName;

    CreateReplica(
        String collectionName,
        String sliceName,
        String node,
        Replica.Type replicaType,
        String coreName,
        String coreNodeName) {
      this.collectionName = collectionName;
      this.sliceName = sliceName;
      this.node = node;
      this.replicaType = replicaType;
      this.coreName = coreName;
      this.coreNodeName = coreNodeName;
    }
  }
}
