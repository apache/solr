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

import static org.apache.solr.common.cloud.ZkStateReader.COLLECTION_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.REPLICA_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.SHARD_ID_PROP;
import static org.apache.solr.common.params.CollectionAdminParams.FOLLOW_ALIASES;
import static org.apache.solr.common.params.CollectionParams.CollectionAction.MOVEREPLICA;
import static org.apache.solr.common.params.CollectionParams.FROM_NODE;
import static org.apache.solr.common.params.CollectionParams.SOURCE_NODE;
import static org.apache.solr.common.params.CollectionParams.TARGET_NODE;
import static org.apache.solr.common.params.CommonAdminParams.ASYNC;
import static org.apache.solr.common.params.CommonAdminParams.IN_PLACE_MOVE;
import static org.apache.solr.common.params.CommonAdminParams.TIMEOUT;
import static org.apache.solr.common.params.CommonAdminParams.WAIT_FOR_FINAL_STATE;
import static org.apache.solr.handler.admin.CollectionsHandler.DEFAULT_COLLECTION_OP_TIMEOUT;
import static org.apache.solr.security.PermissionNameProvider.Name.COLL_EDIT_PERM;

import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.endpoint.MoveReplicaApi;
import org.apache.solr.client.api.model.MoveReplicaRequestBody;
import org.apache.solr.client.api.model.MoveReplicaResponse;
import org.apache.solr.cloud.api.collections.MoveReplicaCmd;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;

/**
 * V2 API for moving a replica from one node to another.
 *
 * <p>This API (POST /v2/collections/collectionName/shards/shardName/replicas/replicaName/move) is
 * analogous to the v1 /admin/collections?action=MOVEREPLICA command.
 */
public class MoveReplica extends AdminAPIBase implements MoveReplicaApi {

  @Inject
  public MoveReplica(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(COLL_EDIT_PERM)
  public MoveReplicaResponse moveReplica(
      String collectionName,
      String shardName,
      String replicaName,
      MoveReplicaRequestBody requestBody)
      throws Exception {
    final var response = instantiateJerseyResponse(MoveReplicaResponse.class);
    final var coreContainer = fetchAndValidateZooKeeperAwareCoreContainer();
    ensureRequiredParameterProvided(COLLECTION_PROP, collectionName);
    ensureRequiredParameterProvided(SHARD_ID_PROP, shardName);
    ensureRequiredParameterProvided(REPLICA_PROP, replicaName);
    ensureRequiredRequestBodyProvided(requestBody);
    ensureRequiredParameterProvided(TARGET_NODE, requestBody.targetNode);

    final String resolvedCollection =
        resolveCollectionName(collectionName, Boolean.TRUE.equals(requestBody.followAliases));
    final var shard =
        coreContainer
            .getZkController()
            .getClusterState()
            .getCollection(resolvedCollection)
            .getSlice(shardName);
    if (shard == null) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          "Shard '" + shardName + "' was not found in collection '" + resolvedCollection + "'.");
    }
    if (shard.getReplica(replicaName) == null) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          "Replica '" + replicaName + "' was not found in shard '" + shardName + "'.");
    }
    recordCollectionForLogAndTracing(resolvedCollection, solrQueryRequest);

    final Map<String, Object> messageProps = new HashMap<>();
    messageProps.put(COLLECTION_PROP, resolvedCollection);
    messageProps.put(SHARD_ID_PROP, shardName);
    messageProps.put(REPLICA_PROP, replicaName);
    messageProps.put(TARGET_NODE, requestBody.targetNode);
    insertIfNotNull(messageProps, WAIT_FOR_FINAL_STATE, requestBody.waitForFinalState);
    insertIfNotNull(messageProps, TIMEOUT, requestBody.timeout);
    insertIfNotNull(messageProps, IN_PLACE_MOVE, requestBody.inPlaceMove);

    final var remoteResponse =
        submitRemoteMessageAndHandleAsync(
            response,
            MOVEREPLICA,
            new ZkNodeProps(messageProps),
            requestBody.async,
            overseerWaitMillis(requestBody.timeout));
    response.success = (String) remoteResponse.getResponse().get("success");
    response.failure = (String) remoteResponse.getResponse().get("failure");
    return response;
  }

  /**
   * The Overseer wait must outlast the move's own {@code timeout} (in seconds), or a synchronous
   * request gives up before the move completes.
   */
  static long overseerWaitMillis(Integer moveTimeoutSeconds) {
    if (moveTimeoutSeconds == null) {
      return DEFAULT_COLLECTION_OP_TIMEOUT;
    }
    return Math.max(
        DEFAULT_COLLECTION_OP_TIMEOUT,
        TimeUnit.SECONDS.toMillis(moveTimeoutSeconds) + DEFAULT_COLLECTION_OP_TIMEOUT);
  }

  /**
   * Runs a v1 move through {@link #moveReplica}. v1 may name the replica without its shard, or pick
   * one by {@code shard} and {@code sourceNode}, so the replica is resolved here first, with the
   * same checks and messages as {@link MoveReplicaCmd}.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse)
      throws Exception {
    final SolrParams params = solrQueryRequest.getParams();
    final String collectionName = params.required().get(COLLECTION_PROP);
    final var requestBody = createRequestBodyFromV1Params(params);
    if (requestBody.targetNode == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          COLLECTION_PROP + "," + TARGET_NODE + " are required params");
    }

    final ClusterState clusterState = coreContainer.getZkController().getClusterState();
    final String resolvedCollection =
        Boolean.TRUE.equals(requestBody.followAliases)
            ? coreContainer.getAliases().resolveSimpleAlias(collectionName)
            : collectionName;
    final DocCollection collection = clusterState.getCollection(resolvedCollection);
    MoveReplicaCmd.checkTargetNodeLive(clusterState, requestBody.targetNode);
    final Replica replica =
        MoveReplicaCmd.selectReplica(
            collection,
            params.get(REPLICA_PROP),
            params.get(SOURCE_NODE, params.get(FROM_NODE)),
            params.get(SHARD_ID_PROP));

    final var response =
        new MoveReplica(coreContainer, solrQueryRequest, solrQueryResponse)
            .moveReplica(collectionName, replica.getShard(), replica.getName(), requestBody);
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(solrQueryResponse, response);
  }

  /** Parses the v1 options that map onto the v2 request body; replica selectors are excluded. */
  public static MoveReplicaRequestBody createRequestBodyFromV1Params(SolrParams params) {
    final var requestBody = new MoveReplicaRequestBody();
    requestBody.targetNode = params.get(TARGET_NODE);
    requestBody.waitForFinalState = params.getBool(WAIT_FOR_FINAL_STATE);
    requestBody.inPlaceMove = params.getBool(IN_PLACE_MOVE);
    requestBody.followAliases = params.getBool(FOLLOW_ALIASES);
    requestBody.async = params.get(ASYNC);
    return requestBody;
  }
}
