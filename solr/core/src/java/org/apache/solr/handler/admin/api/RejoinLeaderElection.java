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
import static org.apache.solr.common.cloud.ZkStateReader.CORE_NAME_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.CORE_NODE_NAME_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.REJOIN_AT_HEAD_PROP;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;

import jakarta.inject.Inject;
import java.lang.invoke.MethodHandles;
import org.apache.solr.client.api.endpoint.RejoinLeaderElectionApi;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.client.api.model.RejoinLeaderElectionRequestBody;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API for rejoining the leader election for a core.
 *
 * <p>This API (POST /v2/node/rejoin-leader-election) is equivalent to the v1
 * /admin/cores?action=rejoinleaderelection command.
 */
public class RejoinLeaderElection extends CoreAdminAPIBase implements RejoinLeaderElectionApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public RejoinLeaderElection(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public AsyncJerseyResponse rejoinLeaderElection(RejoinLeaderElectionRequestBody requestBody)
      throws Exception {
    ensureRequiredRequestBodyProvided(requestBody);
    ensureRequiredParameterProvided("collection", requestBody.collection);
    ensureRequiredParameterProvided("coreNodeName", requestBody.coreNodeName);
    ensureRequiredParameterProvided("core", requestBody.core);

    final ZkController zkController = coreContainer.getZkController();
    if (zkController == null) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Only valid for SolrCloud");
    }
    validateTarget(requestBody);

    final var params = new ModifiableSolrParams();
    params.set(COLLECTION_PROP, requestBody.collection);
    params.set(CORE_NAME_PROP, requestBody.core);
    params.set(CORE_NODE_NAME_PROP, requestBody.coreNodeName);
    if (requestBody.rejoinAtHead != null) {
      params.set(REJOIN_AT_HEAD_PROP, requestBody.rejoinAtHead);
    }
    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = requestBody.async;
    return runCoreTask(
        response,
        requestBody.core,
        requestBody.async,
        "rejoinleaderelection",
        () -> {
          validateTarget(requestBody);
          zkController.rejoinShardLeaderElection(params);
          return new AsyncJerseyResponse();
        });
  }

  private void validateTarget(RejoinLeaderElectionRequestBody requestBody) {
    final var descriptor = coreContainer.getCoreDescriptor(requestBody.core);
    if (descriptor == null || descriptor.getCloudDescriptor() == null) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND, "Core [" + requestBody.core + "] not found");
    }
    final var cloud = descriptor.getCloudDescriptor();
    if (!requestBody.collection.equals(cloud.getCollectionName())
        || !requestBody.coreNodeName.equals(cloud.getCoreNodeName())) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Collection and coreNodeName must identify the specified core");
    }
    if (!cloud.getReplicaType().leaderEligible) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Replica type " + cloud.getReplicaType() + " does not participate in elections");
    }
  }

  /** Called by the v1 handler, which has already dealt with asynchronous submission. */
  public AsyncJerseyResponse rejoin(SolrParams params) {
    final ZkController zkController = coreContainer.getZkController();
    if (zkController != null) {
      zkController.rejoinShardLeaderElection(params);
    } else {
      log.warn(
          "zkController is null in CoreAdminHandler.handleRequestInternal:REJOINLEADERELECTION."
              + " No action taken.");
    }
    return new AsyncJerseyResponse();
  }
}
