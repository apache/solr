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
import static org.apache.solr.common.params.CoreAdminParams.CORE;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;

import jakarta.inject.Inject;
import java.lang.invoke.MethodHandles;
import org.apache.solr.client.api.endpoint.RejoinLeaderElectionApi;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for asking a core to rejoin its shard leader election.
 *
 * <p>This API is equivalent to the v1 /admin/cores?action=REJOINLEADERELECTION command.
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
  public AsyncJerseyResponse rejoinLeaderElection(
      String coreName, Boolean rejoinAtHead, String asyncId) throws Exception {
    ensureRequiredParameterProvided(CORE, coreName);
    requireSolrCloud(coreContainer);
    final ZkController zkController = coreContainer.getZkController();
    final CloudDescriptor cloud = validateTarget(coreName);

    final var params = new ModifiableSolrParams();
    params.set(COLLECTION_PROP, cloud.getCollectionName());
    params.set(CORE_NAME_PROP, coreName);
    params.set(CORE_NODE_NAME_PROP, cloud.getCoreNodeName());
    if (rejoinAtHead != null) {
      params.set(REJOIN_AT_HEAD_PROP, rejoinAtHead);
    }
    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response,
        coreName,
        asyncId,
        "rejoinleaderelection",
        () -> {
          // Checked again because the core may have been unloaded while the task was queued.
          validateTarget(coreName);
          zkController.rejoinShardLeaderElection(params);
          return new AsyncJerseyResponse();
        });
  }

  /** Returns the core's cloud descriptor, failing unless the core can rejoin an election. */
  private CloudDescriptor validateTarget(String coreName) {
    final var descriptor = coreContainer.getCoreDescriptor(coreName);
    if (descriptor == null || descriptor.getCloudDescriptor() == null) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND, "Core [" + coreName + "] not found");
    }
    final var cloud = descriptor.getCloudDescriptor();
    if (!cloud.getReplicaType().leaderEligible) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Replica type " + cloud.getReplicaType() + " does not participate in elections");
    }
    // ZkController.rejoinShardLeaderElection requires both, e.g. not while the core is starting.
    if (!coreContainer.isLoaded(coreName)
        || !coreContainer
            .getZkController()
            .isInShardLeaderElection(cloud.getCollectionName(), cloud.getCoreNodeName())) {
      throw new SolrException(
          SolrException.ErrorCode.CONFLICT,
          "Core [" + coreName + "] is not registered in its shard leader election yet");
    }
    return cloud;
  }

  /**
   * Handles a v1 REJOINLEADERELECTION request.
   *
   * <p>v1 passes its parameters through unvalidated, and takes no action outside SolrCloud.
   */
  public static void invokeWithV1Params(CoreContainer coreContainer, SolrQueryRequest req) {
    final ZkController zkController = coreContainer.getZkController();
    if (zkController != null) {
      zkController.rejoinShardLeaderElection(req.getParams());
    } else {
      log.warn(
          "zkController is null in CoreAdminHandler.handleRequestInternal:REJOINLEADERELECTION."
              + " No action taken.");
    }
  }
}
