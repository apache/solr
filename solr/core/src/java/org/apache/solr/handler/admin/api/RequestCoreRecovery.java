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

import static org.apache.solr.common.params.CoreAdminParams.CORE;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;

import jakarta.inject.Inject;
import java.lang.invoke.MethodHandles;
import org.apache.solr.client.api.endpoint.RequestCoreRecoveryApi;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Requests background recovery for a core. Also handles the v1 REQUESTRECOVERY action. */
public class RequestCoreRecovery extends CoreAdminAPIBase implements RequestCoreRecoveryApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public RequestCoreRecovery(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public AsyncJerseyResponse requestCoreRecovery(String coreName, String asyncId) throws Exception {
    ensureRequiredParameterProvided(CORE, coreName);
    validateRecoveryRequest(coreContainer, asyncId);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null) {
        throw new SolrException(ErrorCode.NOT_FOUND, "Unable to locate core " + coreName);
      }
    }

    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response,
        coreName,
        asyncId,
        "requestrecovery",
        () -> recover(coreName, ErrorCode.NOT_FOUND));
  }

  static void validateRecoveryRequest(CoreContainer coreContainer, String asyncId) {
    if (!coreContainer.isZooKeeperAware()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "Only valid for SolrCloud");
    }
    // Polling a node command requires a nonempty request ID in the path.
    if (asyncId != null && asyncId.isEmpty()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "async must not be empty");
    }
  }

  public AsyncJerseyResponse recover(String coreName) {
    return recover(coreName, ErrorCode.BAD_REQUEST);
  }

  /** Handles the v1 action after its outer handler has processed async submission. */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker tracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp) {
    final String coreName = req.getParams().required().get(CORE);
    final var api = new RequestCoreRecovery(req, rsp, coreContainer, tracker);
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, api.recover(coreName));
  }

  private AsyncJerseyResponse recover(String coreName, ErrorCode missingCoreCode) {
    log.info("It has been requested that we recover: core={}", coreName);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null)
        throw new SolrException(missingCoreCode, "Unable to locate core " + coreName);
      core.getUpdateHandler()
          .getSolrCoreState()
          .doRecovery(coreContainer, core.getCoreDescriptor());
      return new AsyncJerseyResponse();
    }
  }
}
