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

import static org.apache.solr.common.params.CoreAdminParams.NAME;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;

import jakarta.inject.Inject;
import java.lang.invoke.MethodHandles;
import org.apache.solr.client.api.endpoint.RequestBufferUpdatesApi;
import org.apache.solr.client.api.model.CoreUpdateBufferResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.UpdateLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for asking a core to start buffering updates.
 *
 * <p>This API is equivalent to the v1 /admin/cores?action=REQUESTBUFFERUPDATES command.
 */
public class RequestBufferUpdates extends CoreAdminAPIBase implements RequestBufferUpdatesApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public RequestBufferUpdates(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public CoreUpdateBufferResponse requestBufferUpdates(String coreName, String asyncId)
      throws Exception {
    ensureRequiredParameterProvided(NAME, coreName);
    validateCloudCoreWithUpdateLog(coreContainer, coreName);

    final var response = instantiateJerseyResponse(CoreUpdateBufferResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response, coreName, asyncId, "requestbufferupdates", () -> bufferUpdates(coreName));
  }

  /**
   * Handles a v1 REQUESTBUFFERUPDATES request.
   *
   * <p>v1 keeps its own errors for a missing core or update log, so it only shares the SolrCloud
   * check with v2.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp) {
    final String coreName = req.getParams().required().get(NAME);
    requireSolrCloud(coreContainer);
    final var api = new RequestBufferUpdates(req, rsp, coreContainer, coreAdminAsyncTracker);
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, api.bufferUpdates(coreName));
  }

  /**
   * Rejects requests that can never succeed, so that async requests fail before a task is queued.
   */
  static void validateCloudCoreWithUpdateLog(CoreContainer coreContainer, String coreName) {
    requireSolrCloud(coreContainer);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null) {
        throw new SolrException(ErrorCode.NOT_FOUND, "Core [" + coreName + "] not found");
      }
      if (core.getUpdateHandler().getUpdateLog() == null) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "Core [" + coreName + "] has no update log");
      }
    }
  }

  /** Buffering is part of SolrCloud recovery; standalone has nothing to ever apply the buffer. */
  static void requireSolrCloud(CoreContainer coreContainer) {
    if (!coreContainer.isZooKeeperAware()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "Only valid for SolrCloud");
    }
  }

  private CoreUpdateBufferResponse bufferUpdates(String coreName) {
    log.info("Starting to buffer updates on core: {}", coreName);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "Core [" + coreName + "] does not exist");
      }
      UpdateLog updateLog = core.getUpdateHandler().getUpdateLog();
      if (updateLog.getState() != UpdateLog.State.ACTIVE) {
        throw new SolrException(
            ErrorCode.SERVER_ERROR, "Core " + coreName + " not in active state");
      }
      updateLog.bufferUpdates();
      var result = new CoreUpdateBufferResponse();
      result.core = coreName;
      result.status = "BUFFERING";
      return result;
    } catch (SolrException e) {
      throw e;
    } catch (Throwable e) {
      throw new SolrException(ErrorCode.SERVER_ERROR, "Could not start buffering updates", e);
    }
  }
}
