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
import java.util.concurrent.Future;
import org.apache.solr.client.api.endpoint.RequestApplyCoreUpdatesApi;
import org.apache.solr.client.api.model.CoreUpdateBufferResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.cloud.Replica;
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
 * V2 API implementation for asking a core to replay its buffered updates.
 *
 * <p>This API is equivalent to the v1 /admin/cores?action=REQUESTAPPLYUPDATES command.
 */
public class RequestApplyCoreUpdates extends CoreAdminAPIBase
    implements RequestApplyCoreUpdatesApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public RequestApplyCoreUpdates(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public CoreUpdateBufferResponse requestApplyCoreUpdates(String coreName, String asyncId)
      throws Exception {
    ensureRequiredParameterProvided(NAME, coreName);
    RequestBufferUpdates.validateCloudCoreWithUpdateLog(coreContainer, coreName);

    final var response = instantiateJerseyResponse(CoreUpdateBufferResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response, coreName, asyncId, "requestapplyupdates", () -> applyBufferedUpdates(coreName));
  }

  /**
   * Handles a v1 REQUESTAPPLYUPDATES request.
   *
   * <p>v1 keeps its own errors for a missing core or update log, and reports an interrupted replay
   * as an empty success.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp)
      throws Exception {
    final String coreName = req.getParams().required().get(NAME);
    RequestBufferUpdates.requireSolrCloud(coreContainer);
    final var api = new RequestApplyCoreUpdates(req, rsp, coreContainer, coreAdminAsyncTracker);
    try {
      V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, api.applyBufferedUpdates(coreName));
    } catch (InterruptedException e) {
      log.warn("Recovery was interrupted", e);
    }
  }

  private CoreUpdateBufferResponse applyBufferedUpdates(String coreName) throws Exception {
    log.info("Applying buffered updates on core: {}", coreName);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "Core [" + coreName + "] not found");
      }
      UpdateLog updateLog = core.getUpdateHandler().getUpdateLog();
      if (updateLog.getState() != UpdateLog.State.BUFFERING) {
        throw new SolrException(
            ErrorCode.SERVER_ERROR, "Core " + coreName + " not in buffering state");
      }
      Future<UpdateLog.RecoveryInfo> future = updateLog.applyBufferedUpdates();
      var result = new CoreUpdateBufferResponse();
      result.core = coreName;
      if (future == null) {
        log.info("No buffered updates available. core={}", coreName);
        result.status = "EMPTY_BUFFER";
        return result;
      }
      if (future.get().failed) {
        log.error("Replay failed");
        throw new SolrException(ErrorCode.SERVER_ERROR, "Replay failed");
      }
      coreContainer.getZkController().publish(core.getCoreDescriptor(), Replica.State.ACTIVE);
      result.status = "BUFFER_APPLIED";
      return result;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    } catch (SolrException e) {
      throw e;
    } catch (Exception e) {
      throw new SolrException(ErrorCode.SERVER_ERROR, "Could not apply buffered updates", e);
    }
  }
}
