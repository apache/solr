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
import java.util.HashMap;
import java.util.Map;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.solr.client.api.endpoint.RequestSyncShardApi;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.cloud.SyncStrategy;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.util.RefCounted;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for asking a core to sync its shard with the other replicas.
 *
 * <p>This API is equivalent to the v1 /admin/cores?action=REQUESTSYNCSHARD command.
 */
public class RequestSyncShard extends CoreAdminAPIBase implements RequestSyncShardApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public RequestSyncShard(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public AsyncJerseyResponse requestSyncShard(String coreName, String asyncId) throws Exception {
    ensureRequiredParameterProvided(CORE, coreName);
    validateCloudCoreWithUpdateLog(coreContainer, coreName);
    requireLeader(coreName);

    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response,
        coreName,
        asyncId,
        "requestsyncshard",
        () -> {
          // Checked again because leadership may have changed while the task was queued.
          requireLeader(coreName);
          doSync(coreName, false);
          return new AsyncJerseyResponse();
        });
  }

  /**
   * Sync treats the core as its shard's leader and asks the other replicas to sync from it, so v2
   * only accepts the current leader.
   */
  private void requireLeader(String coreName) {
    final var descriptor = coreContainer.getCoreDescriptor(coreName);
    if (descriptor == null || descriptor.getCloudDescriptor() == null) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND, "Core [" + coreName + "] not found");
    }
    if (!descriptor.getCloudDescriptor().isLeader()) {
      throw new SolrException(
          SolrException.ErrorCode.CONFLICT,
          "Core [" + coreName + "] is not the leader of its shard");
    }
  }

  /**
   * Handles a v1 REQUESTSYNCSHARD request.
   *
   * <p>v1 keeps its own behavior for a missing core: it logs an error and reports success.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp)
      throws Exception {
    final String coreName = req.getParams().required().get(CORE);
    final var api = new RequestSyncShard(req, rsp, coreContainer, coreAdminAsyncTracker);
    api.doSync(coreName, true);
  }

  private void doSync(String cname, boolean allowMissing) throws Exception {
    log.info("I have been requested to sync up my shard");

    ZkController zkController = coreContainer.getZkController();
    if (zkController == null) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Only valid for SolrCloud");
    }

    SyncStrategy syncStrategy = null;
    try (SolrCore core = coreContainer.getCore(cname)) {

      if (core != null) {
        syncStrategy = new SyncStrategy(core.getCoreContainer());

        Map<String, Object> props = new HashMap<>();
        props.put(ZkStateReader.CORE_NAME_PROP, cname);
        props.put(ZkStateReader.NODE_NAME_PROP, zkController.getNodeName());
        props.put(
            ZkStateReader.BASE_URL_PROP,
            zkController.getZkStateReader().getBaseUrlForNodeName(zkController.getNodeName()));

        boolean success =
            syncStrategy.sync(zkController, core, new ZkNodeProps(props), true, false).isSuccess();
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
            log.debug("Error in solrcloud_debug block", e);
          }
        }
        if (!success) {
          throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, "Sync Failed");
        }
      } else {
        if (!allowMissing) {
          throw new SolrException(
              SolrException.ErrorCode.NOT_FOUND, "Core [" + cname + "] not found");
        }
        log.error("Could not find core to call sync: {}", cname);
      }
    } finally {
      // no recoveryStrat close for now
      if (syncStrategy != null) {
        syncStrategy.close();
      }
    }
  }
}
