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
import static org.apache.solr.common.params.CollectionAdminParams.CALLING_LOCK_ID_HEADER;
import static org.apache.solr.common.params.CollectionAdminParams.FOLLOW_ALIASES;
import static org.apache.solr.common.params.CommonAdminParams.ASYNC;
import static org.apache.solr.common.params.CommonAdminParams.SPLIT_KEY;
import static org.apache.solr.handler.admin.CollectionsHandler.DEFAULT_COLLECTION_OP_TIMEOUT;
import static org.apache.solr.security.PermissionNameProvider.Name.COLL_EDIT_PERM;

import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.Map;
import org.apache.solr.client.api.endpoint.MigrateDocsApi;
import org.apache.solr.client.api.model.MigrateDocsRequestBody;
import org.apache.solr.client.api.model.SubResponseAccumulatingJerseyResponse;
import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.cloud.api.collections.AdminCmdContext;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.CollectionsHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;

/**
 * V2 API for migrating documents from one collection to another.
 *
 * <p>This API (POST /v2/collections/collectionName/migrate) is analogous to the v1
 * /admin/collections?action=MIGRATE command.
 */
public class MigrateDocs extends AdminAPIBase implements MigrateDocsApi {
  private static final String TARGET_COLLECTION = "target.collection";
  private static final String FORWARD_TIMEOUT = "forward.timeout";

  @Inject
  public MigrateDocs(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(COLL_EDIT_PERM)
  public SubResponseAccumulatingJerseyResponse migrateDocs(
      String collectionName, MigrateDocsRequestBody requestBody) throws Exception {
    final var response = instantiateJerseyResponse(SubResponseAccumulatingJerseyResponse.class);
    fetchAndValidateZooKeeperAwareCoreContainer();
    ensureRequiredParameterProvided(COLLECTION_PROP, collectionName);
    ensureRequiredRequestBodyProvided(requestBody);
    ensureRequiredParameterProvided("target", requestBody.target);
    ensureRequiredParameterProvided("splitKey", requestBody.splitKey);
    resolveCollectionName(collectionName, Boolean.TRUE.equals(requestBody.followAliases));
    recordCollectionForLogAndTracing(collectionName, solrQueryRequest);

    final Map<String, Object> messageProps = new HashMap<>();
    messageProps.put(COLLECTION_PROP, collectionName);
    messageProps.put(TARGET_COLLECTION, requestBody.target);
    messageProps.put(SPLIT_KEY, requestBody.splitKey);
    insertIfNotNull(messageProps, FORWARD_TIMEOUT, requestBody.forwardTimeout);
    insertIfNotNull(messageProps, FOLLOW_ALIASES, requestBody.followAliases);

    submitRemoteMessageAndHandleResponse(
        response,
        CollectionParams.CollectionAction.MIGRATE,
        new ZkNodeProps(messageProps),
        requestBody.async);
    return response;
  }

  /** Runs a v1 MIGRATE request, keeping the v1 parameter handling, errors and response format. */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse)
      throws Exception {
    final SolrParams params = solrQueryRequest.getParams();
    final Map<String, Object> messageProps =
        CollectionsHandler.copy(
            params.required(), null, COLLECTION_PROP, SPLIT_KEY, TARGET_COLLECTION);
    CollectionsHandler.copy(params, messageProps, FORWARD_TIMEOUT, FOLLOW_ALIASES);

    final SolrResponse remoteResponse =
        CollectionsHandler.submitCollectionApiCommand(
            coreContainer.getZkController(),
            new AdminCmdContext(
                CollectionParams.CollectionAction.MIGRATE,
                params.get(ASYNC),
                (String) solrQueryRequest.getContext().get(CALLING_LOCK_ID_HEADER)),
            new ZkNodeProps(messageProps),
            DEFAULT_COLLECTION_OP_TIMEOUT);
    solrQueryResponse.getValues().addAll(remoteResponse.getResponse());
    if (remoteResponse.getException() != null) {
      solrQueryResponse.setException(remoteResponse.getException());
    }
  }
}
