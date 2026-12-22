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
import static org.apache.solr.common.cloud.ZkStateReader.MAX_AT_ONCE_PROP;
import static org.apache.solr.common.cloud.ZkStateReader.MAX_WAIT_SECONDS_PROP;
import static org.apache.solr.security.PermissionNameProvider.Name.COLL_EDIT_PERM;

import jakarta.inject.Inject;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.IntSupplier;
import org.apache.solr.client.api.endpoint.RebalanceLeadersApi;
import org.apache.solr.client.api.model.RebalanceLeadersRequestBody;
import org.apache.solr.client.api.model.RebalanceLeadersResponse;
import org.apache.solr.client.api.model.RebalanceLeadersResponse.ReplicaResult;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.RebalanceLeadersCmd;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;

/**
 * V2 API for rebalancing shard leaders in a collection.
 *
 * <p>This API (POST /v2/collections/collectionName/rebalance-leaders) is analogous to the v1
 * /admin/collections?action=REBALANCELEADERS command.
 */
public class RebalanceLeaders extends AdminAPIBase implements RebalanceLeadersApi {

  @Inject
  public RebalanceLeaders(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(COLL_EDIT_PERM)
  @SuppressWarnings("unchecked")
  public RebalanceLeadersResponse rebalanceLeaders(
      String collectionName, RebalanceLeadersRequestBody requestBody) throws Exception {
    final var response = instantiateJerseyResponse(RebalanceLeadersResponse.class);
    fetchAndValidateZooKeeperAwareCoreContainer();
    ensureRequiredParameterProvided(COLLECTION_PROP, collectionName);
    resolveCollectionName(collectionName, false);
    recordCollectionForLogAndTracing(collectionName, solrQueryRequest);
    if (requestBody == null) {
      requestBody = new RebalanceLeadersRequestBody();
    }

    final RebalanceLeadersRequestBody body = requestBody;
    final Map<String, Object> results =
        rebalance(
                collectionName,
                () -> body.maxAtOnce != null ? body.maxAtOnce : Integer.MAX_VALUE,
                () -> body.maxWaitSeconds != null ? body.maxWaitSeconds : 60)
            .asMap(Integer.MAX_VALUE);
    response.summary = (Map<String, String>) results.get("Summary");
    response.successes = toReplicaResults(results.get("successes"));
    response.failures = toReplicaResults(results.get("failures"));
    response.alreadyLeaders = toReplicaResults(results.get("alreadyLeaders"));
    response.inactivePreferreds = toReplicaResults(results.get("inactivePreferreds"));
    return response;
  }

  /**
   * Runs a v1 REBALANCELEADERS request, keeping the v1 validation order, errors and response
   * format.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse)
      throws Exception {
    final SolrParams params = solrQueryRequest.getParams();
    params.required().check(COLLECTION_PROP);
    final var api = new RebalanceLeaders(coreContainer, solrQueryRequest, solrQueryResponse);
    solrQueryResponse
        .getValues()
        .addAll(
            api.rebalance(
                params.get(COLLECTION_PROP),
                () -> params.getInt(MAX_AT_ONCE_PROP, Integer.MAX_VALUE),
                () -> params.getInt(MAX_WAIT_SECONDS_PROP, 60)));
  }

  /** Options are read only after the collection is validated, matching the v1 error order. */
  private NamedList<Object> rebalance(
      String collectionName, IntSupplier maxAtOnce, IntSupplier maxWaitSeconds) throws Exception {
    final var rebalance =
        new RebalanceLeadersCmd(
            collectionName, callingLockId, coreContainer.getCollectionsHandler());
    final DocCollection collection = rebalance.checkParams();
    return rebalance.execute(collection, maxAtOnce.getAsInt(), maxWaitSeconds.getAsInt());
  }

  @SuppressWarnings("unchecked")
  private static Map<String, ReplicaResult> toReplicaResults(Object results) {
    if (results == null) {
      return null;
    }
    final Map<String, ReplicaResult> typed = new LinkedHashMap<>();
    ((Map<String, Map<String, String>>) results)
        .forEach(
            (name, result) -> {
              final var replicaResult = new ReplicaResult();
              replicaResult.status = result.get("status");
              replicaResult.msg = result.get("msg");
              typed.put(name, replicaResult);
            });
    return typed;
  }
}
