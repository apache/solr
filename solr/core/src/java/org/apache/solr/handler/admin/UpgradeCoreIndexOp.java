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
package org.apache.solr.handler.admin;

import org.apache.solr.client.api.model.UpgradeCoreIndexRequestBody;
import org.apache.solr.client.api.model.UpgradeCoreIndexResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonAdminParams;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;

class UpgradeCoreIndexOp implements CoreAdminHandler.CoreAdminOp {
  @FunctionalInterface
  public interface UpgradeCoreIndexFactory {
    UpgradeCoreIndex create(
        CoreContainer coreContainer,
        CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
        SolrQueryRequest req,
        SolrQueryResponse rsp);
  }

  static UpgradeCoreIndexFactory UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;

  /**
   * Internal parameter used by the Collections API UPGRADEINDEX command, with value {@code enable}
   * or {@code disable}: only toggles an in-memory LatestVersionMergePolicy on the core, without
   * reindexing. Not part of the public API, though like any CoreAdmin parameter it is reachable.
   */
  static final String LATEST_VERSION_MERGE_POLICY_PARAM = "latestVersionMergePolicy";

  @Override
  public boolean isExpensive() {
    return true;
  }

  @Override
  public void execute(CoreAdminHandler.CallInfo it) throws Exception {

    assert it.handler.coreContainer != null;
    SolrParams params = it.req.getParams();
    String cname = params.required().get(CoreAdminParams.CORE);
    final boolean isAsync = params.get(CommonAdminParams.ASYNC) != null;
    UpgradeCoreIndex upgradeCoreIndexApi =
        UPGRADE_CORE_INDEX_FACTORY.create(
            it.handler.coreContainer, it.handler.coreAdminAsyncTracker, it.req, it.rsp);

    final String mergePolicyMode = params.get(LATEST_VERSION_MERGE_POLICY_PARAM);
    if (mergePolicyMode != null) {
      final boolean enable;
      if ("enable".equals(mergePolicyMode)) {
        enable = true;
      } else if ("disable".equals(mergePolicyMode)) {
        enable = false;
      } else {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            LATEST_VERSION_MERGE_POLICY_PARAM
                + " must be 'enable' or 'disable', but was '"
                + mergePolicyMode
                + "'");
      }
      it.rsp.add("core", cname);
      it.rsp.add(
          "latestVersionMergePolicyEnabled",
          upgradeCoreIndexApi.setLatestVersionMergePolicy(cname, enable));
      return;
    }

    final boolean checkOnly = params.getBool("checkOnly", false);
    if (!checkOnly
        && it.handler.coreContainer.isZooKeeperAware()
        && !params.getBool(UpgradeCoreIndex.COLLECTION_UPGRADE_PARAM, false)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "In SolrCloud mode, single cores can't be upgraded. Use the Collections API"
              + " action=UPGRADEINDEX to upgrade the collection. Only checkOnly=true is supported on"
              + " a core.");
    }

    final var requestBody = new UpgradeCoreIndexRequestBody();
    requestBody.updateChain = params.get(UpdateParams.UPDATE_CHAIN);
    requestBody.checkOnly = checkOnly;
    requestBody.maxPasses = params.getInt("maxPasses");
    final UpgradeCoreIndexResponse response =
        upgradeCoreIndexApi.upgradeCoreIndex(cname, requestBody);
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(it.rsp, response);

    if (isAsync) {
      final var opResponse = new SimpleOrderedMap<>();
      V2ApiUtils.squashIntoNamedListWithoutHeader(opResponse, response);
      // REQUESTSTATUS is returning the inner response NamedList as a positional array
      // ([k1,v1,k2,v2...]).
      // so converting to a map
      it.rsp.addResponse(opResponse.asMap(1));
    }
  }
}
