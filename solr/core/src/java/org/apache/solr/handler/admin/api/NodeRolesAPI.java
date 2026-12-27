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

import static org.apache.solr.security.PermissionNameProvider.Name.COLL_READ_PERM;

import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.client.api.endpoint.NodeRolesApi;
import org.apache.solr.client.api.model.NodeRolesResponse;
import org.apache.solr.client.api.model.SupportedNodeRolesResponse;
import org.apache.solr.client.solrj.cloud.DistribStateManager;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.NodeRoles;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;

/** Read the cluster's node-role assignments. */
public class NodeRolesAPI extends AdminAPIBase implements NodeRolesApi {
  @Inject
  public NodeRolesAPI(CoreContainer coreContainer, SolrQueryRequest req, SolrQueryResponse rsp) {
    super(coreContainer, req, rsp);
  }

  private DistribStateManager stateManager() {
    return coreContainer.getZkController().getSolrCloudManager().getDistribStateManager();
  }

  @Override
  @PermissionName(COLL_READ_PERM)
  public NodeRolesResponse listNodeRoles() {
    final var response = instantiateJerseyResponse(NodeRolesResponse.class);
    response.nodeRoles = readRecursive(ZkStateReader.NODE_ROLES, stateManager(), 3);
    return response;
  }

  @Override
  @PermissionName(COLL_READ_PERM)
  public SupportedNodeRolesResponse listSupportedNodeRoles() {
    final var response = instantiateJerseyResponse(SupportedNodeRolesResponse.class);
    response.supportedRoles = new HashMap<>();
    for (NodeRoles.Role role : NodeRoles.Role.values()) {
      response.supportedRoles.put(role.toString(), Map.of("modes", role.supportedModes()));
    }
    return response;
  }

  private static Object readRecursive(String path, DistribStateManager zk, int depth) {
    if (depth == 0) return null;
    Map<String, Object> result;
    try {
      List<String> children = zk.listData(path);
      if (children != null && !children.isEmpty()) {
        result = new HashMap<>();
      } else {
        return Set.of();
      }
      for (String child : children) {
        result.put(child, readRecursive(path + "/" + child, zk, depth - 1));
      }
    } catch (Exception e) {
      throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, e);
    }
    return depth == 1 ? result.keySet() : result;
  }
}
