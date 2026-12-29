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

import static org.apache.solr.common.SolrException.ErrorCode.NOT_FOUND;
import static org.apache.solr.security.PermissionNameProvider.Name.COLL_READ_PERM;

import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.apache.solr.client.api.endpoint.NodeRolesApi;
import org.apache.solr.client.api.model.NodeRolesResponse;
import org.apache.solr.client.api.model.SupportedNodeRolesResponse;
import org.apache.solr.client.api.model.SupportedNodeRolesResponse.SupportedRole;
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

  @Override
  @PermissionName(COLL_READ_PERM)
  public NodeRolesResponse listNodeRoles() throws Exception {
    final var response = instantiateJerseyResponse(NodeRolesResponse.class);
    validateZooKeeperAwareCoreContainer(coreContainer);
    final var zk = coreContainer.getZkController().getSolrCloudManager().getDistribStateManager();

    // During an upgrade, other nodes may advertise roles or modes unknown to this node.
    Map<String, Map<String, List<String>>> assignments = new HashMap<>();
    for (String role : zk.listData(ZkStateReader.NODE_ROLES)) {
      String rolePath = ZkStateReader.NODE_ROLES + "/" + role;
      Map<String, List<String>> modes = new HashMap<>();
      for (String mode : zk.listData(rolePath)) {
        modes.put(mode, zk.listData(rolePath + "/" + mode));
      }
      assignments.put(role, modes);
    }
    response.nodeRoles = assignments;
    return response;
  }

  @Override
  @PermissionName(COLL_READ_PERM)
  public SupportedNodeRolesResponse listSupportedNodeRoles() {
    final var response = instantiateJerseyResponse(SupportedNodeRolesResponse.class);
    response.supportedRoles = new HashMap<>();
    for (NodeRoles.Role role : NodeRoles.Role.values()) {
      var supported = new SupportedRole();
      supported.modes = role.supportedModes();
      response.supportedRoles.put(role.toString(), supported);
    }
    return response;
  }

  @Override
  @PermissionName(COLL_READ_PERM)
  public NodeRolesResponse listNodesForRole(String role) throws Exception {
    final var response = instantiateJerseyResponse(NodeRolesResponse.class);
    validateZooKeeperAwareCoreContainer(coreContainer);
    final var zk = coreContainer.getZkController().getSolrCloudManager().getDistribStateManager();
    final String rolePath = ZkStateReader.NODE_ROLES + "/" + role;
    final List<String> modeNames;
    try {
      modeNames = zk.listData(rolePath);
    } catch (NoSuchElementException e) {
      throw new SolrException(NOT_FOUND, "No such node role [" + role + "]", e);
    }
    Map<String, List<String>> modes = new HashMap<>();
    for (String mode : modeNames) {
      modes.put(mode, zk.listData(rolePath + "/" + mode));
    }
    response.nodeRoles = Map.of(role, modes);
    return response;
  }

  @Override
  @PermissionName(COLL_READ_PERM)
  public NodeRolesResponse listNodesForRoleMode(String role, String mode) throws Exception {
    // Other nodes may advertise roles or modes unknown to this node during a rolling upgrade.
    final var response = instantiateJerseyResponse(NodeRolesResponse.class);
    validateZooKeeperAwareCoreContainer(coreContainer);
    final var zk = coreContainer.getZkController().getSolrCloudManager().getDistribStateManager();
    final List<String> nodes;
    try {
      nodes = zk.listData(ZkStateReader.NODE_ROLES + "/" + role + "/" + mode);
    } catch (NoSuchElementException e) {
      throw new SolrException(NOT_FOUND, "No such node role/mode [" + role + "/" + mode + "]", e);
    }
    response.nodeRoles = Map.of(role, Map.of(mode, nodes));
    return response;
  }
}
