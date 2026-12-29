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
package org.apache.solr.client.api.endpoint;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import org.apache.solr.client.api.model.NodeRolesResponse;
import org.apache.solr.client.api.model.SupportedNodeRolesResponse;

/** APIs for reading node role assignments and supported roles. */
@Path("/cluster/node-roles")
public interface NodeRolesApi {
  @GET
  @Operation(
      summary = "List node role assignments in SolrCloud.",
      tags = {"node-roles"})
  NodeRolesResponse listNodeRoles() throws Exception;

  @GET
  @Path("/supported")
  @Operation(
      summary = "List the roles and modes supported by this Solr node.",
      tags = {"node-roles"})
  SupportedNodeRolesResponse listSupportedNodeRoles();

  @GET
  @Path("/role/{role}")
  @Operation(
      summary = "List node assignments for a role.",
      description = "Requires SolrCloud. Returns 404 if the role does not exist.",
      tags = {"node-roles"})
  NodeRolesResponse listNodesForRole(
      @Parameter(description = "The name of the node role.", required = true) @PathParam("role")
          String role)
      throws Exception;

  @GET
  @Path("/role/{role}/{mode}")
  @Operation(
      summary = "List nodes for a role and mode.",
      description = "Requires SolrCloud. Returns 404 if the role or mode does not exist.",
      tags = {"node-roles"})
  NodeRolesResponse listNodesForRoleMode(
      @Parameter(description = "The name of the node role.", required = true) @PathParam("role")
          String role,
      @Parameter(description = "The mode of the node role.", required = true) @PathParam("mode")
          String mode)
      throws Exception;
}
