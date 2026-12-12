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
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import org.apache.solr.client.api.model.CreatePermissionResponse;
import org.apache.solr.client.api.model.GetPermissionResponse;
import org.apache.solr.client.api.model.ListPermissionsResponse;
import org.apache.solr.client.api.model.PermissionDefinition;
import org.apache.solr.client.api.model.SolrJerseyResponse;

/**
 * V2 APIs for Rule-Based Authorization permissions, listed in evaluation order and addressed by a
 * stable id.
 */
@Path("/cluster/security/authorization/permissions")
public interface AuthorizationPermissionsApi {
  @GET
  @Operation(
      summary = "List the configured permissions, in evaluation order.",
      tags = {"authorization"})
  ListPermissionsResponse listPermissions();

  @POST
  @Operation(
      summary = "Create a new permission.",
      tags = {"authorization"})
  CreatePermissionResponse createPermission(
      @RequestBody(description = "The permission to create.", required = true)
          PermissionDefinition requestBody)
      throws Exception;

  @GET
  @Path("/{id}")
  @Operation(
      summary = "Get a permission.",
      tags = {"authorization"})
  GetPermissionResponse getPermission(
      @Parameter(description = "The id of the permission to get.", required = true) @PathParam("id")
          String id);

  @PUT
  @Path("/{id}")
  @Operation(
      summary = "Update an existing permission, or move it with 'before'.",
      tags = {"authorization"})
  SolrJerseyResponse updatePermission(
      @Parameter(description = "The id of the permission to update.", required = true)
          @PathParam("id")
          String id,
      @RequestBody(description = "The fields to update.", required = true)
          PermissionDefinition requestBody)
      throws Exception;

  @DELETE
  @Path("/{id}")
  @Operation(
      summary = "Delete a permission.",
      tags = {"authorization"})
  SolrJerseyResponse deletePermission(
      @Parameter(description = "The id of the permission to delete.", required = true)
          @PathParam("id")
          String id)
      throws Exception;
}
