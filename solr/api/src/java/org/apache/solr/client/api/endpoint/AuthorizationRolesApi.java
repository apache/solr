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
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import org.apache.solr.client.api.model.GetUserRolesResponse;
import org.apache.solr.client.api.model.ListUserRolesResponse;
import org.apache.solr.client.api.model.SetUserRolesRequestBody;
import org.apache.solr.client.api.model.SolrJerseyResponse;

/**
 * V2 APIs for user role assignments.
 *
 * <p>With MultiAuthRuleBasedAuthorizationPlugin, the {@code scheme} parameter selects which
 * scheme's role assignments to act on, and is required. Otherwise it must be omitted. Permissions
 * are shared across schemes.
 */
@Path("/cluster/security/authorization/users")
public interface AuthorizationRolesApi {
  String SCHEME_DESCRIPTION =
      "The MultiAuthRuleBasedAuthorizationPlugin scheme these role assignments belong to. Required"
          + " with MultiAuthRuleBasedAuthorizationPlugin; must be omitted otherwise.";

  @GET
  @Operation(
      summary = "List every user's role assignments.",
      tags = {"authorization"})
  ListUserRolesResponse listUserRoles(
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme);

  @GET
  @Path("/{username}/roles")
  @Operation(
      summary = "Get the roles assigned to a user.",
      tags = {"authorization"})
  GetUserRolesResponse getUserRoles(
      @Parameter(description = "The username to look up.", required = true) @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme);

  @PUT
  @Path("/{username}/roles")
  @Operation(
      summary = "Assign roles to a user, replacing any roles it already has.",
      tags = {"authorization"})
  SolrJerseyResponse setUserRoles(
      @Parameter(description = "The username to assign roles to.", required = true)
          @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme,
      @RequestBody(description = "The roles to assign.", required = true)
          SetUserRolesRequestBody requestBody)
      throws Exception;

  @DELETE
  @Path("/{username}/roles")
  @Operation(
      summary = "Revoke all roles from a user.",
      tags = {"authorization"})
  SolrJerseyResponse deleteUserRoles(
      @Parameter(description = "The username to revoke roles from.", required = true)
          @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme)
      throws Exception;
}
