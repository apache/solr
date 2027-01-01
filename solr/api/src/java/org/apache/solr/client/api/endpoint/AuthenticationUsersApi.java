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
import org.apache.solr.client.api.model.GetUserResponse;
import org.apache.solr.client.api.model.ListUsersResponse;
import org.apache.solr.client.api.model.SetUserRequestBody;
import org.apache.solr.client.api.model.SolrJerseyResponse;

/**
 * V2 APIs for Basic Authentication users.
 *
 * <p>With MultiAuthPlugin, the {@code scheme} parameter selects which scheme's users to act on, and
 * is required. Otherwise it must be omitted.
 */
@Path("/cluster/security/authentication/users")
public interface AuthenticationUsersApi {
  String SCHEME_DESCRIPTION =
      "The MultiAuthPlugin scheme these users belong to. Required with MultiAuthPlugin; must be"
          + " omitted otherwise.";

  @GET
  @Operation(
      summary = "List the usernames configured for Basic Authentication.",
      tags = {"authentication"})
  ListUsersResponse listUsers(
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme);

  @GET
  @Path("/{username}")
  @Operation(
      summary = "Check that a Basic Authentication user exists.",
      tags = {"authentication"})
  GetUserResponse getUser(
      @Parameter(description = "The username to look up.", required = true) @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme);

  @PUT
  @Path("/{username}")
  @Operation(
      summary = "Create a new user, or change an existing user's password.",
      tags = {"authentication"})
  SolrJerseyResponse createOrUpdateUser(
      @Parameter(description = "The username to create or update.", required = true)
          @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme,
      @RequestBody(description = "The new password for this user.", required = true)
          SetUserRequestBody requestBody)
      throws Exception;

  @DELETE
  @Path("/{username}")
  @Operation(
      summary = "Delete a Basic Authentication user.",
      tags = {"authentication"})
  SolrJerseyResponse deleteUser(
      @Parameter(description = "The username to delete.", required = true) @PathParam("username")
          String username,
      @Parameter(description = SCHEME_DESCRIPTION) @QueryParam("scheme") String scheme)
      throws Exception;
}
