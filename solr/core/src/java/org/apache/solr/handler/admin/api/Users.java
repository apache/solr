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

import static org.apache.solr.security.PermissionNameProvider.Name.SECURITY_EDIT_PERM;
import static org.apache.solr.security.PermissionNameProvider.Name.SECURITY_READ_PERM;

import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.api.endpoint.AuthenticationUsersApi;
import org.apache.solr.client.api.model.GetUserResponse;
import org.apache.solr.client.api.model.ListUsersResponse;
import org.apache.solr.client.api.model.SetUserRequestBody;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.SecurityConfHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthenticationPlugin;
import org.apache.solr.security.BasicAuthPlugin;
import org.apache.solr.security.MultiAuthPlugin;

/** V2 APIs for Basic Authentication users, using the existing security configuration commands. */
public class Users extends AdminAPIBase implements AuthenticationUsersApi {
  private static final String AUTHENTICATION_KEY = "authentication";

  private final SecurityConfHandler securityConfHandler;

  @Inject
  public Users(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
    this.securityConfHandler = coreContainer.getSecurityConfHandler();
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public ListUsersResponse listUsers(String scheme) {
    scheme = requireUserStore(scheme);
    final var response = instantiateJerseyResponse(ListUsersResponse.class);
    response.users = new ArrayList<>(fetchCredentials(scheme).keySet());
    return response;
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public GetUserResponse getUser(String username, String scheme) {
    scheme = requireUserStore(scheme);
    requireUser(fetchCredentials(scheme), username);
    final var response = instantiateJerseyResponse(GetUserResponse.class);
    response.username = username;
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse createOrUpdateUser(
      String username, String scheme, SetUserRequestBody requestBody) throws Exception {
    scheme = requireUserStore(scheme);
    if (requestBody == null || requestBody.password == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Missing required field 'password'");
    }
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    securityConfHandler.editSecurityConfig(
        solrQueryRequest,
        AUTHENTICATION_KEY,
        List.of(
            SecuritySchemes.command("set-user", scheme, Map.of(username, requestBody.password))));
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse deleteUser(String username, String scheme) throws Exception {
    scheme = requireUserStore(scheme);
    Map<String, Object> credentials = fetchCredentials(scheme);
    requireUser(credentials, username);
    if (credentials.size() == 1) {
      throw new SolrException(SolrException.ErrorCode.CONFLICT, "Cannot delete the last user");
    }
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    securityConfHandler.editSecurityConfig(
        solrQueryRequest,
        AUTHENTICATION_KEY,
        List.of(SecuritySchemes.command("delete-user", scheme, List.of(username))));
    return response;
  }

  /** Validates the scheme and that it stores users in Solr, and returns the resolved scheme. */
  private String requireUserStore(String scheme) {
    final AuthenticationPlugin configured = coreContainer.getAuthenticationPlugin();
    AuthenticationPlugin plugin = configured;
    scheme =
        SecuritySchemes.resolve(
            scheme,
            configured instanceof MultiAuthPlugin,
            SecuritySchemes.fetchPluginConfig(securityConfHandler, AUTHENTICATION_KEY, null),
            name ->
                configured instanceof MultiAuthPlugin multiAuth
                    && multiAuth.getPlugin(name) instanceof BasicAuthPlugin);
    if (plugin instanceof MultiAuthPlugin multiAuth) {
      plugin = multiAuth.getPlugin(scheme);
    }
    if (!(plugin instanceof BasicAuthPlugin)) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          scheme != null
              ? "Scheme [" + scheme + "] has no users in Solr"
              : "The authentication plugin has no users in Solr");
    }
    return scheme;
  }

  private static void requireUser(Map<String, Object> credentials, String username) {
    if (!credentials.containsKey(username)) {
      throw new SolrException(SolrException.ErrorCode.NOT_FOUND, "No such user [" + username + "]");
    }
  }

  private Map<String, Object> fetchCredentials(String scheme) {
    return SecuritySchemes.fetchPluginMap(
        securityConfHandler, AUTHENTICATION_KEY, scheme, "credentials");
  }
}
