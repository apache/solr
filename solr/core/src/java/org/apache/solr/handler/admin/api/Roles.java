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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.api.endpoint.AuthorizationRolesApi;
import org.apache.solr.client.api.model.GetUserRolesResponse;
import org.apache.solr.client.api.model.ListUserRolesResponse;
import org.apache.solr.client.api.model.SetUserRolesRequestBody;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.SecurityConfHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationPlugin;
import org.apache.solr.security.MultiAuthRuleBasedAuthorizationPlugin;
import org.apache.solr.security.RuleBasedAuthorizationPlugin;

/** V2 APIs for user role assignments, using the existing security configuration commands. */
public class Roles extends AdminAPIBase implements AuthorizationRolesApi {
  private static final String AUTHORIZATION_KEY = "authorization";

  private final SecurityConfHandler securityConfHandler;

  @Inject
  public Roles(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
    this.securityConfHandler = coreContainer.getSecurityConfHandler();
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public ListUserRolesResponse listUserRoles(String scheme) {
    scheme = requireRoleStore(scheme);
    final var response = instantiateJerseyResponse(ListUserRolesResponse.class);
    Map<String, List<String>> userRoles = new LinkedHashMap<>();
    fetchUserRoleMap(scheme).forEach((user, roles) -> userRoles.put(user, normalizeToList(roles)));
    response.userRoles = userRoles;
    return response;
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public GetUserRolesResponse getUserRoles(String username, String scheme) {
    scheme = requireRoleStore(scheme);
    Map<String, Object> userRoles = fetchUserRoleMap(scheme);
    requireAssignment(userRoles, username);
    final var response = instantiateJerseyResponse(GetUserRolesResponse.class);
    response.roles = normalizeToList(userRoles.get(username));
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse setUserRoles(
      String username, String scheme, SetUserRolesRequestBody requestBody) throws Exception {
    scheme = requireRoleStore(scheme);
    if (requestBody == null || requestBody.roles == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Missing required field 'roles'");
    }
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    securityConfHandler.editSecurityConfig(
        solrQueryRequest,
        AUTHORIZATION_KEY,
        List.of(
            SecuritySchemes.command("set-user-role", scheme, Map.of(username, requestBody.roles))));
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse deleteUserRoles(String username, String scheme) throws Exception {
    scheme = requireRoleStore(scheme);
    requireAssignment(fetchUserRoleMap(scheme), username);
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    Map<String, Object> revokeRoles = new HashMap<>();
    revokeRoles.put(username, null);
    securityConfHandler.editSecurityConfig(
        solrQueryRequest,
        AUTHORIZATION_KEY,
        List.of(SecuritySchemes.command("set-user-role", scheme, revokeRoles)));
    return response;
  }

  /** Validates the scheme and that it stores role assignments, and returns the resolved scheme. */
  private String requireRoleStore(String scheme) {
    final AuthorizationPlugin configured = coreContainer.getAuthorizationPlugin();
    AuthorizationPlugin plugin = configured;
    scheme =
        SecuritySchemes.resolve(
            scheme,
            configured instanceof MultiAuthRuleBasedAuthorizationPlugin,
            SecuritySchemes.fetchPluginConfig(securityConfHandler, AUTHORIZATION_KEY, null),
            name ->
                configured instanceof MultiAuthRuleBasedAuthorizationPlugin multiAuth
                    && multiAuth.getPlugin(name) instanceof RuleBasedAuthorizationPlugin);
    if (plugin instanceof MultiAuthRuleBasedAuthorizationPlugin multiAuth) {
      plugin = multiAuth.getPlugin(scheme);
    }
    if (!(plugin instanceof RuleBasedAuthorizationPlugin)) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          scheme != null
              ? "Scheme [" + scheme + "] has no user roles in Solr"
              : "The authorization plugin has no user roles in Solr");
    }
    return scheme;
  }

  private static void requireAssignment(Map<String, Object> userRoles, String username) {
    if (!userRoles.containsKey(username)) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND, "User [" + username + "] has no roles assigned");
    }
  }

  private Map<String, Object> fetchUserRoleMap(String scheme) {
    return SecuritySchemes.fetchPluginMap(
        securityConfHandler, AUTHORIZATION_KEY, scheme, "user-role");
  }

  private static List<String> normalizeToList(Object rolesValue) {
    if (rolesValue == null) {
      return List.of();
    }
    if (rolesValue instanceof List<?> roles) {
      return roles.stream().map(String::valueOf).toList();
    }
    return List.of(String.valueOf(rolesValue));
  }
}
