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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.client.api.endpoint.AuthorizationPermissionsApi;
import org.apache.solr.client.api.model.CreatePermissionResponse;
import org.apache.solr.client.api.model.GetPermissionResponse;
import org.apache.solr.client.api.model.ListPermissionsResponse;
import org.apache.solr.client.api.model.PermissionDefinition;
import org.apache.solr.client.api.model.PermissionDetails;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.SecurityConfHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.RuleBasedAuthorizationPluginBase;

/** V2 APIs for permissions, using the existing security configuration commands. */
public class Permissions extends AdminAPIBase implements AuthorizationPermissionsApi {
  private static final String AUTHORIZATION_KEY = "authorization";
  private static final String ID = "id";
  private static final String INDEX = "index";
  private static final String BEFORE = "before";

  private final SecurityConfHandler securityConfHandler;

  @Inject
  public Permissions(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
    this.securityConfHandler = coreContainer.getSecurityConfHandler();
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public ListPermissionsResponse listPermissions() {
    final var response = instantiateJerseyResponse(ListPermissionsResponse.class);
    List<PermissionDetails> permissions = new ArrayList<>();
    for (Map<String, Object> permission : fetchPermissions()) {
      permissions.add(toPermissionDetails(permission));
    }
    response.permissions = permissions;
    return response;
  }

  @Override
  @PermissionName(SECURITY_READ_PERM)
  public GetPermissionResponse getPermission(String id) {
    List<Map<String, Object>> permissions = fetchPermissions();
    ensurePermissionExists(permissions, id);
    final var response = instantiateJerseyResponse(GetPermissionResponse.class);
    response.permission = toPermissionDetails(permissions.get(positionOf(permissions, id)));
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public CreatePermissionResponse createPermission(PermissionDefinition requestBody)
      throws Exception {
    requireBody(requestBody);
    List<Map<String, Object>> existing = fetchPermissions();
    Map<String, Object> dataMap = toDataMap(requestBody, existing);
    editPermissions("set-permission", dataMap);

    Set<Object> existingIds = new HashSet<>();
    existing.forEach(p -> existingIds.add(p.get(ID)));
    int position =
        requestBody.before == null ? existing.size() : positionOf(existing, requestBody.before);
    final var response = instantiateJerseyResponse(CreatePermissionResponse.class);
    response.id = createdId(fetchPermissions(), existingIds, position);
    return response;
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse updatePermission(String id, PermissionDefinition requestBody)
      throws Exception {
    requireBody(requestBody);
    List<Map<String, Object>> existing = fetchPermissions();
    ensurePermissionExists(existing, id);
    Object bodyId = requestBody.unknownProperties().remove(ID);
    if (bodyId != null && !id.equals(bodyId)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Body 'id' does not match the id in the path");
    }
    Map<String, Object> dataMap = toDataMap(requestBody, existing);
    dataMap.put(ID, id);
    editPermissions("update-permission", dataMap);
    return instantiateJerseyResponse(SolrJerseyResponse.class);
  }

  @Override
  @PermissionName(SECURITY_EDIT_PERM)
  public SolrJerseyResponse deletePermission(String id) throws Exception {
    ensurePermissionExists(fetchPermissions(), id);
    Map<String, Object> dataMap = new LinkedHashMap<>();
    dataMap.put(ID, id);
    editPermissions("delete-permission", dataMap);
    return instantiateJerseyResponse(SolrJerseyResponse.class);
  }

  private void editPermissions(String command, Map<String, Object> dataMap) throws Exception {
    securityConfHandler.editSecurityConfig(
        solrQueryRequest, AUTHORIZATION_KEY, List.of(new CommandOperation(command, dataMap)));
  }

  private static void requireBody(PermissionDefinition requestBody) {
    if (requestBody == null) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Missing required request body");
    }
  }

  private static void ensurePermissionExists(List<Map<String, Object>> permissions, String id) {
    if (positionOf(permissions, id) < 0) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND, "No permission exists with id [" + id + "]");
    }
  }

  private static int positionOf(List<Map<String, Object>> permissions, String id) {
    for (int i = 0; i < permissions.size(); i++) {
      if (id.equals(permissions.get(i).get(ID))) {
        return i;
      }
    }
    return -1;
  }

  /**
   * Picks the permission this request created: the one whose id is new, preferring the expected
   * position when concurrent creates added others.
   */
  private static String createdId(
      List<Map<String, Object>> permissions, Set<Object> previousIds, int expectedPosition) {
    String created = null;
    for (int i = 0; i < permissions.size(); i++) {
      Object id = permissions.get(i).get(ID);
      if (previousIds.contains(id)) {
        continue;
      }
      if (i == expectedPosition || created == null) {
        created = (String) id;
      }
    }
    return created;
  }

  /** Reads the permissions with the index and id that edit commands address them by. */
  @SuppressWarnings("unchecked")
  private List<Map<String, Object>> fetchPermissions() {
    // Bypass the ZooKeeper cache so reads observe completed writes.
    Map<String, Object> authorizationConf =
        (Map<String, Object>)
            securityConfHandler.getSecurityConfig(true).getData().get(AUTHORIZATION_KEY);
    if (authorizationConf == null) {
      return List.of();
    }
    Object permissions = authorizationConf.get("permissions");
    return permissions == null
        ? List.of()
        : RuleBasedAuthorizationPluginBase.addressablePermissions(
            (List<Map<String, Object>>) permissions);
  }

  private static PermissionDetails toPermissionDetails(Map<String, Object> raw) {
    PermissionDetails details = new PermissionDetails();
    details.id = (String) raw.get(ID);
    details.name = (String) raw.get("name");
    details.role = asListOrEmptyIfNull(raw, "role");
    details.collection = asListOrEmptyIfNull(raw, "collection");
    details.path = asList(raw.get("path"));
    details.method = asList(raw.get("method"));
    @SuppressWarnings("unchecked")
    Map<String, Object> params =
        raw.get("params") instanceof Map ? (Map<String, Object>) raw.get("params") : null;
    details.params = params;
    return details;
  }

  /** A key stored as null reads as an empty list, so that it round-trips through updates. */
  private static List<String> asListOrEmptyIfNull(Map<String, Object> raw, String key) {
    return raw.containsKey(key) && raw.get(key) == null ? List.of() : asList(raw.get(key));
  }

  @SuppressWarnings("unchecked")
  private static List<String> asList(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof List) {
      return (List<String>) value;
    }
    return List.of(String.valueOf(value));
  }

  /**
   * Converts the non-null fields of a {@link PermissionDefinition} request body into the {@code
   * Map} shape the {@code set-permission}/{@code update-permission} commands expect, translating
   * {@code before} from an id to the index those commands take.
   */
  private static Map<String, Object> toDataMap(
      PermissionDefinition def, List<Map<String, Object>> existing) {
    if (def.unknownProperties().containsKey(INDEX)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Permissions are addressed by id; use 'before' to position one");
    }
    Map<String, Object> dataMap = new LinkedHashMap<>(def.unknownProperties());
    if (def.name != null) {
      dataMap.put("name", def.name);
    }
    if (def.role != null) {
      dataMap.put("role", def.role.isEmpty() ? null : def.role);
    }
    if (def.collection != null) {
      dataMap.put("collection", def.collection.isEmpty() ? null : def.collection);
    }
    if (def.path != null) {
      dataMap.put("path", def.path);
    }
    if (def.method != null) {
      dataMap.put("method", def.method);
    }
    if (def.params != null) {
      dataMap.put("params", def.params);
    }
    if (def.before != null) {
      int position = positionOf(existing, def.before);
      if (position < 0) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "No permission exists with id [" + def.before + "] to place before");
      }
      dataMap.put(BEFORE, existing.get(position).get(INDEX));
    }
    return dataMap;
  }
}
