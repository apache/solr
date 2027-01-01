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
package org.apache.solr.security;

import static org.apache.solr.common.util.CommandOperation.captureErrors;
import static org.apache.solr.common.util.Utils.getObjectByPath;

import java.io.IOException;
import java.io.StringReader;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.common.util.Utils;
import org.apache.solr.handler.DumpRequestHandler;
import org.apache.solr.handler.ReplicationHandler;
import org.apache.solr.handler.SchemaHandler;
import org.apache.solr.handler.UpdateRequestHandler;
import org.apache.solr.handler.admin.CollectionsHandler;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.handler.admin.PropertiesRequestHandler;
import org.apache.solr.handler.component.SearchHandler;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.security.AuthorizationContext.CollectionRequest;
import org.apache.solr.security.AuthorizationContext.RequestType;
import org.apache.solr.util.LogLevel;
import org.hamcrest.core.IsInstanceOf;
import org.junit.Before;
import org.junit.Test;

/**
 * Base class for testing RBAC. This will test the {@link RuleBasedAuthorizationPlugin}
 * implementation but also serves as a base class for testing other subclasses
 */
@SuppressWarnings("unchecked")
@LogLevel("org.apache.solr.security=TRACE")
public class BaseTestRuleBasedAuthorizationPlugin extends SolrTestCaseJ4 {
  protected Map<String, Object> rules;

  final int STATUS_OK = 200;
  final int FORBIDDEN = 403;
  final int PROMPT_FOR_CREDENTIALS = 401;

  @Override
  public void setUp() throws Exception {
    super.setUp();
    resetPermissionsAndRoles();
  }

  @Before
  public void setupPermissionsAndRoles() {
    resetPermissionsAndRoles();
  }

  protected void resetPermissionsAndRoles() {
    String permissions =
        "{"
            + "  user-role : {"
            + "    steve: [dev,user],"
            + "    tim: [dev,admin],"
            + "    joe: [user],"
            + "    noble:[dev,user]"
            + "  },"
            + "  permissions : ["
            + "    {name:'schema-edit',"
            + "      role:admin},"
            + "    {name:'collection-admin-read',"
            + "      role:null},"
            + "    {name:collection-admin-edit ,"
            + "      role:admin},"
            + "    {name:mycoll_update,"
            + "      collection:mycoll,"
            + "      path:'/update/*',"
            + "      role:[dev,admin]"
            + "    },"
            + "{name:read, role:dev },"
            + "{name:freeforall, path:'/foo', role:'*'}]}";
    rules = (Map<String, Object>) Utils.fromJSONString(permissions);
  }

  @Test
  public void testBasicPermissions() {
    checkRules(
        Map.of(
            "resource",
            "/update/json/docs",
            "httpMethod",
            "POST",
            "userPrincipal",
            "unknownuser",
            "collectionRequests",
            "freeforall",
            "handler",
            new UpdateRequestHandler()),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/update/json/docs",
            "httpMethod",
            "POST",
            "userPrincipal",
            "tim",
            "collectionRequests",
            "mycoll",
            "handler",
            new UpdateRequestHandler()),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/update/json/docs",
            "httpMethod",
            "POST",
            "collectionRequests",
            "mycoll",
            "handler",
            new UpdateRequestHandler()),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/schema",
            "userPrincipal",
            "somebody",
            "collectionRequests",
            "mycoll",
            "httpMethod",
            "POST",
            "handler",
            new SchemaHandler()),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/schema",
            "userPrincipal",
            "somebody",
            "collectionRequests",
            "mycoll",
            "httpMethod",
            "GET",
            "handler",
            new SchemaHandler()),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/schema/fields",
            "userPrincipal",
            "somebody",
            "collectionRequests",
            "mycoll",
            "httpMethod",
            "GET",
            "handler",
            new SchemaHandler()),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/schema",
            "userPrincipal",
            "somebody",
            "collectionRequests",
            "mycoll",
            "httpMethod",
            "POST",
            "handler",
            new SchemaHandler()),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "userPrincipal",
            "tim",
            "requestType",
            RequestType.ADMIN,
            "httpMethod",
            "GET",
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "LIST"))),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "requestType",
            RequestType.ADMIN,
            "httpMethod",
            "GET",
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "LIST"))),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "RELOAD"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "userPrincipal",
            "somebody",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "userPrincipal",
            "tim",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/select",
            "httpMethod",
            "GET",
            "handler",
            new SearchHandler(),
            "collectionRequests",
            List.of(new CollectionRequest("mycoll")),
            "userPrincipal",
            "joe"),
        FORBIDDEN);

    setUserRole("cio", "su");
    addPermission("all", "su");

    checkRules(
        Map.of(
            "resource",
            ReplicationHandler.PATH,
            "httpMethod",
            "POST",
            "userPrincipal",
            "tim",
            "handler",
            new ReplicationHandler(),
            "collectionRequests",
            List.of(new CollectionRequest("mycoll"))),
        STATUS_OK); // Replication with no command stays on READ_PERM, which Tim has

    checkRules(
        Map.of(
            "resource",
            ReplicationHandler.PATH,
            "httpMethod",
            "POST",
            "userPrincipal",
            "cio",
            "handler",
            new ReplicationHandler(),
            "collectionRequests",
            List.of(new CollectionRequest("mycoll"))),
        FORBIDDEN); // User cio has role 'su' which does not have 'read' permission

    // Tim holds "read" but not "update"; state-changing replication commands must be rejected.
    checkRules(
        Map.of(
            "resource",
            ReplicationHandler.PATH,
            "httpMethod",
            "POST",
            "userPrincipal",
            "tim",
            "handler",
            new ReplicationHandler(),
            "collectionRequests",
            List.of(new CollectionRequest("mycoll")),
            "params",
            new MapSolrParams(Map.of("command", "backup"))),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/admin/collections",
            "userPrincipal",
            "tim",
            "requestType",
            AuthorizationContext.RequestType.ADMIN,
            "handler",
            new CollectionsHandler(),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        STATUS_OK);
  }

  @Test
  public void testReplicationBackupAllowedWithUpdatePerm() {
    // Positive counterpart: tim gains "update" via the admin role and can POST command=backup.
    addPermission("update", "admin");

    checkRules(
        Map.of(
            "resource",
            ReplicationHandler.PATH,
            "httpMethod",
            "POST",
            "userPrincipal",
            "tim",
            "handler",
            new ReplicationHandler(),
            "collectionRequests",
            List.of(new CollectionRequest("mycoll")),
            "params",
            new MapSolrParams(Map.of("command", "backup"))),
        STATUS_OK);
  }

  @Test
  public void testCoreAdminPermissions() {
    addPermission("core-admin-edit", "su");
    addPermission("core-admin-read", "user");
    setUserRole("cio", "su");
    addPermission("all", "su");

    checkRules(
        Map.of(
            "resource",
            "/admin/cores",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CoreAdminHandler(null),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/admin/cores",
            "userPrincipal",
            "joe",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CoreAdminHandler(null),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/admin/cores",
            "userPrincipal",
            "joe",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CoreAdminHandler(null),
            "params",
            new MapSolrParams(Map.of("action", "STATUS"))),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/admin/cores",
            "userPrincipal",
            "cio",
            "requestType",
            RequestType.ADMIN,
            "handler",
            new CoreAdminHandler(null),
            "params",
            new MapSolrParams(Map.of("action", "CREATE"))),
        STATUS_OK);
  }

  @Test
  public void testParamsPermissions() {
    addPermission(
        "test-params", "admin", "/x", Map.of("key", Arrays.asList("REGEX:(?i)val1", "VAL2")));

    checkRules(
        Map.of(
            "resource",
            "/x",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "VAL1"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/x",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "Val1"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/x",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "Val1"))),
        PROMPT_FOR_CREDENTIALS);

    checkRules(
        Map.of(
            "resource",
            "/x",
            "userPrincipal",
            "joe",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "Val1"))),
        FORBIDDEN);

    checkRules(
        Map.of(
            "resource",
            "/x",
            "userPrincipal",
            "joe",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "Val2"))),
        STATUS_OK);

    checkRules(
        Map.of(
            "resource",
            "/x",
            "userPrincipal",
            "joe",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new DumpRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "VAL2"))),
        FORBIDDEN);
  }

  @Test
  public void testCustomRules() {
    Map<String, Object> customRules =
        (Map<String, Object>)
            Utils.fromJSONString(
                "{permissions:["
                    + "      {name:update, role:[admin_role,update_role]},"
                    + "      {name:read, role:[admin_role,update_role,read_role]}"
                    + "]}");

    checkRules(
        Map.of(
            "resource",
            "/update",
            "userPrincipal",
            "solr",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new UpdateRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "VAL2"))),
        FORBIDDEN,
        customRules);
  }

  @Test
  public void testWildcardPathAppliesWhenExactPathPermissionDoesNotMatch() {
    setUserRole("lister", "lister");
    setUserRole("boss", "admin");
    String listCollections =
        "{name:list-collections, collection:null, path:'/admin/collections', params:{action:LIST}, role:lister}";
    String adminAll = "{name:admin-all, collection:null, path:'/admin/*', role:admin}";

    // Declaration order must not matter.
    for (String[] permissions :
        List.of(
            new String[] {listCollections, adminAll}, new String[] {adminAll, listCollections})) {
      setPermissions(permissions);
      checkCollectionsAdminRequest("lister", "LIST", STATUS_OK);
      checkCollectionsAdminRequest("lister", "DELETE", FORBIDDEN);
      checkCollectionsAdminRequest("lister", "CREATE", FORBIDDEN);
      checkCollectionsAdminRequest("boss", "DELETE", STATUS_OK);
      checkCollectionsAdminRequest(null, "DELETE", PROMPT_FOR_CREDENTIALS);
    }
  }

  @Test
  public void testLongestWildcardPrefixIsCheckedFirst() {
    setUserRole("lister", "lister");
    setUserRole("boss", "admin");
    setPermissions(
        "{name:admin-all, collection:null, path:'/admin/*', role:admin}",
        "{name:collections-all, collection:null, path:'/admin/collections/*', role:lister}");

    checkAdminRequest("lister", "/admin/collections/foo", new CollectionsHandler(), STATUS_OK);
    checkAdminRequest("lister", "/admin/cores", new CoreAdminHandler(), FORBIDDEN);
    checkAdminRequest("boss", "/admin/cores", new CoreAdminHandler(), STATUS_OK);
  }

  @Test
  public void testBareStarPathAppliesToAllPaths() {
    setUserRole("lister", "lister");
    setUserRole("boss", "admin");
    setPermissions(
        "{name:list-collections, collection:null, path:'/admin/collections', params:{action:LIST}, role:lister}",
        "{name:lockdown, collection:null, path:'*', role:admin}");

    checkCollectionsAdminRequest("lister", "LIST", STATUS_OK);
    checkCollectionsAdminRequest("lister", "DELETE", FORBIDDEN);
    checkAdminRequest("lister", "/admin/cores", new CoreAdminHandler(), FORBIDDEN);
    checkAdminRequest("boss", "/admin/cores", new CoreAdminHandler(), STATUS_OK);
  }

  @Test
  public void testWildcardMatchesOnPathSegmentBoundary() {
    setUserRole("lister", "lister");
    setPermissions(
        "{name:open, collection:null, path:'/admin/c/*', role:null}",
        "{name:admin-all, collection:null, path:'/admin/*', role:admin}");

    checkAdminRequest("lister", "/admin/c", new CollectionsHandler(), STATUS_OK);
    checkAdminRequest("lister", "/admin/c/x", new CollectionsHandler(), STATUS_OK);
    checkAdminRequest("lister", "/admin/cores", new CoreAdminHandler(), FORBIDDEN);
    checkAdminRequest("lister", "/admin", new CollectionsHandler(), FORBIDDEN);
  }

  @Test
  public void testExactPathAlongsideWildcardWithSamePrefix() {
    setUserRole("lister", "lister");
    setPermissions(
        "{name:admin-all, collection:null, path:'/admin/*', role:admin}",
        "{name:admin-list, collection:null, path:'/admin', params:{action:LIST}, role:lister}");

    checkAdminRequest("lister", "/admin", new CollectionsHandler(), "LIST", STATUS_OK);
    checkAdminRequest("lister", "/admin", new CollectionsHandler(), "DELETE", FORBIDDEN);
  }

  @Test
  public void testCollectionScopedWildcard() {
    setUserRole("lister", "lister");
    setPermissions(
        "{name:mycoll-schema-read, collection:mycoll, path:'/schema', method:GET, role:lister}",
        "{name:mycoll-all, collection:mycoll, path:'/*', role:admin}");

    checkSchemaRequest("mycoll", "GET", STATUS_OK);
    checkSchemaRequest("mycoll", "POST", FORBIDDEN);
    checkSchemaRequest("othercoll", "POST", STATUS_OK);
  }

  private void checkSchemaRequest(String collection, String method, int expected) {
    checkRules(
        Map.of(
            "resource",
            "/schema",
            "httpMethod",
            method,
            "userPrincipal",
            "lister",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            collection,
            "handler",
            new SchemaHandler()),
        expected);
  }

  private void setPermissions(String... permissions) {
    List<Object> list = new ArrayList<>();
    for (String p : permissions) list.add(Utils.fromJSONString(p));
    rules.put("permissions", list);
  }

  private void checkCollectionsAdminRequest(String user, String action, int expected) {
    checkAdminRequest(user, "/admin/collections", new CollectionsHandler(), action, expected);
  }

  private void checkAdminRequest(
      String user, String resource, SolrRequestHandler handler, int expected) {
    checkAdminRequest(user, resource, handler, "LIST", expected);
  }

  private void checkAdminRequest(
      String user, String resource, SolrRequestHandler handler, String action, int expected) {
    Map<String, Object> values = new HashMap<>();
    values.put("resource", resource);
    values.put("httpMethod", "GET");
    values.put("requestType", RequestType.ADMIN);
    values.put("handler", handler);
    values.put("params", new MapSolrParams(Map.of("action", action)));
    if (user != null) values.put("userPrincipal", user);
    checkRules(values, expected);
  }

  /*
   * RuleBasedAuthorizationPlugin handles requests differently based on whether the underlying handler implements
   * PermissionNameProvider or not.  If this test fails because UpdateRequestHandler stops implementing
   * PermissionNameProvider, or PropertiesRequestHandler starts to, then just change the handlers used here.
   */
  @Test
  public void testAllPermissionAllowsActionsWhenUserHasCorrectRole() {
    SolrRequestHandler handler = new UpdateRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    setUserRole("dev", "dev");
    setUserRole("admin", "admin");
    addPermission("all", "dev", "admin");
    checkRules(
        Map.of(
            "resource",
            "/update",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            handler,
            "params",
            new MapSolrParams(Map.of("key", "VAL2"))),
        STATUS_OK);

    handler = new PropertiesRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    checkRules(
        Map.of(
            "resource",
            "/admin/info/properties",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            handler,
            "params",
            new MapSolrParams(Map.of())),
        STATUS_OK);
  }

  /*
   * RuleBasedAuthorizationPlugin handles requests differently based on whether the underlying handler implements
   * PermissionNameProvider or not.  If this test fails because UpdateRequestHandler stops implementing
   * PermissionNameProvider, or PropertiesRequestHandler starts to, then just change the handlers used here.
   */
  @Test
  public void testAllPermissionAllowsActionsWhenAssociatedRoleIsWildcard() {
    SolrRequestHandler handler = new UpdateRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    setUserRole("dev", "dev");
    setUserRole("admin", "admin");
    addPermission("all", "*");
    checkRules(
        Map.of(
            "resource",
            "/update",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new UpdateRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "VAL2"))),
        STATUS_OK);

    handler = new PropertiesRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    checkRules(
        Map.of(
            "resource",
            "/admin/info/properties",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            handler,
            "params",
            new MapSolrParams(Map.of())),
        STATUS_OK);
  }

  /*
   * RuleBasedAuthorizationPlugin handles requests differently based on whether the underlying handler implements
   * PermissionNameProvider or not.  If this test fails because UpdateRequestHandler stops implementing
   * PermissionNameProvider, or PropertiesRequestHandler starts to, then just change the handlers used here.
   */
  @Test
  public void testAllPermissionDeniesActionsWhenUserIsNotCorrectRole() {
    SolrRequestHandler handler = new UpdateRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    setUserRole("dev", "dev");
    setUserRole("admin", "admin");
    addPermission("all", "admin");
    checkRules(
        Map.of(
            "resource",
            "/update",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            new UpdateRequestHandler(),
            "params",
            new MapSolrParams(Map.of("key", "VAL2"))),
        FORBIDDEN);

    handler = new PropertiesRequestHandler();
    assertThat(handler, new IsInstanceOf(PermissionNameProvider.class));
    checkRules(
        Map.of(
            "resource",
            "/admin/info/properties",
            "userPrincipal",
            "dev",
            "requestType",
            RequestType.UNKNOWN,
            "collectionRequests",
            "go",
            "handler",
            handler,
            "params",
            new MapSolrParams(Map.of())),
        FORBIDDEN);
  }

  @Test
  @SuppressForbidden(reason = "singletonList(null) is intentional")
  public void testGetPermissionNamesForRoles() {
    // Tests the method that maps role(s) to permissions, used by SystemInfoHandler to provide UI
    // with logged-in user's permissions
    try (RuleBasedAuthorizationPluginBase plugin = createPlugin()) {
      plugin.init(rules);
      assertEquals(
          Set.of("mycoll_update", "read"), plugin.getPermissionNamesForRoles(Set.of("dev")));
      assertEquals(Set.of(), plugin.getPermissionNamesForRoles(Set.of("user")));
      assertEquals(
          Set.of("schema-edit", "collection-admin-edit", "mycoll_update"),
          plugin.getPermissionNamesForRoles(Set.of("admin")));
      assertEquals(
          Set.of("schema-edit", "collection-admin-edit", "mycoll_update", "read"),
          plugin.getPermissionNamesForRoles(Set.of("admin", "dev")));
      assertEquals(Set.of(), plugin.getPermissionNamesForRoles(null));
      assertEquals(
          Set.of("collection-admin-read"),
          plugin.getPermissionNamesForRoles(Collections.singletonList(null)));
      assertEquals(Set.of("freeforall"), plugin.getPermissionNamesForRoles(List.of("*")));
    } catch (IOException e) {
      ; // swallow error, otherwise you have to add a _lot_ of exceptions to methods.
    }
  }

  void addPermission(String permissionName, String role, String path, Map<String, Object> params) {
    ((List) rules.get("permissions"))
        .add(Map.of("name", permissionName, "role", role, "path", path, "params", params));
  }

  protected void addPermission(String permissionName, String... roles) {
    ((List) rules.get("permissions"))
        .add(Map.of("name", permissionName, "role", Arrays.asList(roles)));
  }

  protected void setUserRole(String user, String role) {
    ((Map) rules.get("user-role")).put(user, role);
  }

  public void testEditRules() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: config-edit, role: admin } }", true);
    assertEquals("config-edit", getObjectByPath(perms.conf, false, "permissions[0]/name"));
    assertEquals(1, perms.getVal("permissions[0]/index"));
    assertEquals("admin", perms.getVal("permissions[0]/role"));
    perms.runCmd("{set-permission : {name: config-edit, role: [admin, dev], index:2 } }", false);
    perms.runCmd("{set-permission : {name: config-edit, role: [admin, dev], index:1}}", true);
    Collection<String> roles = (Collection<String>) perms.getVal("permissions[0]/role");
    assertEquals(2, roles.size());
    assertTrue(roles.contains("admin"));
    assertTrue(roles.contains("dev"));
    perms.runCmd(
        "{set-permission : {role: [admin, dev], collection: x , path: '/a/b' , method :[GET, POST] }}",
        true);
    assertNotNull(perms.getVal("permissions[1]"));
    assertEquals("x", perms.getVal("permissions[1]/collection"));
    assertEquals("/a/b", perms.getVal("permissions[1]/path"));
    perms.runCmd("{update-permission : {index : 2, method : POST }}", true);
    assertEquals("POST", perms.getVal("permissions[1]/method"));
    assertEquals("/a/b", perms.getVal("permissions[1]/path"));

    perms.runCmd(
        "{set-permission : {name : read, collection : y, role:[guest, dev] ,  before :2}}", true);
    assertNotNull(perms.getVal("permissions[2]"));
    assertEquals("y", perms.getVal("permissions[1]/collection"));
    assertEquals("read", perms.getVal("permissions[1]/name"));
    assertEquals("POST", perms.getVal("permissions[2]/method"));
    assertEquals("/a/b", perms.getVal("permissions[2]/path"));

    perms.runCmd("{delete-permission : 3}", true);
    assertTrue(captureErrors(perms.parsedCommands).isEmpty());
    assertEquals("y", perms.getVal("permissions[1]/collection"));

    List<Map<String, Object>> permList = (List<Map<String, Object>>) perms.getVal("permissions");
    assertEquals(2, permList.size());
    assertEquals("config-edit", perms.getVal("permissions[0]/name"));
    assertEquals(1, perms.getVal("permissions[0]/index"));
    assertEquals("read", perms.getVal("permissions[1]/name"));
    assertEquals(2, perms.getVal("permissions[1]/index"));

    // delete a non-existent permission
    perms.runCmd("{delete-permission : 3}", false);
    assertEquals(1, perms.parsedCommands.size());
    assertEquals(1, perms.parsedCommands.get(0).getErrors().size());
    assertEquals("No such index: 3", perms.parsedCommands.get(0).getErrors().get(0));

    perms.runCmd("{delete-permission : 1}", true);
    assertTrue(captureErrors(perms.parsedCommands).isEmpty());
    permList = (List<Map<String, Object>>) perms.getVal("permissions");
    assertEquals(1, permList.size());
    // indexes should have been re-ordered after the delete operation, so now "read" has index==1
    assertEquals("read", perms.getVal("permissions[0]/name"));
    assertEquals(1, perms.getVal("permissions[0]/index"));
    // delete last remaining
    perms.runCmd("{delete-permission : 1}", true);
    assertTrue(captureErrors(perms.parsedCommands).isEmpty());
    permList = (List<Map<String, Object>>) perms.getVal("permissions");
    assertEquals(0, permList.size());
  }

  public void testDeleteByIdTwiceRemovesOnlyThatPermission() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: all, role: admin}}", true);
    perms.runCmd("{set-permission : {name: read, role: dev}}", true);
    perms.runCmd("{set-permission : {name: update, role: dev}}", true);
    Object readId = perms.getVal("permissions[1]/id");
    assertNotNull(readId);

    perms.runCmd("{delete-permission : {id : '" + readId + "'}}", true);
    perms.runCmd("{delete-permission : {id : '" + readId + "'}}", false);
    assertEquals(
        List.of("No such permission id: " + readId), perms.parsedCommands.get(0).getErrors());
    assertEquals(List.of("all", "update"), perms.names());
  }

  public void testIdsSurviveRenumbering() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: read, role: a}}", true);
    perms.runCmd("{set-permission : {name: update, role: a}}", true);
    perms.runCmd("{set-permission : {name: config-edit, role: a}}", true);
    Object updateId = perms.getVal("permissions[1]/id");
    Object configId = perms.getVal("permissions[2]/id");

    perms.runCmd("{delete-permission : 1}", true);
    perms.runCmd("{set-permission : {name: schema-edit, role: a, before: 1}}", true);
    assertEquals(List.of("schema-edit", "update", "config-edit"), perms.names());
    Object schemaId = perms.getVal("permissions[0]/id");
    assertNotNull(schemaId);
    assertNotEquals(updateId, schemaId);
    assertNotEquals(configId, schemaId);

    perms.runCmd("{update-permission : {id: '" + configId + "', role: c}}", true);
    perms.runCmd("{set-permission : {name: update, role: d, index: 2}}", true);
    assertEquals(updateId, perms.getVal("permissions[1]/id"));
    assertEquals("d", perms.getVal("permissions[1]/role"));
    assertEquals(configId, perms.getVal("permissions[2]/id"));
    assertEquals("c", perms.getVal("permissions[2]/role"));
    assertEquals(3, perms.getVal("permissions[2]/index"));

    perms.runCmd("{update-permission : {id: '" + configId + "', index: 2, role: e}}", false);
    perms.runCmd("{update-permission : {id: nope, role: e}}", false);
    assertEquals(List.of("No such permission id: nope"), perms.parsedCommands.get(0).getErrors());
  }

  public void testBackfilledIdsAreDeterministicAndUnique() throws IOException {
    List<List<Object>> runs = new ArrayList<>();
    for (int run = 0; run < 2; run++) {
      Perms perms = new Perms();
      List<Map<String, Object>> stored = new ArrayList<>();
      stored.add(new HashMap<>(Map.of("name", "read", "role", "a")));
      stored.add(new HashMap<>(Map.of("name", "update", "role", "a", "id", "dup")));
      stored.add(new HashMap<>(Map.of("name", "read", "role", "a", "id", "dup")));
      perms.conf.put("permissions", stored);
      perms.runCmd("{update-permission : {index: 2, role: a}}", true);
      runs.add(perms.permissions().stream().map(p -> p.get("id")).toList());
    }
    assertEquals(runs.get(0), runs.get(1));
    assertEquals("dup", runs.get(0).get(1));
    assertEquals(3, Set.copyOf(runs.get(0)).size());
  }

  public void testUpdateByIdWithPartialIndexes() throws IOException {
    Perms perms = new Perms();
    List<Map<String, Object>> stored = new ArrayList<>();
    stored.add(new HashMap<>(Map.of("name", "read", "role", "a", "index", 1)));
    stored.add(new HashMap<>(Map.of("name", "update", "role", "a", "id", "u1")));
    stored.add(new HashMap<>(Map.of("name", "config-edit", "role", "a")));
    perms.conf.put("permissions", stored);

    perms.runCmd("{update-permission : {id: u1, role: b}}", true);
    assertEquals(List.of("read", "update", "config-edit"), perms.names());
    assertEquals("a", perms.getVal("permissions[0]/role"));
    assertEquals("b", perms.getVal("permissions[1]/role"));
    assertEquals("a", perms.getVal("permissions[2]/role"));
  }

  public void testZeroBasedIndexesStillWork() throws IOException {
    Perms perms = new Perms();
    List<Map<String, Object>> stored = new ArrayList<>();
    stored.add(new HashMap<>(Map.of("name", "read", "role", "a", "index", 0)));
    stored.add(new HashMap<>(Map.of("name", "update", "role", "a", "index", 1)));
    perms.conf.put("permissions", stored);
    perms.runCmd("{delete-permission : 0}", true);
    assertEquals(List.of("update"), perms.names());
  }

  public void testReadModifyWriteKeepsId() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: read, role: a}}", true);
    perms.runCmd("{set-permission : {name: update, role: a}}", true);
    Object readId = perms.getVal("permissions[0]/id");

    Map<String, Object> read = new HashMap<>(perms.permissions().get(0));
    read.put("role", "b");
    perms.runCmd(Utils.toJSONString(Map.of("update-permission", read)), true);
    read.put("role", "c");
    perms.runCmd(Utils.toJSONString(Map.of("set-permission", read)), true);
    assertEquals(readId, perms.getVal("permissions[0]/id"));
    assertEquals("c", perms.getVal("permissions[0]/role"));

    read.put("index", 2);
    perms.runCmd(Utils.toJSONString(Map.of("set-permission", read)), false);
    read.remove("index");
    perms.runCmd(Utils.toJSONString(Map.of("set-permission", read)), false);
  }

  public void testClientCannotSetId() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: read, role: a, id: mine}}", false);
    assertEquals(List.of("'id' is assigned by Solr"), perms.parsedCommands.get(0).getErrors());
  }

  public void testMoveByIdKeepsId() throws IOException {
    Perms perms = new Perms();
    perms.runCmd("{set-permission : {name: read, role: a}}", true);
    perms.runCmd("{set-permission : {name: update, role: a}}", true);
    perms.runCmd("{set-permission : {name: config-edit, role: a}}", true);
    Object readId = perms.getVal("permissions[0]/id");
    Object updateId = perms.getVal("permissions[1]/id");
    Object configId = perms.getVal("permissions[2]/id");

    perms.runCmd("{update-permission : {id: '" + configId + "', before: 1}}", true);
    assertEquals(List.of("config-edit", "read", "update"), perms.names());
    assertEquals(configId, perms.getVal("permissions[0]/id"));
    assertEquals("a", perms.getVal("permissions[0]/role"));
    assertEquals(1, perms.getVal("permissions[0]/index"));
    assertEquals(3, perms.getVal("permissions[2]/index"));

    perms.runCmd("{update-permission : {id: '" + updateId + "', before: 1, role: b}}", true);
    assertEquals(List.of("update", "config-edit", "read"), perms.names());
    assertEquals(updateId, perms.getVal("permissions[0]/id"));
    assertEquals("b", perms.getVal("permissions[0]/role"));

    // before itself leaves the order alone
    perms.runCmd("{update-permission : {id: '" + updateId + "', before: 1}}", true);
    assertEquals(List.of("update", "config-edit", "read"), perms.names());

    perms.runCmd("{set-permission : {id: '" + readId + "', name: read, role: c, before: 2}}", true);
    assertEquals(List.of("update", "read", "config-edit"), perms.names());
    assertEquals(readId, perms.getVal("permissions[1]/id"));
    assertEquals("c", perms.getVal("permissions[1]/role"));

    perms.runCmd("{set-permission : {id: nope, name: read, role: a, before: 1}}", false);
    assertEquals(List.of("No such permission id: nope"), perms.parsedCommands.get(0).getErrors());
  }

  static class Perms {
    Map<String, Object> conf = new HashMap<>();

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> permissions() {
      return (List<Map<String, Object>>) getVal("permissions");
    }

    List<Object> names() {
      return permissions().stream().map(p -> p.get("name")).toList();
    }

    ConfigEditablePlugin plugin = new RuleBasedAuthorizationPlugin();
    List<CommandOperation> parsedCommands;

    public void runCmd(String cmds, boolean failOnError) throws IOException {
      parsedCommands = CommandOperation.parse(new StringReader(cmds));
      Map<String, Object> edited = plugin.edit(conf, parsedCommands);
      if (edited != null) conf = edited;
      List<Map<String, Object>> maps = captureErrors(parsedCommands);
      if (failOnError) {
        assertTrue("unexpected error ," + maps, maps.isEmpty());
      } else {
        assertFalse("expected error", maps.isEmpty());
      }
    }

    public Object getVal(String path) {
      return getObjectByPath(conf, false, path);
    }
  }

  void checkRules(Map<String, Object> values, int expected) {
    checkRules(values, expected, rules);
  }

  void checkRules(Map<String, Object> values, int expected, Map<String, Object> permissions) {
    AuthorizationContext context = getMockContext(values);
    try (RuleBasedAuthorizationPluginBase plugin = createPlugin()) {
      plugin.init(permissions);
      AuthorizationResponse authResp = plugin.authorize(context);
      assertEquals(expected, authResp.statusCode);
    } catch (IOException e) {
      ; // swallow error, otherwise you have to add a _lot_ of exceptions to methods.
    }
  }

  protected RuleBasedAuthorizationPluginBase createPlugin() {
    return new RuleBasedAuthorizationPlugin();
  }

  AuthorizationContext getMockContext(Map<String, Object> values) {
    return new MockAuthorizationContext(values) {
      @Override
      public Principal getUserPrincipal() {
        Object userPrincipal = values.get("userPrincipal");
        return userPrincipal == null ? null : new SimplePrincipal(String.valueOf(userPrincipal));
      }

      @Override
      public String getUserName() {
        return String.valueOf(values.get("userName"));
      }
    };
  }

  protected abstract static class MockAuthorizationContext extends AuthorizationContext {
    private final Map<String, Object> values;

    public MockAuthorizationContext(Map<String, Object> values) {
      this.values = values;
    }

    @Override
    public SolrParams getParams() {
      SolrParams params = (SolrParams) values.get("params");
      return params == null ? SolrParams.of() : params;
    }

    @Override
    public String getUserName() {
      Principal userPrincipal = getUserPrincipal();
      return userPrincipal == null ? null : userPrincipal.getName();
    }

    @Override
    public String getHttpHeader(String header) {
      return null;
    }

    @Override
    public Enumeration<String> getHeaderNames() {
      return null;
    }

    @Override
    public String getRemoteAddr() {
      return null;
    }

    @Override
    public String getRemoteHost() {
      return null;
    }

    @Override
    public List<CollectionRequest> getCollectionRequests() {
      Object collectionRequests = values.get("collectionRequests");
      if (collectionRequests instanceof String) {
        return List.of(new CollectionRequest((String) collectionRequests));
      }
      return (List<CollectionRequest>) collectionRequests;
    }

    @Override
    public RequestType getRequestType() {
      return (RequestType) values.get("requestType");
    }

    @Override
    public String getHttpMethod() {
      return (String) values.get("httpMethod");
    }

    @Override
    public Object getHandler() {
      Object handler = values.get("handler");
      return handler instanceof String
          ? (PermissionNameProvider) request -> PermissionNameProvider.Name.get((String) handler)
          : handler;
    }

    @Override
    public String getResource() {
      return (String) values.get("resource");
    }
  }
}
