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
package org.apache.solr.webapp;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.common.util.NamedList;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;

/**
 * Tests the Admin UI with BasicAuth enabled: the login screen flow and the Security screen,
 * including adding a user through the UI dialog.
 */
public class AdminUiSecurityAuthTest extends AdminUiTestBase {

  private static final String USER = "solr";
  private static final String PASS = "SolrRocks";

  @BeforeClass
  public static void setSecurityConfig() {
    // consumed by AdminUiTestBase when the cluster starts lazily on first use
    // The single-Basic MultiAuth format version 2 layout that bin/solr auth enable writes.
    securityJson =
        """
        {
          "formatVersion": 2,
          "authentication": {
            "class": "solr.MultiAuthPlugin",
            "schemes": [{
              "scheme": "basic",
              "class": "solr.BasicAuthPlugin",
              "blockUnknown": true,
              "credentials": {"solr": "IV0EHq1OnNrj6gvRCwvFwTrZ1+z1oBbnQdiVC3otuq0= \
        Ndd7LKvVBAaZIF0QAVi1ekCfAJXr1GGfLtRUXhgrF8c="}
            }]
          },
          "authorization": {
            "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
            "schemes": [{
              "scheme": "basic",
              "class": "solr.RuleBasedAuthorizationPlugin",
              "user-role": {"solr": "admin"}
            }],
            "permissions": [{"name": "security-edit", "role": "admin"},
                            {"name": "all", "role": "admin"}]
          }
        }
        """;
  }

  @Test
  public void testLoginAndSecurityScreen() throws Exception {
    // an unauthenticated visit is redirected to the login screen
    openPage("", By.id("login"));
    setText(By.id("username"), USER);
    setText(By.id("password"), PASS);
    click(By.xpath("//div[@id='login']//button[@type='submit']"));

    waitFor(By.id("nodes-table"));
    waitFor(By.id("menu-section-cluster"));

    // the security screen shows the configured plugins and users
    openPage("~security", By.id("securityPanel"));
    waitForPageContains("MultiAuthPlugin");
    waitForPageContains("MultiAuthRuleBasedAuthorizationPlugin");
    waitForPageContains(USER);
    // a lone basic scheme has no externally managed users to warn about
    assertFalse(
        driver.findElement(By.cssSelector("[ng-show='multiAuthWithOtherSchemes']")).isDisplayed());

    // add a user through the dialog. The dialog is driven via the controller scope:
    // native clicks/keystrokes into this absolutely-positioned dialog proved unreliable
    // in headless mode, and per-keystroke entry is already covered by the login form.
    String newUser = "uitestuser";
    String newUserPass = "Uitest!Pass99";
    waitFor(By.id("add-user"));
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add-user')).scope();"
                + " scope.showAddUserDialog(); scope.$apply();");
    waitFor(By.id("add_user"));
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add_user')).scope();"
                + " scope.upsertUser = {username: arguments[0], password: arguments[1],"
                + " password2: arguments[1]};"
                + " scope.doUpsertUser(); scope.$apply();",
            newUser,
            newUserPass);

    waitUntil("user " + newUser + " should exist", () -> userExists(newUser));
    // the users list refreshes to include the new user
    waitForPageContains(newUser);

    // add a role for the new user through the role dialog
    String newRole = "uitestrole";
    waitFor(By.id("add-role"));
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add-role')).scope();"
                + " scope.showAddRoleDialog();"
                + " scope.upsertRole = {name: arguments[0], selectedUsers: [arguments[1]]};"
                + " scope.doUpsertRole(); scope.$apply();",
            newRole,
            newUser);
    waitUntil(
        "user " + newUser + " should have role " + newRole,
        () -> authorizationApi().toString().contains(newRole));
    waitForPageContains(newRole);

    // grant a predefined permission to the role through the permission dialog
    String permission = "collection-admin-read";
    waitFor(By.id("add-permission"));
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add-permission')).scope();"
                + " scope.showAddPermDialog();"
                + " scope.selectedPredefinedPermission = arguments[0];"
                + " scope.upsertPerm.selectedRoles = [arguments[1]];"
                + " scope.doUpsertPermission(); scope.$apply();",
            permission,
            newRole);
    waitUntil(
        "permission " + permission + " should be granted to " + newRole,
        () -> permissionRole(permission).contains(newRole));
    waitForPageContains(permission);
    // a new permission is placed ahead of "all"
    assertEquals(List.of("security-edit", permission, "all"), permissionNames());
    Object permissionId = permissionValue(permission, "id");
    assertNotNull(permissionId);

    // moving it through the edit dialog keeps its id
    movePermission(permission, 1);
    waitUntil(
        permission + " should move to the top",
        () -> List.of(permission, "security-edit", "all").equals(permissionNames()));
    movePermission(permission, 3);
    waitUntil(
        permission + " should move to the end",
        () -> List.of("security-edit", "all", permission).equals(permissionNames()));
    assertEquals(permissionId, permissionValue(permission, "id"));

    // deleting it through the edit dialog
    waitForPermissionsTable(permissionNames());
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add-permission')).scope();"
                + " window.confirm = function () { return true; };"
                + " scope.editPerm(scope.permissionsTable.find(p => p.name === arguments[0]));"
                + " scope.confirmDeletePerm(); scope.$apply();",
            permission);
    waitUntil(
        permission + " should be deleted",
        () -> List.of("security-edit", "all").equals(permissionNames()));

    // a failed v2 security call shows in the security dialog, not the page banner
    ((JavascriptExecutor) driver)
        .executeScript(
            "var injector = angular.element(document.body).injector();"
                + " var handler = injector.get('ApiErrorHandler');"
                + " injector.get('AuthenticationV2').deleteUser('nosuchuser', {},"
                + " function (error, data, response) { if (error) handler.handle(response); });");
    assertTrue(waitForText(By.id("error-dialog-note")).contains("No such user [nosuchuser]"));
    assertTrue(driver.findElements(By.id("http-exception")).isEmpty());
  }

  /** Opens the named permission's edit dialog and saves it at the given 1-based position. */
  private void movePermission(String permission, int position) throws InterruptedException {
    waitForPermissionsTable(permissionNames());
    ((JavascriptExecutor) driver)
        .executeScript(
            "var scope = angular.element(document.getElementById('add-permission')).scope();"
                + " scope.editPerm(scope.permissionsTable.find(p => p.name === arguments[0]));"
                + " scope.upsertPerm.index = String(arguments[1]);"
                + " scope.doUpsertPermission(); scope.$apply();",
            permission,
            position);
  }

  /** Waits until the screen's permissions table lists these names, in order. */
  private void waitForPermissionsTable(List<Object> names) throws InterruptedException {
    waitUntil(
        "the permissions table should list " + names,
        () ->
            Boolean.TRUE.equals(
                ((JavascriptExecutor) driver)
                    .executeScript(
                        "var t = angular.element(document.getElementById('add-permission'))"
                            + ".scope().permissionsTable;"
                            + " return JSON.stringify(t.map(p => p.name))"
                            + " === JSON.stringify(arguments[0]);",
                        names)));
  }

  /** Returns the permission names in evaluation order. */
  @SuppressWarnings("unchecked")
  private List<Object> permissionNames() {
    Map<?, ?> authorization = (Map<?, ?>) authorizationApi().get("authorization");
    return ((List<Map<?, ?>>) authorization.get("permissions"))
        .stream().map(p -> (Object) p.get("name")).toList();
  }

  /** Returns a field of the named permission, or null when absent. */
  @SuppressWarnings("unchecked")
  private Object permissionValue(String permission, String field) {
    Map<?, ?> authorization = (Map<?, ?>) authorizationApi().get("authorization");
    for (Map<?, ?> perm : (List<Map<?, ?>>) authorization.get("permissions")) {
      if (permission.equals(perm.get("name"))) {
        return perm.get(field);
      }
    }
    return null;
  }

  /** Returns the authorization config as fetched with credentials. */
  private NamedList<Object> authorizationApi() {
    try {
      GenericSolrRequest req =
          new GenericSolrRequest(SolrRequest.METHOD.GET, "/admin/authorization", params());
      req.setBasicAuthCredentials(USER, PASS);
      return cluster.getJettySolrRunner(0).getSolrClient().request(req);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /** Returns the roles granted the named permission, as a string, or empty when absent. */
  @SuppressWarnings("unchecked")
  private String permissionRole(String permission) {
    Map<?, ?> authorization = (Map<?, ?>) authorizationApi().get("authorization");
    for (Map<?, ?> perm : (List<Map<?, ?>>) authorization.get("permissions")) {
      if (permission.equals(perm.get("name")) && perm.get("role") != null) {
        return perm.get("role").toString();
      }
    }
    return "";
  }

  /** Checks via the authentication API (with credentials) whether the user exists. */
  private boolean userExists(String user) {
    try {
      GenericSolrRequest req =
          new GenericSolrRequest(SolrRequest.METHOD.GET, "/admin/authentication", params());
      req.setBasicAuthCredentials(USER, PASS);
      NamedList<Object> response = cluster.getJettySolrRunner(0).getSolrClient().request(req);
      Map<?, ?> authentication = (Map<?, ?>) response.get("authentication");
      var basic = (Map<?, ?>) ((List<?>) authentication.get("schemes")).getFirst();
      Map<?, ?> credentials = (Map<?, ?>) basic.get("credentials");
      return credentials.containsKey(user);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
