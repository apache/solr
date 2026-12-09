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

import static org.apache.solr.security.Sha256AuthenticationProvider.getSaltedHashedValue;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.api.model.GetUserRolesResponse;
import org.apache.solr.client.api.model.ListUserRolesResponse;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.AuthenticationApi;
import org.apache.solr.client.solrj.request.AuthorizationApi;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.apache.solr.security.MultiAuthPlugin;
import org.apache.solr.security.MultiAuthRuleBasedAuthorizationPlugin;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Tests that user and role changes stay isolated between authentication schemes. */
public class MultiAuthUsersAndRolesApiCloudTest extends SolrCloudTestCase {

  private static final String ADMIN_USER = "solr";
  private static final String ADMIN_PASS = "SolrRocks";
  private static final String SEED_USER = "seed";
  private static final String SEED_PASS = "SeedPass123";

  private static final String SECURITY_JSON =
      Utils.toJSONString(
          Map.of(
              "authentication",
              Map.of(
                  "class",
                  MultiAuthPlugin.class.getName(),
                  "schemes",
                  List.of(
                      Map.of(
                          "scheme",
                          "basic",
                          "class",
                          "solr.BasicAuthPlugin",
                          "blockUnknown",
                          true,
                          "credentials",
                          Map.of(ADMIN_USER, getSaltedHashedValue(ADMIN_PASS))),
                      Map.of(
                          "scheme",
                          "other",
                          "class",
                          "solr.BasicAuthPlugin",
                          "blockUnknown",
                          true,
                          "credentials",
                          Map.of(SEED_USER, getSaltedHashedValue(SEED_PASS))))),
              "authorization",
              Map.of(
                  "class",
                  MultiAuthRuleBasedAuthorizationPlugin.class.getName(),
                  "schemes",
                  List.of(
                      Map.of(
                          "scheme",
                          "basic",
                          "class",
                          "solr.RuleBasedAuthorizationPlugin",
                          "user-role",
                          Map.of(ADMIN_USER, List.of("admin"))),
                      Map.of(
                          "scheme",
                          "other",
                          "class",
                          "solr.RuleBasedAuthorizationPlugin",
                          "user-role",
                          Map.of())),
                  "permissions",
                  List.of(Map.of("name", "all", "role", "admin")))));

  @Before
  public void setupCluster() throws Exception {
    configureCluster(1)
        .addConfig("conf", configset("cloud-minimal"))
        .withSecurityJson(SECURITY_JSON)
        .configure();
  }

  @After
  public void tearDownCluster() throws Exception {
    cluster.shutdown();
  }

  private static <T extends SolrRequest<?>> T asAdmin(T request) {
    request.setBasicAuthCredentials(ADMIN_USER, ADMIN_PASS);
    return request;
  }

  private static List<String> listUsers(String scheme) throws Exception {
    var list = asAdmin(new AuthenticationApi.ListUsers());
    list.setScheme(scheme);
    return sorted(list.process(cluster.getSolrClient()).users);
  }

  private static ListUserRolesResponse listUserRoles(String scheme) throws Exception {
    var list = asAdmin(new AuthorizationApi.ListUserRoles());
    list.setScheme(scheme);
    return list.process(cluster.getSolrClient());
  }

  private static AuthorizationApi.GetUserRoles getUserRoles(String scheme, String username) {
    var get = asAdmin(new AuthorizationApi.GetUserRoles(username));
    get.setScheme(scheme);
    return get;
  }

  @Test
  public void testUsersAreIsolatedPerScheme() throws Exception {
    var client = cluster.getSolrClient();
    assertEquals(List.of(ADMIN_USER), listUsers("basic"));
    assertEquals(List.of(SEED_USER), listUsers("other"));

    var create = asAdmin(new AuthenticationApi.CreateOrUpdateUser("newuser"));
    create.setScheme("other");
    create.setPassword("NewUserPass123");
    create.process(client);
    assertEquals(List.of("newuser", SEED_USER), listUsers("other"));
    assertEquals(List.of(ADMIN_USER), listUsers("basic"));

    var get = asAdmin(new AuthenticationApi.GetUser("newuser"));
    get.setScheme("basic");
    assertEquals(404, expectThrows(RemoteSolrException.class, () -> get.process(client)).code());

    var delete = asAdmin(new AuthenticationApi.DeleteUser("newuser"));
    delete.setScheme("other");
    delete.process(client);
    assertEquals(List.of(SEED_USER), listUsers("other"));
  }

  @Test
  public void testRolesAreIsolatedPerScheme() throws Exception {
    var client = cluster.getSolrClient();

    var setRoles = asAdmin(new AuthorizationApi.SetUserRoles(SEED_USER));
    setRoles.setScheme("other");
    setRoles.setRoles(List.of("dev"));
    setRoles.process(client);

    GetUserRolesResponse otherRoles = getUserRoles("other", SEED_USER).process(client);
    assertEquals(List.of("dev"), otherRoles.roles);
    var basicRoles = getUserRoles("basic", SEED_USER);
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> basicRoles.process(client)).code());

    assertEquals(List.of("dev"), listUserRoles("other").userRoles.get(SEED_USER));
    assertFalse(listUserRoles("basic").userRoles.containsKey(SEED_USER));

    var delete = asAdmin(new AuthorizationApi.DeleteUserRoles(SEED_USER));
    delete.setScheme("other");
    delete.process(client);
    assertFalse(listUserRoles("other").userRoles.containsKey(SEED_USER));
  }

  private static List<String> sorted(List<String> values) {
    return values.stream().sorted().toList();
  }

  @Test
  public void testUnknownSchemeIsNotFound() throws Exception {
    var client = cluster.getSolrClient();
    var listUsers = asAdmin(new AuthenticationApi.ListUsers());
    listUsers.setScheme("nope");
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> listUsers.process(client)).code());

    var setRoles = asAdmin(new AuthorizationApi.SetUserRoles(SEED_USER));
    setRoles.setScheme("nope");
    setRoles.setRoles(List.of("admin"));
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> setRoles.process(client)).code());
  }

  @Test
  public void testMissingSchemeIsBadRequest() throws Exception {
    var client = cluster.getSolrClient();
    var listUsers = asAdmin(new AuthenticationApi.ListUsers());
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> listUsers.process(client)).code());
    var listRoles = asAdmin(new AuthorizationApi.ListUserRoles());
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> listRoles.process(client)).code());
  }
}
