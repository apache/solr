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
              "formatVersion",
              MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION,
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

  private static AuthenticationApi.ListUsers listUsers(String scheme) {
    var request = asAdmin(new AuthenticationApi.ListUsers());
    request.setScheme(scheme);
    return request;
  }

  private static AuthorizationApi.ListUserRoles listUserRoles(String scheme) {
    var request = asAdmin(new AuthorizationApi.ListUserRoles());
    request.setScheme(scheme);
    return request;
  }

  private static List<String> users(String scheme) throws Exception {
    return listUsers(scheme).process(cluster.getSolrClient()).users.stream().sorted().toList();
  }

  private static Map<String, List<String>> userRoles(String scheme) throws Exception {
    return listUserRoles(scheme).process(cluster.getSolrClient()).userRoles;
  }

  private static void assertStatus(int code, SolrRequest<?> request) {
    assertEquals(
        code,
        expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()))
            .code());
  }

  @Test
  public void testUsersAreIsolatedPerScheme() throws Exception {
    var client = cluster.getSolrClient();
    assertEquals(List.of(ADMIN_USER), users("basic"));
    assertEquals(List.of(SEED_USER), users("other"));

    var create = asAdmin(new AuthenticationApi.CreateOrUpdateUser("newuser"));
    create.setScheme("other");
    create.setPassword("NewUserPass123");
    create.process(client);
    assertEquals(List.of("newuser", SEED_USER), users("other"));
    assertEquals(List.of(ADMIN_USER), users("basic"));

    var get = asAdmin(new AuthenticationApi.GetUser("newuser"));
    get.setScheme("basic");
    assertStatus(404, get);

    var delete = asAdmin(new AuthenticationApi.DeleteUser("newuser"));
    delete.setScheme("other");
    delete.process(client);
    assertEquals(List.of(SEED_USER), users("other"));
  }

  @Test
  public void testRolesAreIsolatedPerScheme() throws Exception {
    var client = cluster.getSolrClient();

    var setRoles = asAdmin(new AuthorizationApi.SetUserRoles(SEED_USER));
    setRoles.setScheme("other");
    setRoles.setRoles(List.of("dev"));
    setRoles.process(client);

    var getOther = asAdmin(new AuthorizationApi.GetUserRoles(SEED_USER));
    getOther.setScheme("other");
    assertEquals(List.of("dev"), getOther.process(client).roles);
    var getBasic = asAdmin(new AuthorizationApi.GetUserRoles(SEED_USER));
    getBasic.setScheme("basic");
    assertStatus(404, getBasic);

    assertEquals(List.of("dev"), userRoles("other").get(SEED_USER));
    assertFalse(userRoles("basic").containsKey(SEED_USER));

    var delete = asAdmin(new AuthorizationApi.DeleteUserRoles(SEED_USER));
    delete.setScheme("other");
    delete.process(client);
    assertFalse(userRoles("other").containsKey(SEED_USER));
  }

  @Test
  public void testUnknownSchemeIsNotFound() throws Exception {
    assertStatus(404, listUsers("nope"));
    var setRoles = asAdmin(new AuthorizationApi.SetUserRoles(SEED_USER));
    setRoles.setScheme("nope");
    setRoles.setRoles(List.of("admin"));
    assertStatus(404, setRoles);
  }

  @Test
  public void testMissingSchemeIsBadRequest() throws Exception {
    assertStatus(400, listUsers(null));
    assertStatus(400, listUserRoles(null));
  }
}
