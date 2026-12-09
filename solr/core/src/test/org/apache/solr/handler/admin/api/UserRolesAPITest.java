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

import static org.hamcrest.Matchers.containsInAnyOrder;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.ListUserRolesResponse;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.AuthorizationApi;
import org.apache.solr.util.SecurityJson;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests the v2 user role assignment API, {@link Roles}. */
public class UserRolesAPITest extends SolrTestCase {

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    Path solrHome = createTempDir();
    Files.writeString(
        solrHome.resolve("security.json"), SecurityJson.SIMPLE, StandardCharsets.UTF_8);
    solrTestRule.startSolr(solrHome);
  }

  private static <T extends SolrRequest<?>> T authed(T request) {
    request.setBasicAuthCredentials(SecurityJson.USER, SecurityJson.PASS);
    return request;
  }

  @Test
  public void testRolesLifecycle() throws Exception {
    var client = solrTestRule.getAdminClient();
    ListUserRolesResponse initialList =
        authed(new AuthorizationApi.ListUserRoles()).process(client);
    assertFalse(initialList.userRoles.containsKey("harry"));

    var setRoles = authed(new AuthorizationApi.SetUserRoles("harry"));
    setRoles.setRoles(List.of("dev"));
    setRoles.process(client);

    assertThat(
        authed(new AuthorizationApi.GetUserRoles("harry")).process(client).roles,
        containsInAnyOrder("dev"));
    ListUserRolesResponse afterSetList =
        authed(new AuthorizationApi.ListUserRoles()).process(client);
    assertThat(afterSetList.userRoles.get("harry"), containsInAnyOrder("dev"));
    assertThat(afterSetList.userRoles.get(SecurityJson.USER), containsInAnyOrder("admin"));

    authed(new AuthorizationApi.DeleteUserRoles("harry")).process(client);

    ListUserRolesResponse afterDeleteList =
        authed(new AuthorizationApi.ListUserRoles()).process(client);
    assertFalse(afterDeleteList.userRoles.containsKey("harry"));
  }

  @Test
  public void testUserWithoutRolesIsNotFound() throws Exception {
    var client = solrTestRule.getAdminClient();
    var get = authed(new AuthorizationApi.GetUserRoles("no-roles"));
    assertEquals(404, expectThrows(RemoteSolrException.class, () -> get.process(client)).code());
    var delete = authed(new AuthorizationApi.DeleteUserRoles("no-roles"));
    assertEquals(404, expectThrows(RemoteSolrException.class, () -> delete.process(client)).code());
  }

  @Test
  public void testSchemeRejectedWithoutMultiAuth() throws Exception {
    var client = solrTestRule.getAdminClient();
    var setRoles = authed(new AuthorizationApi.SetUserRoles("harry"));
    setRoles.setScheme("basic");
    setRoles.setRoles(List.of("dev"));
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> setRoles.process(client)).code());
    assertFalse(
        authed(new AuthorizationApi.ListUserRoles())
            .process(client)
            .userRoles
            .containsKey("harry"));
  }
}
