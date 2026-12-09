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
import static org.hamcrest.Matchers.hasItem;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.ListUsersResponse;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.AuthenticationApi;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.util.SecurityJson;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests the v2 Basic Authentication users API, {@link Users}. */
public class UsersAPITest extends SolrTestCase {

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

  private static List<String> listUsers() throws Exception {
    return authed(new AuthenticationApi.ListUsers()).process(solrTestRule.getAdminClient()).users;
  }

  @Test
  public void testUsersLifecycle() throws Exception {
    var client = solrTestRule.getAdminClient();
    assertThat(listUsers(), containsInAnyOrder(SecurityJson.USER));

    var createTom = authed(new AuthenticationApi.CreateOrUpdateUser("tom"));
    createTom.setPassword("TomIsCool");
    createTom.process(client);
    assertThat(listUsers(), containsInAnyOrder(SecurityJson.USER, "tom"));
    assertEquals("tom", authed(new AuthenticationApi.GetUser("tom")).process(client).username);

    final RemoteSolrException unauth =
        expectThrows(
            RemoteSolrException.class,
            () -> new AuthenticationApi.DeleteUser("tom").process(client));
    assertEquals(401, unauth.code());

    authed(new AuthenticationApi.DeleteUser("tom")).process(client);
    assertThat(listUsers(), containsInAnyOrder(SecurityJson.USER));

    final RemoteSolrException conflict =
        expectThrows(
            RemoteSolrException.class,
            () -> authed(new AuthenticationApi.DeleteUser(SecurityJson.USER)).process(client));
    assertEquals(409, conflict.code());
  }

  @Test
  public void testUnknownUserIsNotFound() throws Exception {
    var client = solrTestRule.getAdminClient();
    var get = authed(new AuthenticationApi.GetUser("does-not-exist"));
    assertEquals(404, expectThrows(RemoteSolrException.class, () -> get.process(client)).code());
    var delete = authed(new AuthenticationApi.DeleteUser("does-not-exist"));
    assertEquals(404, expectThrows(RemoteSolrException.class, () -> delete.process(client)).code());
  }

  @Test
  public void testSchemeRejectedWithoutMultiAuth() throws Exception {
    var client = solrTestRule.getAdminClient();
    var list = authed(new AuthenticationApi.ListUsers());
    list.setScheme("basic");
    assertEquals(400, expectThrows(RemoteSolrException.class, () -> list.process(client)).code());

    var create = authed(new AuthenticationApi.CreateOrUpdateUser("bob"));
    create.setScheme("basic");
    create.setPassword("BobIsCool");
    assertEquals(400, expectThrows(RemoteSolrException.class, () -> create.process(client)).code());
    assertFalse(listUsers().contains("bob"));
  }

  @Test
  public void testConcurrentUserEdits() throws Exception {
    int numEdits = 20;
    CyclicBarrier barrier = new CyclicBarrier(numEdits);
    ExecutorService executor =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            numEdits, new SolrNamedThreadFactory("securityEdit"));
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < numEdits; i++) {
        var create = authed(new AuthenticationApi.CreateOrUpdateUser("user" + i));
        create.setPassword("pass" + i);
        futures.add(
            executor.submit(
                () -> {
                  barrier.await(30, TimeUnit.SECONDS);
                  return create.process(solrTestRule.getAdminClient());
                }));
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
    }

    ListUsersResponse users =
        authed(new AuthenticationApi.ListUsers()).process(solrTestRule.getAdminClient());
    for (int i = 0; i < numEdits; i++) {
      assertThat(users.users, hasItem("user" + i));
      authed(new AuthenticationApi.DeleteUser("user" + i)).process(solrTestRule.getAdminClient());
    }
  }
}
