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

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.eclipse.jetty.client.ContentResponse;
import org.eclipse.jetty.http.HttpHeader;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/** Checks the request contexts exposed to a custom authorization plugin. */
public class JaxRsAuthorizationContextTest extends SolrCloudTestCase {
  private static final String PASSWORD = "pwd";
  private static final List<Check> CHECKS = new CopyOnWriteArrayList<>();
  private static volatile int denyCheck;

  private record Check(
      String path,
      String method,
      String user,
      List<String> collections,
      String parameter,
      PermissionNameProvider.Name permission) {}

  /** Records only explicitly marked test requests, leaving cluster maintenance alone. */
  public static class RecordingAuthorizationPlugin implements AuthorizationPlugin {
    @Override
    public AuthorizationResponse authorize(AuthorizationContext context) {
      if (context.getParams() != null && "yes".equals(context.getParams().get("authProbe"))) {
        Object handler = context.getHandler();
        PermissionNameProvider.Name name =
            handler instanceof PermissionNameProvider provider
                ? provider.getPermissionName(context)
                : null;
        CHECKS.add(
            new Check(
                context.getResource(),
                context.getHttpMethod(),
                context.getUserPrincipal() == null ? null : context.getUserPrincipal().getName(),
                context.getCollectionRequests().stream().map(c -> c.collectionName).toList(),
                context.getParams().get("authProbe"),
                name));
        if (CHECKS.size() == denyCheck) return new AuthorizationResponse(403);
      }
      return new AuthorizationResponse(200);
    }

    @Override
    public void init(Map<String, Object> info) {}

    @Override
    public void close() {}
  }

  @BeforeClass
  public static void setupCluster() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    Map<String, Object> security =
        Map.of(
            "authentication",
                Map.of(
                    "class",
                    "solr.BasicAuthPlugin",
                    "blockUnknown",
                    true,
                    "credentials",
                    Map.of("alice", hash)),
            "authorization", Map.of("class", RecordingAuthorizationPlugin.class.getName()));
    configureCluster(1)
        .addConfig("conf", configset("cloud-minimal"))
        .withSecurityJson(Utils.toJSONString(security))
        .configure();
    var create = CollectionAdminRequest.createCollection("recorded", "conf", 1, 1);
    create.setBasicAuthCredentials("alice", PASSWORD);
    create.process(cluster.getSolrClient());
    cluster.waitForActiveCollection("recorded", 1, 1);
  }

  @After
  public void resetRecorder() {
    denyCheck = 0;
    CHECKS.clear();
  }

  private ContentResponse get(String path) throws Exception {
    String credentials =
        Base64.getEncoder().encodeToString(("alice:" + PASSWORD).getBytes(StandardCharsets.UTF_8));
    String url =
        cluster
            .getJettySolrRunner(0)
            .getBaseUrl()
            .toURI()
            .resolve(path + "?authProbe=yes")
            .toString();
    return cluster
        .getJettySolrRunner(0)
        .getSolrClient()
        .getHttpClient()
        .newRequest(url)
        .headers(headers -> headers.put(HttpHeader.AUTHORIZATION, "Basic " + credentials))
        .send();
  }

  private void assertChecks(
      String normalized, String suffix, PermissionNameProvider.Name permission) {
    assertEquals(2, CHECKS.size());
    assertEquals(normalized, CHECKS.get(0).path());
    assertTrue(CHECKS.get(1).path(), CHECKS.get(1).path().endsWith(suffix));
    for (Check check : CHECKS) {
      assertEquals("GET", check.method());
      assertEquals("alice", check.user());
      assertEquals(List.of("recorded"), check.collections());
      assertEquals("yes", check.parameter());
      assertEquals(permission, check.permission());
    }
  }

  @Test
  public void testTwoContextsAndEitherDenial() throws Exception {
    String suffix = "/collections/recorded/config/overlay";
    assertEquals(200, get("/api" + suffix).getStatus());
    assertChecks("/config/overlay", suffix, PermissionNameProvider.Name.CONFIG_READ_PERM);
    CHECKS.clear();
    denyCheck = 1;
    assertEquals(403, get("/api" + suffix).getStatus());
    assertEquals(1, CHECKS.size());
    CHECKS.clear();
    denyCheck = 2;
    assertEquals(403, get("/api" + suffix).getStatus());
    assertChecks("/config/overlay", suffix, PermissionNameProvider.Name.CONFIG_READ_PERM);
  }

  @Test
  public void testCoreToContainerFallback() throws Exception {
    String suffix = "/collections/recorded/snapshots";
    assertEquals(200, get("/api" + suffix).getStatus());
    assertChecks("/snapshots", suffix, PermissionNameProvider.Name.COLL_READ_PERM);
  }

  @Test
  public void testCollectionAliasAndCorePath() throws Exception {
    String core = getCollectionState("recorded").getSlice("shard1").getLeader().getCoreName();
    for (String prefix : List.of("/c/recorded", "/cores/" + core)) {
      CHECKS.clear();
      String suffix = prefix + "/config/overlay";
      assertEquals(200, get("/api" + suffix).getStatus());
      assertChecks("/config/overlay", suffix, PermissionNameProvider.Name.CONFIG_READ_PERM);
    }
  }
}
