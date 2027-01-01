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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.eclipse.jetty.client.ContentResponse;
import org.eclipse.jetty.http.HttpHeader;
import org.junit.BeforeClass;
import org.junit.Test;

/** Exercises authorization and HTTP caching for existing core-level Jersey resources. */
public class JaxRsCoreAuthorizationTest extends SolrCloudTestCase {
  private static final String PASSWORD = "pwd";

  public static class AuditRecorder extends AuditLoggerPlugin {
    static final ConcurrentLinkedQueue<AuditEvent> EVENTS = new ConcurrentLinkedQueue<>();

    @Override
    public void audit(AuditEvent event) {
      EVENTS.add(event);
    }
  }

  @BeforeClass
  public static void setupCluster() throws Exception {
    Path normal = cacheConfig(false);
    Path never304 = cacheConfig(true);
    Path positive = createTempDir("jersey-public-cache");
    PathUtils.copyDirectory(configset("cache-control"), positive);
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    Map<String, Object> security =
        Map.of(
            "auditlogging", Map.of("class", AuditRecorder.class.getName(), "async", false),
            "authentication",
                Map.of(
                    "class",
                    "solr.BasicAuthPlugin",
                    "blockUnknown",
                    true,
                    "credentials",
                    Map.of("admin", hash, "monitor", hash, "reader", hash)),
            "authorization",
                Map.of(
                    "class",
                    "solr.RuleBasedAuthorizationPlugin",
                    "permissions",
                    List.of(
                        Map.of(
                            "name",
                            "locked-overlay",
                            "collection",
                            "locked",
                            "path",
                            "/config/overlay",
                            "role",
                            "admin"),
                        Map.of("name", "config-read", "role", "monitor"),
                        Map.of("name", "all", "role", "admin")),
                    "user-role",
                    Map.of(
                        "admin",
                        List.of("admin", "monitor"),
                        "monitor",
                        "monitor",
                        "reader",
                        "reader")));
    configureCluster(1)
        .addConfig("cache", normal)
        .addConfig("never304", never304)
        .addConfig("positive", positive)
        .withSecurityJson(Utils.toJSONString(security))
        .configure();
    createCollection("allowed", "cache");
    createCollection("locked", "cache");
    createCollection("never", "never304");
    createCollection("publiccache", "positive");
  }

  private static Path cacheConfig(boolean never304) throws Exception {
    Path dir = createTempDir("jersey-cache");
    PathUtils.copyDirectory(configset("cache-control"), dir);
    Path config = dir.resolve("solrconfig.xml");
    String xml =
        Files.readString(config, StandardCharsets.UTF_8).replace("max-age=30, public", "no-store");
    if (never304) xml = xml.replace("<httpCaching>", "<httpCaching never304=\"true\">");
    Files.writeString(config, xml, StandardCharsets.UTF_8);
    return dir;
  }

  private static void createCollection(String name, String config) throws Exception {
    var create = CollectionAdminRequest.createCollection(name, config, 1, 1);
    create.setBasicAuthCredentials("admin", PASSWORD);
    create.process(cluster.getSolrClient());
    cluster.waitForActiveCollection(name, 1, 1);
  }

  private ContentResponse request(
      String path, String user, String method, HttpHeader condition, String value)
      throws Exception {
    return request(path, user, method, condition, value, null, null);
  }

  private ContentResponse request(
      String path,
      String user,
      String method,
      HttpHeader condition,
      String value,
      HttpHeader secondCondition,
      String secondValue)
      throws Exception {
    String credentials =
        Base64.getEncoder()
            .encodeToString((user + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
    String url = cluster.getJettySolrRunner(0).getBaseUrl().toURI().resolve(path).toString();
    var req =
        cluster
            .getJettySolrRunner(0)
            .getSolrClient()
            .getHttpClient()
            .newRequest(url)
            .method(method);
    req.headers(
        headers -> {
          headers.put(HttpHeader.AUTHORIZATION, "Basic " + credentials);
          if (condition != null) headers.put(condition, value);
          if (secondCondition != null) headers.put(secondCondition, secondValue);
        });
    return req.send();
  }

  @Test
  public void testDeniedRequestAuditAndCache() throws Exception {
    List<String> cacheControls = new ArrayList<>();
    List<AuditEvent> deniedEvents = new ArrayList<>();
    for (String collection : List.of("publiccache", "allowed")) {
      AuditRecorder.EVENTS.clear();
      ContentResponse response =
          request(
              "/api/collections/" + collection + "/config/overlay", "reader", "GET", null, null);
      String cacheControl = response.getHeaders().get(HttpHeader.CACHE_CONTROL);
      List<AuditEvent> events =
          AuditRecorder.EVENTS.stream()
              .filter(event -> "reader".equals(event.getUsername()))
              .toList();
      cacheControls.add(cacheControl);
      deniedEvents.addAll(events);
      System.out.printf(
          Locale.ROOT,
          "DENIAL_CONTROL %s status=%d cache=%s events=%s%n",
          collection,
          response.getStatus(),
          cacheControl,
          events.stream().map(e -> e.getEventType() + ":" + e.getStatus()).toList());
      assertEquals(403, response.getStatus());
      assertTrue(
          events.stream()
              .anyMatch(
                  event ->
                      event.getEventType() == AuditEvent.EventType.UNAUTHORIZED
                          && event.getStatus() == 403));
    }
    assertTrue(
        "Denied responses must carry no-store cache headers: " + cacheControls,
        cacheControls.stream().allMatch("no-cache, no-store"::equals));
    assertFalse(
        "Denied requests must not be audited as completed: " + deniedEvents,
        deniedEvents.stream()
            .anyMatch(event -> event.getEventType() == AuditEvent.EventType.COMPLETED));
  }

  @Test
  public void testExistingOverlayPermissionAndCollectionRestriction() throws Exception {
    String core = getCollectionState("allowed").getSlice("shard1").getLeader().getCoreName();
    for (String prefix :
        List.of("/api/collections/allowed", "/api/c/allowed", "/api/cores/" + core)) {
      assertEquals(
          200, request(prefix + "/config/overlay", "monitor", "GET", null, null).getStatus());
      assertEquals(
          403, request(prefix + "/config/overlay", "reader", "GET", null, null).getStatus());
    }
    assertEquals(
        403,
        request("/api/collections/locked/config/overlay", "monitor", "GET", null, null)
            .getStatus());
    assertEquals(
        200,
        request("/api/collections/locked/config/overlay", "admin", "GET", null, null).getStatus());
  }

  @Test
  public void testPublicCacheOverlayPreconditions() throws Exception {
    String path = "/api/collections/publiccache/config/overlay";
    for (String method : List.of("GET", "HEAD")) {
      assertEquals(304, request(path, "admin", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      assertEquals(412, request(path, "admin", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
    }
  }

  @Test
  public void testOverlayPreconditionsWithExplicitWriter() throws Exception {
    String path = "/api/collections/allowed/config/overlay?wt=json";
    for (String method : List.of("GET", "HEAD")) {
      assertEquals(304, request(path, "admin", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      assertEquals(412, request(path, "admin", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
    }
  }

  @Test
  public void testPublicCacheOverlayPreconditionsWithExplicitWriter() throws Exception {
    String path = "/api/collections/publiccache/config/overlay?wt=json&authProbe=yes";
    for (String method : List.of("GET", "HEAD")) {
      assertEquals(304, request(path, "admin", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      assertEquals(412, request(path, "admin", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
    }
  }

  @Test
  public void testFullConfigPreconditions() throws Exception {
    for (String collection : List.of("publiccache", "allowed", "never")) {
      String path = "/api/collections/" + collection + "/config";
      for (String method : List.of("GET", "HEAD")) {
        assertEquals(200, request(path, "monitor", method, null, null).getStatus());
        assertEquals(
            "never".equals(collection) ? 200 : 304,
            request(path, "monitor", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
        assertEquals(
            412, request(path, "monitor", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
        assertEquals(
            403, request(path, "reader", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      }
    }
  }

  @Test
  public void testZnodeVersionPreconditions() throws Exception {
    for (String collection : List.of("publiccache", "never")) {
      String path = "/api/collections/" + collection + "/config/znodeVersion";
      for (String method : List.of("GET", "HEAD")) {
        ContentResponse plain = request(path, "monitor", method, null, null);
        assertEquals(200, plain.getStatus());
        assertNull(plain.getHeaders().get(HttpHeader.ETAG));
        assertNull(plain.getHeaders().get(HttpHeader.LAST_MODIFIED));
        if ("HEAD".equals(method)) {
          assertEquals(0, plain.getContent().length);
        } else {
          Object body = Utils.fromJSON(plain.getContent());
          assertTrue(Utils.getObjectByPath(body, true, "znodeVersion/overlay") instanceof Number);
          assertTrue(Utils.getObjectByPath(body, true, "znodeVersion/params") instanceof Number);
        }

        ContentResponse conditional =
            request(path, "monitor", method, HttpHeader.IF_NONE_MATCH, "*");
        assertEquals("never".equals(collection) ? 200 : 304, conditional.getStatus());
        if (conditional.getStatus() == 304 || "HEAD".equals(method)) {
          assertEquals(0, conditional.getContent().length);
        }
        assertEquals(
            412, request(path, "monitor", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
        assertEquals(200, request(path, "monitor", method, HttpHeader.IF_MATCH, "*").getStatus());
        assertEquals(
            403, request(path, "reader", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      }
    }
  }

  @Test
  public void testZnodeVersionExplicitRefresh() throws Exception {
    // Use different cores so the two asynchronous refreshes do not compete for the reload lock.
    assertVersionRefresh("allowed", "GET", "overlay", HttpHeader.IF_NONE_MATCH, "*");
    assertVersionRefresh("publiccache", "HEAD", "params", HttpHeader.IF_MATCH, "\"old\"");
  }

  private void assertVersionRefresh(
      String collection, String method, String param, HttpHeader condition, String value)
      throws Exception {
    String path = "/api/collections/" + collection + "/config/znodeVersion?" + param + "=";
    int invalid = request(path + "bad", "monitor", method, null, null).getStatus();
    assertTrue(invalid >= 400 && invalid < 500);
    assertEquals(invalid, request(path + "bad", "monitor", method, condition, value).getStatus());

    var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    try (var core = cluster.getCoreContainer().getCore(replica.getCoreName())) {
      CountDownLatch refreshed = new CountDownLatch(1);
      Runnable listener = refreshed::countDown;
      core.addConfListener(listener);
      try {
        String stale = path + Integer.MAX_VALUE;
        assertEquals(200, request(stale, "monitor", method, condition, value).getStatus());
        assertTrue("No refresh for " + param, refreshed.await(DEFAULT_TIMEOUT, TimeUnit.SECONDS));
      } finally {
        core.removeConfListener(listener);
      }
    }
  }

  @Test
  public void testConditionalHeadersUnderConfiguredLocale() throws Exception {
    for (String suffix : List.of("/config", "/config/overlay", "/config/znodeVersion")) {
      String path = "/api/collections/allowed" + suffix + "?wt=json&authProbe=yes";
      for (String method : List.of("GET", "HEAD")) {
        assertEquals(
            304, request(path, "admin", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
        assertEquals(
            412, request(path, "admin", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
        assertEquals(
            403, request(path, "reader", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
      }
    }
  }

  @Test
  public void testCacheHeadersAndConditionalAuthorization() throws Exception {
    for (String collection : List.of("allowed", "never")) {
      String path = "/api/collections/" + collection + "/config/overlay";
      for (String method : List.of("GET", "HEAD")) {
        ContentResponse response = request(path, "monitor", method, null, null);
        assertEquals(200, response.getStatus());
        assertEquals("no-store", response.getHeaders().get(HttpHeader.CACHE_CONTROL));
        assertNull(response.getHeaders().get(HttpHeader.ETAG));
        assertNull(response.getHeaders().get(HttpHeader.LAST_MODIFIED));
        AuditRecorder.EVENTS.clear();
        ContentResponse conditional =
            request(path, "monitor", method, HttpHeader.IF_NONE_MATCH, "*");
        int expectedConditionalStatus = "never".equals(collection) ? 200 : 304;
        assertEquals(expectedConditionalStatus, conditional.getStatus());
        if (expectedConditionalStatus == 304 || "HEAD".equals(method)) {
          assertEquals(0, conditional.getContent().length);
        } else {
          assertTrue(conditional.getContent().length > 0);
        }
        assertEquals("no-store", conditional.getHeaders().get(HttpHeader.CACHE_CONTROL));
        assertTrue(
            AuditRecorder.EVENTS.stream()
                .anyMatch(
                    event ->
                        "monitor".equals(event.getUsername())
                            && event.getEventType() == AuditEvent.EventType.COMPLETED
                            && event.getStatus() == expectedConditionalStatus));
        assertFalse(
            AuditRecorder.EVENTS.stream()
                .anyMatch(
                    event ->
                        "monitor".equals(event.getUsername())
                            && event.getEventType() == AuditEvent.EventType.ERROR));
        assertEquals(
            403, request(path, "reader", method, HttpHeader.IF_NONE_MATCH, "*").getStatus());
        assertEquals(
            403, request(path, "reader", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
        assertEquals(
            412, request(path, "admin", method, HttpHeader.IF_MATCH, "\"old\"").getStatus());
        assertEquals(200, request(path, "admin", method, HttpHeader.IF_MATCH, "*").getStatus());
        assertEquals(
            expectedConditionalStatus,
            request(path, "admin", method, HttpHeader.IF_MATCH, "*", HttpHeader.IF_NONE_MATCH, "*")
                .getStatus());
        assertEquals(
            412,
            request(
                    path,
                    "admin",
                    method,
                    HttpHeader.IF_MATCH,
                    "\"old\"",
                    HttpHeader.IF_NONE_MATCH,
                    "*")
                .getStatus());
        assertEquals(
            200, request(path, "admin", method, HttpHeader.IF_NONE_MATCH, "\"old\"").getStatus());
      }
      assertEquals(
          200,
          request(
                  path,
                  "monitor",
                  "GET",
                  HttpHeader.IF_MODIFIED_SINCE,
                  "Wed, 01 Jan 2098 00:00:00 GMT")
              .getStatus());
      assertEquals(
          200,
          request(
                  path,
                  "monitor",
                  "GET",
                  HttpHeader.IF_UNMODIFIED_SINCE,
                  "Wed, 01 Jan 1970 00:00:00 GMT")
              .getStatus());
      assertEquals(
          403,
          request(
                  path,
                  "reader",
                  "GET",
                  HttpHeader.IF_MODIFIED_SINCE,
                  "Wed, 01 Jan 2098 00:00:00 GMT")
              .getStatus());
    }
    assertEquals(
        404,
        request(
                "/api/collections/allowed/not-an-api",
                "reader",
                "GET",
                HttpHeader.IF_NONE_MATCH,
                "*")
            .getStatus());
    assertEquals(
        404,
        request(
                "/api/collections/allowed/not-an-api",
                "admin",
                "GET",
                HttpHeader.IF_NONE_MATCH,
                "*")
            .getStatus());
    assertEquals(
        304,
        request("/solr/allowed/select?q=*:*", "admin", "GET", HttpHeader.IF_NONE_MATCH, "*")
            .getStatus());
    assertEquals(
        403,
        request("/solr/allowed/select?q=*:*", "reader", "GET", HttpHeader.IF_NONE_MATCH, "*")
            .getStatus());
  }
}
