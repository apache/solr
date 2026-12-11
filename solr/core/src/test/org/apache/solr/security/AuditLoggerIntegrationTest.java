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

import static org.apache.solr.client.solrj.request.CollectionAdminRequest.Create;
import static org.apache.solr.client.solrj.request.CollectionAdminRequest.getClusterStatus;
import static org.apache.solr.client.solrj.request.CollectionAdminRequest.getOverseerStatus;
import static org.apache.solr.security.AuditEvent.EventType.COMPLETED;
import static org.apache.solr.security.AuditEvent.EventType.ERROR;
import static org.apache.solr.security.AuditEvent.EventType.REJECTED;
import static org.apache.solr.security.AuditEvent.EventType.UNAUTHORIZED;
import static org.apache.solr.security.AuditEvent.RequestType.ADMIN;
import static org.apache.solr.security.AuditEvent.RequestType.SEARCH;
import static org.apache.solr.security.Sha256AuthenticationProvider.getSaltedHashedValue;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.HistogramSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.MiniSolrCloudCluster;
import org.apache.solr.cloud.SolrCloudAuthTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.metrics.otel.FilterablePrometheusMetricReader;
import org.apache.solr.security.AuditEvent.EventType;
import org.apache.solr.security.AuditEvent.RequestType;
import org.apache.solr.security.AuditLoggerPlugin.JSONAuditEventFormatter;
import org.apache.solr.util.SolrMetricTestUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Validate that audit logging works in a live cluster */
@SolrTestCaseJ4.SuppressSSL
public class AuditLoggerIntegrationTest extends SolrCloudAuthTestCase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  protected static final JSONAuditEventFormatter formatter = new JSONAuditEventFormatter();

  protected static final int NUM_SERVERS = 1;
  // Use a harness per thread to be able to beast this test
  private ThreadLocal<AuditTestHarness> testHarness = new ThreadLocal<>();

  private FilterablePrometheusMetricReader metricsReader;

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    testHarness.set(new AuditTestHarness());
  }

  @Override
  @After
  public void tearDown() throws Exception {
    if (null != testHarness.get()) {
      testHarness.get().close();
    }
    super.tearDown();
    CallbackAuditLoggerPlugin.BLOCKING_SEMAPHORES.clear();
  }

  @Test
  public void testSynchronous() throws Exception {
    setupCluster(false, null, false);
    runThreeTestAdminCommands();
    assertThreeTestAdminEvents();
    assertAuditMetricsMinimums(3, 0);
    Labels labels = getDefaultAuditLoggerMetricsLabelsBuilder().build();

    assertGaugeMetricValue("solr_auditlogger_async_enabled", labels, 0);

    var snapshot =
        SolrMetricTestUtils.getHistogramDatapoint(
            metricsReader, "solr_auditlogger_request_times_nanoseconds", labels);
    assertNotNull(snapshot);
    assertTrue("Expected at least 3 measurements", snapshot.getCount() >= 3);
  }

  @Test
  public void testAsync() throws Exception {
    setupCluster(true, null, false);
    runThreeTestAdminCommands();
    assertThreeTestAdminEvents();
    assertAuditMetricsMinimums(3, 0);
    Labels labels = getDefaultAuditLoggerMetricsLabelsBuilder().build();

    assertGaugeMetricValue("solr_auditlogger_async_enabled", labels, 1);

    // Verify queue capacity matches default size
    Labels capacityLabels =
        getDefaultAuditLoggerMetricsLabelsBuilder().label("type", "capacity").build();
    assertGaugeMetricValue("solr_auditlogger_queue", capacityLabels, 4096);

    // Verify queue is empty after processing events
    Labels sizeLabels = getDefaultAuditLoggerMetricsLabelsBuilder().label("type", "size").build();
    assertGaugeMetricValue("solr_auditlogger_queue", sizeLabels, 0);

    var snapshot =
        SolrMetricTestUtils.getHistogramDatapoint(
            metricsReader, "solr_auditlogger_request_times_nanoseconds", labels);
    assertNotNull(snapshot);
    assertTrue("Expected at least 3 measurements", snapshot.getCount() >= 3);
    assertTrue("Expected a positive sum for request times", snapshot.getSum() >= 0);
  }

  @Test
  public void testQueuedTimeMetric() throws Exception {
    final Semaphore gate = new Semaphore(0);
    CallbackAuditLoggerPlugin.BLOCKING_SEMAPHORES.put("testQueuedTimeMetric_semaphore", gate);
    setupCluster(true, "testQueuedTimeMetric_semaphore", false);

    // NOTE: gate is empty, we don't allow any of the events to be logged yet
    runThreeTestAdminCommands();

    // Don't assume anything about the system clock,
    // Thread.sleep is not a guaranteed minimum for a predictable elapsed time...
    final long start = System.nanoTime();
    Thread.sleep(100);
    final long end = System.nanoTime();
    gate.release(3);

    assertThreeTestAdminEvents();
    assertAuditMetricsMinimums(3, 0);

    Labels labels = getDefaultAuditLoggerMetricsLabelsBuilder().build();
    HistogramSnapshot.HistogramDataPointSnapshot snapshot =
        SolrMetricTestUtils.getHistogramDatapoint(
            metricsReader, "solr_auditlogger_queued_time_nanoseconds", labels);
    assertNotNull(snapshot);
    assertTrue("Expected at least 3 measurements", snapshot.getCount() >= 3);

    // Calculate mean from sum and count
    double mean = snapshot.getSum() / snapshot.getCount();
    double minExpectedTimeNanos = (end - start) / 3.0;
    assertTrue(
        "Expecting mean time on queue > " + minExpectedTimeNanos + " ns, got " + mean + " ns",
        mean > minExpectedTimeNanos);
  }

  @Test
  public void testAsyncQueueDrain() throws Exception {
    final AuditTestHarness harness = testHarness.get();
    final Semaphore gate = new Semaphore(0);
    CallbackAuditLoggerPlugin.BLOCKING_SEMAPHORES.put("testAsyncQueueDrain_semaphore", gate);
    setupCluster(true, "testAsyncQueueDrain_semaphore", false);

    final int preShutdownEventsAllowed = TestUtil.nextInt(random(), 0, 2);
    final int postShutdownEventsAllowed = 3 - preShutdownEventsAllowed;

    // Starting by only allowing 2/3 of the (expected) events to be logged right away...
    log.info("Test will allow {} events to happen prior to shutdown", preShutdownEventsAllowed);
    gate.release(preShutdownEventsAllowed);
    runThreeTestAdminCommands();

    final List<AuditEvent> events =
        new ArrayList<>(harness.receiver.waitForAuditEvents(preShutdownEventsAllowed));
    assertEquals(preShutdownEventsAllowed, events.size());

    // Now shutdown cluster while 1 event still in process
    // Do this in a background thread because it blocks...
    final Thread shutdownThread =
        new SolrNamedThreadFactory("shutdown")
            .newThread(
                () -> {
                  try {
                    log.info("START Shutting down Cluster.");
                    harness.shutdownCluster();
                    log.info("END   Shutting down Cluster.");
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                });
    try {
      shutdownThread.start();
      // release the ticket so the event can be processed
      log.info("releasing final {} semaphore tickets...", postShutdownEventsAllowed);
      gate.release(postShutdownEventsAllowed);

      events.addAll(harness.receiver.waitForAuditEvents(postShutdownEventsAllowed));

      assertThreeTestAdminEvents(events);
    } finally {
      shutdownThread.join();
    }
  }

  @Test
  public void testMuteAdminListCollections() throws Exception {
    setupCluster(
        false, null, false, "\"type:UNKNOWN\"", "[ \"path:/admin\", \"param:action=LIST\" ]");
    runThreeTestAdminCommands();
    testHarness.get().shutdownCluster();
    final List<AuditEvent> events = testHarness.get().receiver.waitForAuditEvents(2);
    assertEquals(2, events.size()); // sanity check

    assertAuditEvent(
        events.get(0),
        COMPLETED,
        "/admin/collections",
        ADMIN,
        null,
        200,
        "action",
        "CLUSTERSTATUS");

    assertAuditEvent(
        events.get(1),
        COMPLETED,
        "/admin/collections",
        ADMIN,
        null,
        200,
        "action",
        "OVERSEERSTATUS");
  }

  @Test
  public void searchWithException() throws Exception {
    setupCluster(false, null, false);
    testHarness
        .get()
        .cluster
        .getSolrClient()
        .request(CollectionAdminRequest.createCollection("test", 1, 1));
    Exception e =
        expectThrows(
            SolrException.class,
            () -> {
              testHarness
                  .get()
                  .cluster
                  .getSolrClient()
                  .query("test", new MapSolrParams(Map.of("q", "a(bc")));
            });
    final List<AuditEvent> events = testHarness.get().receiver.waitForAuditEvents(3);
    assertAuditEvent(events.get(0), COMPLETED, "/admin/cores");
    assertAuditEvent(events.get(1), COMPLETED, "/admin/collections");
    assertAuditEvent(events.get(2), ERROR, "/select", SEARCH, null, 400);
  }

  @Test
  public void illegalAdminPathError() throws Exception {
    setupCluster(false, null, false);
    String baseUrl = testHarness.get().cluster.getJettySolrRunner(0).getBaseURLV2().toString();
    expectThrows(
        FileNotFoundException.class,
        () -> {
          try (InputStream is = URI.create(baseUrl + "/node/foo").toURL().openStream()) {
            new String(is.readAllBytes(), StandardCharsets.UTF_8);
          }
        });
    final List<AuditEvent> events = testHarness.get().receiver.waitForAuditEvents(1);
    assertAuditEvent(events.get(0), ERROR, "/api/node/foo", ADMIN, null, 404);
  }

  @Test
  public void v2AdminRequestBody() throws Exception {
    setupCluster(false, null, false);
    String baseUrl = testHarness.get().cluster.getJettySolrRunner(0).getBaseURLV2().toString();
    String body = "{\"value\": \"bar\"}";
    HttpURLConnection conn =
        (HttpURLConnection)
            URI.create(baseUrl + "/cluster/properties/ext.auditTest").toURL().openConnection();
    conn.setRequestMethod("PUT");
    conn.setDoOutput(true);
    conn.setRequestProperty("Content-Type", "application/json");
    try (OutputStream os = conn.getOutputStream()) {
      os.write(body.getBytes(StandardCharsets.UTF_8));
    }
    assertEquals(200, conn.getResponseCode());
    final List<AuditEvent> events = testHarness.get().receiver.waitForAuditEvents(1);
    assertAuditEvent(
        events.get(0), COMPLETED, "/api/cluster/properties/ext.auditTest", ADMIN, null, 200);
    assertEquals(body, events.get(0).getRequestBody());
  }

  @Test
  public void authenticationConfigBodyIsRedacted() throws Exception {
    setupCluster(false, null, true);
    String baseUrl = testHarness.get().cluster.getJettySolrRunner(0).getBaseURLV2().toString();
    HttpURLConnection conn =
        (HttpURLConnection)
            URI.create(baseUrl + "/cluster/security/authentication").toURL().openConnection();
    conn.setRequestMethod("POST");
    conn.setDoOutput(true);
    conn.setRequestProperty("Content-Type", "application/json");
    conn.setRequestProperty(
        "Authorization",
        "Basic "
            + Base64.getEncoder()
                .encodeToString(("solr:" + SOLR_PASS).getBytes(StandardCharsets.UTF_8)));
    try (OutputStream os = conn.getOutputStream()) {
      // An unknown command, so that security.json and thereby the audit plugin is left untouched
      os.write("{\"no-such-cmd\": {\"tom\": \"TomIsCool1\"}}".getBytes(StandardCharsets.UTF_8));
    }
    assertEquals(400, conn.getResponseCode());
    final List<AuditEvent> events = testHarness.get().receiver.waitForAuditEvents(1);
    assertEquals("/api/cluster/security/authentication", events.get(0).getResource());
    assertEquals("{\"no-such-cmd\":{\"tom\":\"--REDACTED--\"}}", events.get(0).getRequestBody());
  }

  @Test
  public void authValid() throws Exception {
    setupCluster(false, null, true);
    final CloudSolrClient client = testHarness.get().cluster.getSolrClient();
    final CallbackReceiver receiver = testHarness.get().receiver;

    { // valid READ requests: #1 with, and #2 without, (valid) Authentication
      final CollectionAdminRequest.List req = new CollectionAdminRequest.List();

      // we don't block unknown users for READ, so this should succeed
      client.request(req);

      // Authenticated user (w/valid password) should also succeed
      req.setBasicAuthCredentials("solr", SOLR_PASS);
      client.request(req);

      final List<AuditEvent> events = receiver.waitForAuditEvents(2);
      assertAuditEvent(
          events.get(0), COMPLETED, "/admin/collections", ADMIN, null, 200, "action", "LIST");
      assertAuditEvent(
          events.get(1), COMPLETED, "/admin/collections", ADMIN, "solr", 200, "action", "LIST");
    }

    { // valid CREATE request: Authenticated admin user should be allowed to CREATE collection
      final Create req = CollectionAdminRequest.createCollection("test_create", 1, 1);
      req.setBasicAuthCredentials("solr", SOLR_PASS);
      client.request(req);

      // collection creation leads to audit events for the core as well...
      final List<AuditEvent> events = receiver.waitForAuditEvents(2);
      assertAuditEvent(
          events.get(0), COMPLETED, "/admin/cores", ADMIN, null, 200, "action", "CREATE");
      assertAuditEvent(
          events.get(1), COMPLETED, "/admin/collections", ADMIN, null, 200, "action", "CREATE");
    }
  }

  @Test
  public void authFailures() throws Exception {
    setupCluster(false, null, true);
    final CloudSolrClient client = testHarness.get().cluster.getSolrClient();
    final CallbackReceiver receiver = testHarness.get().receiver;

    { // invalid request: Authenticated user not allowed to CREATE w/o Authorization
      final SolrException e =
          expectThrows(
              SolrException.class,
              () -> {
                final Create createRequest =
                    CollectionAdminRequest.createCollection("test_jimbo", 1, 1);
                createRequest.setBasicAuthCredentials("jimbo", JIMBO_PASS);
                client.request(createRequest);
              });
      assertEquals(403, e.code());

      final List<AuditEvent> events = receiver.waitForAuditEvents(1);
      assertAuditEvent(
          events.get(0),
          UNAUTHORIZED,
          "/admin/collections",
          ADMIN,
          "jimbo",
          403,
          "name",
          "test_jimbo");
    }

    { // invalid request: Anon user not allowed to CREATE w/o authentication + authorization
      final SolrException e =
          expectThrows(
              SolrException.class,
              () -> {
                Create createRequest = CollectionAdminRequest.createCollection("test_anon", 1, 1);
                client.request(createRequest);
              });
      assertEquals(401, e.code());

      final List<AuditEvent> events = receiver.waitForAuditEvents(1);
      assertAuditEvent(
          events.get(0), REJECTED, "/admin/collections", ADMIN, null, 401, "name", "test_anon");
    }

    { // invalid request: Admin user not Authenticated due to incorrect password
      final SolrException e =
          expectThrows(
              SolrException.class,
              () -> {
                Create createRequest =
                    CollectionAdminRequest.createCollection("test_wrongpass", 1, 1);
                createRequest.setBasicAuthCredentials("solr", "wrong_" + SOLR_PASS);
                client.request(createRequest);
              });
      assertEquals(401, e.code());

      final List<AuditEvent> events = receiver.waitForAuditEvents(1);
      // Event generated from HttpServletRequest. Has no user since auth failed
      assertAuditEvent(events.get(0), REJECTED, "/admin/collections", RequestType.ADMIN, null, 401);
    }
  }

  private static void assertAuditEvent(
      AuditEvent e, EventType type, String path, String... params) {
    assertAuditEvent(e, type, path, null, null, null, params);
  }

  private static void assertAuditEvent(
      AuditEvent e,
      EventType type,
      String path,
      RequestType requestType,
      String username,
      Integer status,
      String... params) {
    try {
      assertEquals(type, e.getEventType());
      assertEquals(path, e.getResource());
      if (requestType != null) {
        assertEquals(requestType, e.getRequestType());
      }
      if (username != null) {
        assertEquals(username, e.getUsername());
      }
      if (status != null) {
        assertEquals(status.intValue(), e.getStatus());
      }
      if (params != null && params.length > 0) {
        List<String> p = new ArrayList<>(Arrays.asList(params));
        while (p.size() >= 2) {
          String val = e.getSolrParamAsString(p.get(0));
          assertEquals(p.get(1), val);
          p.remove(0);
          p.remove(0);
        }
      }
    } catch (AssertionError ae) {
      throw new AssertionError(formatter.formatEvent(e) + " => " + ae.getMessage(), ae);
    }
  }

  /**
   * @see #assertThreeTestAdminEvents
   */
  private void runThreeTestAdminCommands() throws IOException, SolrServerException {
    SolrClient client = testHarness.get().cluster.getSolrClient();
    CollectionAdminRequest.listCollections(client);
    client.request(getClusterStatus());
    client.request(getOverseerStatus());
  }

  /**
   * @see #runThreeTestAdminCommands
   */
  private void assertThreeTestAdminEvents() throws Exception {
    final CallbackReceiver receiver = testHarness.get().receiver;
    final List<AuditEvent> events = receiver.waitForAuditEvents(3);
    assertThreeTestAdminEvents(events);
  }

  /**
   * @see #runThreeTestAdminCommands
   */
  private static void assertThreeTestAdminEvents(final List<AuditEvent> events) {
    assertEquals(3, events.size()); // sanity check

    assertAuditEvent(
        events.get(0),
        COMPLETED,
        "/admin/collections",
        ADMIN,
        null,
        200,
        "action",
        "LIST",
        "wt",
        "javabin");

    assertAuditEvent(
        events.get(1),
        COMPLETED,
        "/admin/collections",
        ADMIN,
        null,
        200,
        "action",
        "CLUSTERSTATUS");

    assertAuditEvent(
        events.get(2),
        COMPLETED,
        "/admin/collections",
        ADMIN,
        null,
        200,
        "action",
        "OVERSEERSTATUS");
  }

  private static String SOLR_PASS = "SolrRocks";
  private static String JIMBO_PASS = "JimIsCool";
  private static String AUTH_SECTION =
      ",\n"
          + "  \"authentication\":{\n"
          + "    \"blockUnknown\":\"false\",\n"
          + "    \"class\":\"solr.BasicAuthPlugin\",\n"
          + "    \"credentials\":{\"solr\":\""
          + getSaltedHashedValue(SOLR_PASS)
          + "\","
          + "                     \"jimbo\":\""
          + getSaltedHashedValue(JIMBO_PASS)
          + "\"}},\n"
          + "  \"authorization\":{\n"
          + "    \"class\":\"solr.RuleBasedAuthorizationPlugin\",\n"
          + "    \"user-role\":{\"solr\":\"admin\"},\n"
          + "    \"permissions\":[{\"name\":\"collection-admin-edit\",\"role\":\"admin\"}]\n"
          + "  }\n";

  /**
   * Starts the cluster with a security.json built from template, using CallbackAuditLoggerPlugin.
   * The params to this method will fill the template.
   *
   * @param async enable async audit logging
   * @param semaphoreName name of semaphore for controlling how to delay logging
   * @param enableAuth should authentication be enabled in this cluster?
   * @param muteRulesJson mute rules to trim down what events we care about in our tests
   * @throws Exception if anything goes wrong
   */
  private void setupCluster(
      boolean async, String semaphoreName, boolean enableAuth, String... muteRulesJson)
      throws Exception {
    String securityJson =
        Files.readString(
            TEST_PATH().resolve("security").resolve("auditlog_plugin_security.json"),
            StandardCharsets.UTF_8);
    securityJson = securityJson.replace("_PORT_", Integer.toString(testHarness.get().callbackPort));
    securityJson = securityJson.replace("_ASYNC_", Boolean.toString(async));
    securityJson =
        securityJson.replace(
            "_SEMAPHORE_", null == semaphoreName ? "null" : "\"" + semaphoreName + "\"");
    securityJson = securityJson.replace("_AUTH_", enableAuth ? AUTH_SECTION : "");

    // start with any test specific mute rules...
    final List<String> muteRules = new ArrayList<>(Arrays.asList(muteRulesJson));

    // for test purposes, ignore any intranode /metrics requests...
    muteRules.add("\"path:/admin/metrics\"");

    // With auth enabled we're also getting /admin/info/key requests
    // So for test purposes, we're automatically MUTEing those when auth is enabled...
    if (enableAuth) {
      muteRules.add("\"path:/admin/info/key\"");
    }

    securityJson = securityJson.replace("_MUTERULES_", "[" + String.join(",", muteRules) + "]");

    MiniSolrCloudCluster myCluster =
        new MiniSolrCloudCluster.Builder(NUM_SERVERS, createTempDir())
            .withSecurityJson(securityJson)
            .addConfig(
                "conf1", TEST_PATH().resolve("configsets").resolve("cloud-minimal").resolve("conf"))
            .build();

    myCluster.waitForAllNodes(10);
    testHarness.get().setCluster(myCluster);

    CoreContainer coreContainer = myCluster.getJettySolrRunner(0).getCoreContainer();
    assertNotNull(coreContainer);
    metricsReader = SolrMetricTestUtils.getPrometheusMetricReader(coreContainer, "solr.node");
  }

  private Labels.Builder getDefaultAuditLoggerMetricsLabelsBuilder() {
    return Labels.builder()
        .label("category", "SECURITY")
        .label("plugin_name", "CallbackAuditLoggerPlugin")
        .label("handler", "/auditlogging")
        .label("otel_scope_name", "org.apache.solr");
  }

  private Labels getDefaultAuditLoggerMetricsLabels() {
    return getDefaultAuditLoggerMetricsLabelsBuilder().build();
  }

  private void assertGaugeMetricValue(String metricName, Labels labels, long expectedValue) {
    GaugeSnapshot.GaugeDataPointSnapshot dataPointSnapshot =
        (GaugeSnapshot.GaugeDataPointSnapshot)
            SolrMetricTestUtils.getDataPointSnapshot(metricsReader, metricName, labels);
    assertNotNull(dataPointSnapshot);
    assertEquals(expectedValue, (long) dataPointSnapshot.getValue());
  }

  private void assertAuditMetricsMinimums(int count, int errors) throws InterruptedException {
    Labels labels = getDefaultAuditLoggerMetricsLabels();
    assertCounterMinimumWithRetry("solr_auditlogger_count", labels, count);

    if (errors > 0) {
      assertCounterMinimumWithRetry("solr_auditlogger_errors", labels, errors);
    }
  }

  private void assertCounterMinimumWithRetry(String metricName, Labels labels, int expectedMinimum)
      throws InterruptedException {
    boolean success = checkCounterMinimum(metricName, labels, expectedMinimum);

    if (!success && expectedMinimum > 0) {
      log.info("First {} metric check failed, pausing 2s before re-attempt", metricName);
      Thread.sleep(2000);
      success = checkCounterMinimum(metricName, labels, expectedMinimum);
    }

    assertTrue(
        String.format(
            Locale.ROOT,
            "Counter metric '%s' did not meet minimum %d after retry",
            metricName,
            expectedMinimum),
        success);
  }

  private boolean checkCounterMinimum(String metricName, Labels labels, int expectedMinimum) {
    CounterSnapshot.CounterDataPointSnapshot snapshot =
        SolrMetricTestUtils.getCounterDatapoint(metricsReader, metricName, labels);
    return snapshot != null && snapshot.getValue() >= expectedMinimum;
  }

  /**
   * Listening for socket callbacks in background thread from the custom CallbackAuditLoggerPlugin
   */
  // we don't really care about the InterruptedException that could be thrown from close in test
  // code. This all goes back to MiniSolrCloudCluster.close, which really _can_ throw an
  // InterruptedException
  @SuppressWarnings({"try"})
  private static class CallbackReceiver implements Runnable, AutoCloseable {
    private final ServerSocket serverSocket;
    private BlockingQueue<AuditEvent> queue = new LinkedBlockingDeque<>();

    CallbackReceiver() throws IOException {
      serverSocket = new ServerSocket(0);
    }

    public int getPort() {
      return serverSocket.getLocalPort();
    }

    @Override
    public void run() {
      try {
        if (log.isInfoEnabled()) {
          log.info("Listening for audit callbacks on on port {}", serverSocket.getLocalPort());
        }
        Socket socket = serverSocket.accept();
        BufferedReader reader =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        while (!Thread.currentThread().isInterrupted()) {
          if (!reader.ready()) continue;
          ObjectMapper om = new ObjectMapper();
          om.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
          final String msg = reader.readLine();
          final AuditEvent event = om.readValue(msg, AuditEvent.class);
          log.info("Received {}: {}", event, msg);
          queue.add(event);
        }
      } catch (IOException e) {
        log.info("Socket closed", e);
      }
    }

    @Override
    public void close() throws Exception {
      serverSocket.close();
      assertTrue("Unexpected AuditEvents still in the queue", queue.isEmpty());
    }

    public List<AuditEvent> waitForAuditEvents(final int expected) throws InterruptedException {
      final List<AuditEvent> results = new ArrayList<>();
      for (int i = 1; i <= expected; i++) { // NOTE: counting from 1 for error message readability
        final AuditEvent e = queue.poll(120, TimeUnit.SECONDS);
        if (null == e) {
          fail(
              "did not receive expected event #"
                  + i
                  + "/"
                  + expected
                  + " even after waiting an excessive amount of time");
        }
        log.info("Waited for and received event: {}", e);
        results.add(e);
      }
      return results;
    }
  }

  // we don't really care about the InterruptedException that could be thrown from close in test
  // code. This all goes back to MiniSolrCloudCluster.close, which really _can_ throw an
  // InterruptedException
  @SuppressWarnings({"try"})
  private static class AuditTestHarness implements AutoCloseable {
    CallbackReceiver receiver;
    int callbackPort;
    Thread receiverThread;
    private MiniSolrCloudCluster cluster;

    AuditTestHarness() throws IOException {
      receiver = new CallbackReceiver();
      callbackPort = receiver.getPort();
      receiverThread = new SolrNamedThreadFactory("auditTestCallback").newThread(receiver);
      receiverThread.start();
    }

    @Override
    public void close() throws Exception {
      shutdownCluster();
      receiverThread.interrupt();
      receiverThread.join();
      receiver.close();
      receiverThread = null;
    }

    public void shutdownCluster() throws Exception {
      if (cluster != null) cluster.shutdown();
    }

    public void setCluster(MiniSolrCloudCluster cluster) {
      this.cluster = cluster;
    }
  }
}
