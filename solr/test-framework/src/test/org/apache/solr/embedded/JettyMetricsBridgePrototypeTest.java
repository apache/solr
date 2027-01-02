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
package org.apache.solr.embedded;

import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrXmlConfig;
import org.apache.solr.jetty.JettyMetricsHandler;
import org.apache.solr.metrics.JettyMetricsHandlerBridge;
import org.apache.solr.metrics.otel.FilterablePrometheusMetricReader;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TimeOut;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.server.Handler;
import org.junit.Test;

/** Tests the Jetty metrics bridge in an embedded server. */
public class JettyMetricsBridgePrototypeTest extends SolrTestCaseJ4 {
  @Test
  public void testRunnerHonorsEffectiveMetricsConfiguration() throws Exception {
    for (boolean enabled : new boolean[] {false, true}) {
      Path solrHome = createTempDir();
      Files.writeString(
          solrHome.resolve("solr.xml"),
          "<solr><metrics enabled=\"${jettyMetricsTestEnabled:false}\"/></solr>",
          StandardCharsets.UTF_8);
      Properties properties = new Properties();
      properties.setProperty("jettyMetricsTestEnabled", Boolean.toString(enabled));
      AtomicReference<JettyMetricsHandler> handler = new AtomicReference<>();
      var jetty =
          new JettySolrRunner(solrHome.toString(), properties, JettyConfig.builder().build()) {
            @Override
            protected Handler.Wrapper injectJettyHandlers(Handler.Wrapper chain) {
              handler.set(
                  (JettyMetricsHandler)
                      ((ServletContextHandler) chain)
                          .getServletContext()
                          .getAttribute("org.apache.solr.jetty.metrics"));
              return chain;
            }
          };
      try {
        jetty.start();
        assertNotNull(handler.get());
        long before = handler.get().apply("requests").get("PUT");
        assertEquals(404, request(jetty, "PUT", "/missing-jetty-path"));
        assertEquals(
            before + (enabled ? 1 : 0), handler.get().apply("requests").get("PUT").longValue());
        if (enabled) {
          new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME)
              .waitFor("response counted", () -> handler.get().apply("responses").get("4xx") >= 1L);
        } else {
          assertEquals(0L, handler.get().apply("responses").get("4xx").longValue());
          assertEquals(0L, handler.get().apply("active").get("active").longValue());
        }
      } finally {
        jetty.stop();
      }
    }
  }

  @Test
  public void testServerMetricsBridge() throws Exception {
    Path solrHome = createTempDir();
    Files.writeString(solrHome.resolve("solr.xml"), "<solr/>", StandardCharsets.UTF_8);
    var jetty = new JettySolrRunner(solrHome.toString(), JettyConfig.builder().build());
    try {
      jetty.start();
      assertEquals(404, request(jetty, "PUT", "/missing-path"));
      assertEquals(200, request(jetty, "GET", "/solr/admin/info/system"));
      var reader =
          jetty.getCoreContainer().getMetricManager().getPrometheusMetricReader("solr.jetty");
      assertNotNull(reader);
      new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "PUT and 4xx metrics",
              () -> {
                boolean put = false;
                boolean get = false;
                boolean response = false;
                boolean pool = false;
                for (var snapshot : reader.collect()) {
                  if (snapshot.getMetadata().getPrometheusName().equals("solr_jetty_requests")) {
                    put =
                        ((CounterSnapshot) snapshot)
                            .getDataPoints().stream()
                                .anyMatch(
                                    p ->
                                        "PUT".equals(p.getLabels().get("method"))
                                            && p.getValue() == 1);
                    get =
                        ((CounterSnapshot) snapshot)
                            .getDataPoints().stream()
                                .anyMatch(
                                    p ->
                                        "GET".equals(p.getLabels().get("method"))
                                            && p.getValue() >= 1);
                  } else if (snapshot
                      .getMetadata()
                      .getPrometheusName()
                      .equals("solr_jetty_responses")) {
                    response =
                        ((CounterSnapshot) snapshot)
                            .getDataPoints().stream()
                                .anyMatch(
                                    p ->
                                        "4xx".equals(p.getLabels().get("status"))
                                            && p.getValue() >= 1);
                  } else if (snapshot
                      .getMetadata()
                      .getPrometheusName()
                      .equals("solr_jetty_threads")) {
                    pool =
                        ((GaugeSnapshot) snapshot)
                            .getDataPoints().stream()
                                .anyMatch(
                                    p ->
                                        "threads.busy".equals(p.getLabels().get("state"))
                                            && p.getValue() >= 0);
                  }
                }
                return put && get && response && pool;
              });
    } finally {
      jetty.stop();
    }
  }

  @Test
  public void testLateBridgeIncludesUnroutableRequest() throws Exception {
    Path solrHome = createTempDir();
    Files.writeString(solrHome.resolve("solr.xml"), "<solr/>", StandardCharsets.UTF_8);
    var handler = new JettyMetricsHandler();
    var jetty =
        new JettySolrRunner(solrHome.toString(), new Properties(), JettyConfig.builder().build()) {
          @Override
          protected Handler.Wrapper injectJettyHandlers(Handler.Wrapper chain) {
            handler.setHandler(chain);
            return handler;
          }
        };
    try {
      jetty.start();
      assertEquals(404, request(jetty, "PUT", "/missing-jetty-path"));
      new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor("request completion", () -> handler.apply("responses").get("4xx") == 1L);

      // Use a separate registry: JettySolrRunner already registered its own handler.
      var container = new CoreContainer(SolrXmlConfig.fromString(createTempDir(), "<solr/>"));
      try {
        container.load();
        var manager = container.getMetricManager();
        assertNull(manager.getPrometheusMetricReader("solr.jetty"));
        try (var context = JettyMetricsHandlerBridge.initContext(handler, container)) {
          assertNotNull(context);
          var reader = manager.getPrometheusMetricReader("solr.jetty");
          assertNotNull(reader);
          assertCounter(reader, "solr_jetty_requests", "method", "PUT", 1);
          assertCounter(reader, "solr_jetty_responses", "status", "4xx", 1);
          assertTrue(
              "thread pool maximum missing",
              reader.collect().stream()
                  .filter(s -> s.getMetadata().getPrometheusName().equals("solr_jetty_threads"))
                  .map(s -> (GaugeSnapshot) s)
                  .flatMap(s -> s.getDataPoints().stream())
                  .anyMatch(
                      p -> "threads.max".equals(p.getLabels().get("state")) && p.getValue() > 0));

          assertEquals(404, request(jetty, "PUT", "/missing-jetty-path"));
          new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME)
              .waitFor(
                  "second request completion", () -> handler.apply("responses").get("4xx") == 2L);
          assertCounter(reader, "solr_jetty_requests", "method", "PUT", 2);
          assertCounter(reader, "solr_jetty_responses", "status", "4xx", 2);
        }
      } finally {
        container.shutdown();
      }
    } finally {
      jetty.stop();
    }
  }

  @Test
  public void testMalformedBridgeObservationsAreReportedOnce() throws Exception {
    Function<String, Object> malformed =
        metric ->
            switch (metric) {
              case "requests" -> "not a map";
              case "responses" -> Map.of(7, 1L);
              case "threads" -> Map.of("threads.idle", 3L, "threads.current", "not a number");
              case "active" -> Map.of();
              default -> throw new IllegalArgumentException(metric);
            };
    var container = new CoreContainer(SolrXmlConfig.fromString(createTempDir(), "<solr/>"));
    try {
      container.load();
      try (var logs = LogListener.error(JettyMetricsHandlerBridge.class);
          var context = JettyMetricsHandlerBridge.initContext(malformed, container)) {
        assertNotNull(context);
        var reader = container.getMetricManager().getPrometheusMetricReader("solr.jetty");
        var snapshots = reader.collect();
        assertTrue(
            snapshots.stream()
                .filter(s -> s.getMetadata().getPrometheusName().equals("solr_jetty_threads"))
                .map(s -> (GaugeSnapshot) s)
                .flatMap(s -> s.getDataPoints().stream())
                .anyMatch(
                    p -> "threads.idle".equals(p.getLabels().get("state")) && p.getValue() == 3));
        assertEquals(4, logs.getCount());
        assertEquals(4, logs.getQueue().size());
        reader.collect();
        assertEquals("repeated collections must not flood the log", 4, logs.getCount());
        var messages =
            List.of(logs.pollMessage(), logs.pollMessage(), logs.pollMessage(), logs.pollMessage());
        for (String metric : new String[] {"requests", "responses", "threads", "active"}) {
          assertTrue(metric, messages.stream().anyMatch(message -> message.contains(metric)));
        }
      }
    } finally {
      container.shutdown();
    }
  }

  @Test
  public void testMalformedActiveSnapshotIsReported() throws Exception {
    for (Object invalid : List.of("not a map", Map.of("active", "not a number"))) {
      Function<String, Object> source = metric -> metric.equals("active") ? invalid : Map.of();
      var container = new CoreContainer(SolrXmlConfig.fromString(createTempDir(), "<solr/>"));
      try {
        container.load();
        try (var logs = LogListener.error(JettyMetricsHandlerBridge.class);
            var context = JettyMetricsHandlerBridge.initContext(source, container)) {
          assertNotNull(context);
          var reader = container.getMetricManager().getPrometheusMetricReader("solr.jetty");
          reader.collect();
          assertEquals(1, logs.getCount());
          assertTrue(logs.pollMessage().contains("active"));
        }
      } finally {
        container.shutdown();
      }
    }
  }

  private static void assertCounter(
      FilterablePrometheusMetricReader reader,
      String metric,
      String label,
      String expectedLabel,
      double expectedValue) {
    assertTrue(
        "missing counter " + metric + " " + label + "=" + expectedLabel,
        reader.collect().stream()
            .filter(s -> s.getMetadata().getPrometheusName().equals(metric))
            .map(s -> (CounterSnapshot) s)
            .flatMap(s -> s.getDataPoints().stream())
            .anyMatch(
                p ->
                    expectedLabel.equals(p.getLabels().get(label))
                        && p.getValue() == expectedValue));
  }

  private static int request(JettySolrRunner jetty, String method, String path) throws Exception {
    return jetty
        .getSolrClient()
        .getHttpClient()
        .newRequest(jetty.getBaseUrl().toURI().resolve(path))
        .method(method)
        .timeout(10, TimeUnit.SECONDS)
        .send()
        .getStatus();
  }
}
