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

package org.apache.solr.handler.admin;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter;
import io.prometheus.metrics.model.snapshots.DataPointSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.metrics.SolrCoreMetricManager;
import org.apache.solr.metrics.SolrMetricManager;
import org.apache.solr.metrics.SolrMetricProducer;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.util.stats.MetricUtils;
import org.junit.BeforeClass;
import org.junit.Test;

/** Test for {@link MetricsHandler} */
public class MetricsHandlerTest extends SolrTestCaseJ4 {
  @BeforeClass
  public static void beforeClass() throws Exception {
    initCore("solrconfig-minimal.xml", "schema.xml");
    h.getCoreContainer().waitForLoadingCoresToFinish(30000);
  }

  @Test
  public void testMetricsWithOtlpExporterEnabled() throws Exception {
    SolrMetricManager metricManager = new SolrMetricManager(InMemoryMetricExporter.create());
    try {
      for (String registry : List.of("registry_one", "registry_two", "registry_three")) {
        metricManager.longCounter(registry, registry + "_counter", "desc", null).add(1);
        // The SDK records its own collection telemetry on export, so provoke a cycle per registry
        ((SdkMeterProvider) metricManager.meterProvider(registry))
            .forceFlush()
            .join(10, TimeUnit.SECONDS);
      }

      MetricsHandler handler = new MetricsHandler(metricManager);
      SolrQueryResponse resp = new SolrQueryResponse();
      handler.handleRequestBody(
          reqWithPath(
              CommonParams.METRICS_PATH, CommonParams.WT, MetricUtils.PROMETHEUS_METRICS_WT),
          resp);
      handler.close();

      Set<String> names =
          ((MetricSnapshots) resp.getValues().get("metrics"))
              .stream().map(m -> m.getMetadata().getPrometheusName()).collect(Collectors.toSet());
      assertTrue(
          "Expected every registry's counter, got " + names,
          names.containsAll(
              Set.of("registry_one_counter", "registry_two_counter", "registry_three_counter")));
    } finally {
      metricManager.closeAllRegistries();
    }
  }

  @Test
  public void testMetricNamesFiltering() throws Exception {
    String expectedRequestsMetricName = "solr_core_requests";
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.METRIC_NAME_PARAM,
            expectedRequestsMetricName),
        resp);
    var metrics = resp.getValues().get("metrics");
    MetricSnapshots snapshots = (MetricSnapshots) metrics;
    assertEquals(1, snapshots.size());
    assertEquals(expectedRequestsMetricName, snapshots.get(0).getMetadata().getPrometheusName());

    handler.close();
  }

  @Test
  public void testMultipleMetricNamesFiltering() throws Exception {
    String expectedRequestsMetricName = "solr_core_requests";
    String expectedSearcherMetricName = "solr_core_searcher_new";
    var expected = Set.of(expectedRequestsMetricName, expectedSearcherMetricName);
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.METRIC_NAME_PARAM,
            expectedRequestsMetricName + "," + expectedSearcherMetricName),
        resp);

    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    assertEquals(2, metrics.size());
    Set<String> actual =
        metrics.stream().map(m -> m.getMetadata().getPrometheusName()).collect(Collectors.toSet());
    assertEquals(expected, actual);

    handler.close();
  }

  @Test
  public void testNonExistentMetricNameFiltering() throws Exception {
    String nonexistentMetricName = "nonexistent_metric_name";
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.METRIC_NAME_PARAM,
            nonexistentMetricName),
        resp);
    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    assertEquals(0, metrics.size());
    handler.close();
  }

  @Test
  public void testLabelFiltering() throws Exception {
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.CATEGORY_PARAM,
            "QUERY"),
        resp);
    var metrics = (MetricSnapshots) resp.getValues().get("metrics");

    metrics.forEach(
        (ms) -> {
          ms.getDataPoints()
              .forEach(
                  (dp) -> {
                    assertEquals("QUERY", dp.getLabels().get(MetricUtils.CATEGORY_PARAM));
                  });
        });

    handler.close();
  }

  @Test
  public void testMultipleLabelFiltering() throws Exception {
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.CATEGORY_PARAM,
            "QUERY" + "," + "SEARCHER"),
        resp);

    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    metrics.forEach(
        (ms) -> {
          ms.getDataPoints()
              .forEach(
                  (dp) -> {
                    assertTrue(
                        dp.getLabels().get(MetricUtils.CATEGORY_PARAM).equals("QUERY")
                            || dp.getLabels().get(MetricUtils.CATEGORY_PARAM).equals("SEARCHER"));
                  });
        });

    handler.close();
  }

  @Test
  public void testNonExistentLabelFiltering() throws Exception {
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.CORE_PARAM,
            "nonexistent_core_name"),
        resp);

    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    assertEquals(0, metrics.size());
    handler.close();
  }

  @Test
  public void testMixedLabelFiltering() throws Exception {
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.CORE_PARAM,
            "collection1",
            MetricUtils.CATEGORY_PARAM,
            "SEARCHER"),
        resp);

    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    metrics.forEach(
        (ms) -> {
          ms.getDataPoints()
              .forEach(
                  (dp) -> {
                    assertTrue(
                        dp.getLabels().get(MetricUtils.CATEGORY_PARAM).equals("SEARCHER")
                            && dp.getLabels().get(MetricUtils.CORE_PARAM).equals("collection1"));
                  });
        });

    handler.close();
  }

  @Test
  public void testMetricNamesAndLabelFiltering() throws Exception {
    String expectedMetricName = "solr_core_segments";
    MetricsHandler handler = new MetricsHandler(h.getCoreContainer());

    assertQ(req("*:*"), "//result[@numFound='0']");

    SolrQueryResponse resp = new SolrQueryResponse();
    handler.handleRequestBody(
        reqWithPath(
            CommonParams.METRICS_PATH,
            CommonParams.WT,
            MetricUtils.PROMETHEUS_METRICS_WT,
            MetricUtils.CATEGORY_PARAM,
            "CORE",
            MetricUtils.METRIC_NAME_PARAM,
            expectedMetricName),
        resp);

    var metrics = (MetricSnapshots) resp.getValues().get("metrics");
    assertEquals(1, metrics.size());
    var actualDatapoint = metrics.get(0).getDataPoints().getFirst();
    assertEquals(expectedMetricName, metrics.get(0).getMetadata().getPrometheusName());
    assertEquals("CORE", actualDatapoint.getLabels().get(MetricUtils.CATEGORY_PARAM));
    handler.close();
  }

  @Test
  public void testManagedResourceRequestsOnSeveralCores() throws Exception {
    String requestsMetricName = "solr_core_requests";
    List<String> coreNames = List.of("managed_one", "managed_two", "managed_three");
    CoreContainer cc = h.getCoreContainer();
    MetricsHandler handler = new MetricsHandler(cc);
    try {
      cc.create(coreNames.get(0), Map.of("configSet", "minimal"));
      cc.create(coreNames.get(1), Map.of("configSet", "minimal"));
      cc.create("managed_renamed", Map.of("configSet", "minimal"));
      cc.rename("managed_renamed", coreNames.get(2));
      for (String coreName : coreNames) {
        try (EmbeddedSolrServer client = new EmbeddedSolrServer(cc, coreName)) {
          client.request(new GenericSolrRequest(SolrRequest.METHOD.GET, "/schema/managed"));
        }
      }

      for (SolrParams filter :
          List.of(params(), params(MetricUtils.METRIC_NAME_PARAM, requestsMetricName))) {
        SolrQueryResponse resp = new SolrQueryResponse();
        handler.handleRequestBody(
            reqWithPath(
                CommonParams.METRICS_PATH,
                filter,
                CommonParams.WT,
                MetricUtils.PROMETHEUS_METRICS_WT),
            resp);
        Set<String> managedCores =
            ((MetricSnapshots) resp.getValues().get("metrics"))
                .stream()
                    .filter(m -> requestsMetricName.equals(m.getMetadata().getPrometheusName()))
                    .flatMap(m -> m.getDataPoints().stream())
                    .map(DataPointSnapshot::getLabels)
                    .filter(l -> "/schema".equals(l.get(SolrMetricProducer.HANDLER_ATTR.getKey())))
                    .filter(l -> "QUERY".equals(l.get(MetricUtils.CATEGORY_PARAM)))
                    .map(l -> l.get(SolrCoreMetricManager.CORE_ATTR.getKey()))
                    .collect(Collectors.toSet());
        assertTrue(managedCores.toString(), managedCores.containsAll(coreNames));
      }
    } finally {
      handler.close();
      Stream.concat(coreNames.stream(), Stream.of("managed_renamed"))
          .filter(cc::isLoaded)
          .forEach(cc::unload);
    }
  }

  public static class DumpRequestHandler extends RequestHandlerBase {

    static String key = DumpRequestHandler.class.getName();
    Map<String, Object> gaugevals;

    @Override
    public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) {
      rsp.add("key", key);
    }

    @Override
    public String getDescription() {
      return "DO nothing";
    }

    @Override
    public void initializeMetrics(SolrMetricsContext parentContext, Attributes attributes) {
      super.initializeMetrics(parentContext, attributes);
    }

    @Override
    public Boolean registerV2() {
      return Boolean.FALSE;
    }

    @Override
    public Name getPermissionName(AuthorizationContext request) {
      return Name.METRICS_READ_PERM;
    }
  }
}
