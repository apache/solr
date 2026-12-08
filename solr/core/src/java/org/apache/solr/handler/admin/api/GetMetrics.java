/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.handler.admin.api;

import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import jakarta.inject.Inject;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.StreamingOutput;
import jakarta.ws.rs.core.Variant;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import org.apache.solr.client.api.endpoint.MetricsApi;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.MetricsHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.metrics.SolrMetricManager;
import org.apache.solr.metrics.otel.FilterablePrometheusMetricReader;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.PrometheusResponseWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.stats.MetricUtils;
import org.glassfish.jersey.server.ExtendedUriInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation to fetch metrics gathered by Solr.
 *
 * <p>This API is analogous to the v1 /admin/metrics endpoint.
 */
public class GetMetrics extends AdminAPIBase implements MetricsApi {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final String OPEN_METRICS_SUBTYPE = "openmetrics-text";

  private final SolrMetricManager metricManager;
  private final boolean enabled;

  @Inject
  public GetMetrics(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
    this.metricManager = coreContainer.getMetricManager();
    this.enabled = coreContainer.getConfig().getMetricsConfig().isEnabled();
  }

  // TODO Rewrite implementing logic to use method parameters, rather than wrapping everything in a
  // SolrParams.
  @Override
  @PermissionName(PermissionNameProvider.Name.METRICS_READ_PERM)
  public StreamingOutput getMetrics(
      String acceptHeader,
      String node,
      String name,
      String category,
      String core,
      String collection,
      String shard,
      String replicaType) {

    // Convert request params into SolrParams, to reuse existing code.
    ModifiableSolrParams params =
        new ModifiableSolrParams(
            Map.of(
                MetricUtils.NODE_PARAM, new String[] {node},
                MetricUtils.METRIC_NAME_PARAM, new String[] {name},
                MetricUtils.CATEGORY_PARAM, new String[] {category},
                MetricUtils.CORE_PARAM, new String[] {core},
                MetricUtils.COLLECTION_PARAM, new String[] {collection},
                MetricUtils.SHARD_PARAM, new String[] {shard},
                MetricUtils.REPLICA_TYPE_PARAM, new String[] {replicaType}));

    solrQueryRequest.setParams(params);

    validateRequest();

    if (proxyToNodes()) {
      return null;
    }

    // Using the same logic, same methods, as in MetricsHandler.handleRequest
    Set<String> metricNames = MetricUtils.readParamsAsSet(params, MetricUtils.METRIC_NAME_PARAM);
    SortedMap<String, Set<String>> labelFilters = MetricUtils.labelFilters(params);

    return doGetMetrics(metricNames, labelFilters);
  }

  private void validateRequest() {
    if (!enabled) {
      throw new SolrException(
          SolrException.ErrorCode.INVALID_STATE, "Metrics collection is disabled");
    }

    if (metricManager == null) {
      throw new SolrException(
          SolrException.ErrorCode.INVALID_STATE, "SolrMetricManager instance not initialized");
    }
  }

  private boolean proxyToNodes() {
    try {
      final var reqProxy =
          MetricsHandler.createMetricProxy(coreContainer, solrQueryRequest, solrQueryResponse);
      if (coreContainer != null && reqProxy.shouldProxy()) {
        reqProxy.proxyRequest();
        return true; // Request was proxied to other node
      }
    } catch (Exception e) {
      log.warn("Exception proxying to other node", e);
    }
    return false;
  }

  private StreamingOutput doGetMetrics(
      Set<String> metricNames, SortedMap<String, Set<String>> labelFilters) {

    List<MetricSnapshot> snapshots = new ArrayList<>();

    if ((metricNames == null || metricNames.isEmpty()) && labelFilters.isEmpty()) {
      snapshots.addAll(
          metricManager.getPrometheusMetricReaders().values().stream()
              .flatMap(r -> r.collect().stream())
              .toList());
    } else {
      for (FilterablePrometheusMetricReader reader :
          metricManager.getPrometheusMetricReaders().values()) {
        MetricSnapshots filteredSnapshots = reader.collect(metricNames, labelFilters);
        filteredSnapshots.forEach(snapshots::add);
      }
    }

    return writeMetricSnapshots(MetricUtils.mergeSnapshots(snapshots));
  }

  private StreamingOutput writeMetricSnapshots(MetricSnapshots snapshots) {
    final boolean openMetrics = negotiatesOpenMetrics();
    return new StreamingOutput() {
      @Override
      public void write(OutputStream output) throws IOException, WebApplicationException {
        PrometheusResponseWriter writer = new PrometheusResponseWriter();
        writer.writeMetricSnapshots(output, openMetrics, snapshots);
        output.flush();
      }
    };
  }

  /**
   * Negotiates 'Accept' against this endpoint's {@code Produces} types, as Jersey does for the
   * response content-type, so the body format always matches that header.
   */
  private boolean negotiatesOpenMetrics() {
    if (!(containerRequestContext.getUriInfo() instanceof ExtendedUriInfo uriInfo)) {
      return false;
    }
    final List<Variant> variants =
        Variant.mediaTypes(
                uriInfo.getMatchedResourceMethod().getProducedTypes().toArray(new MediaType[0]))
            .build();
    final Variant selected = containerRequestContext.getRequest().selectVariant(variants);
    return selected != null && OPEN_METRICS_SUBTYPE.equals(selected.getMediaType().getSubtype());
  }
}
