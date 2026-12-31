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
package org.apache.solr.util.stats;

import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.DataPointSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.HistogramSnapshot;
import io.prometheus.metrics.model.snapshots.InfoSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import java.lang.invoke.MethodHandles;
import java.lang.management.OperatingSystemMXBean;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.StrUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Metrics specific utility functions. */
public class MetricUtils {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** Names of metrics already warned about, so that we don't log on every scrape. */
  private static final Set<String> warnedDuplicateLabels = ConcurrentHashMap.newKeySet();

  public static final String VALUE = "value";

  private static final String MS = "_ms";

  private static final String MIN = "min";
  private static final String MIN_MS = MIN + MS;
  private static final String MAX = "max";
  private static final String MAX_MS = MAX + MS;
  private static final String MEAN = "mean";
  private static final String MEAN_MS = MEAN + MS;
  private static final String MEDIAN = "median";
  private static final String MEDIAN_MS = MEDIAN + MS;
  private static final String STDDEV = "stddev";
  private static final String STDDEV_MS = STDDEV + MS;
  private static final String SUM = "sum";
  private static final String P75 = "p75";
  private static final String P75_MS = P75 + MS;
  private static final String P95 = "p95";
  private static final String P95_MS = P95 + MS;
  private static final String P99 = "p99";
  private static final String P99_MS = P99 + MS;
  private static final String P999 = "p999";
  private static final String P999_MS = P999 + MS;

  // 'wt' values for V1 Metrics API
  public static final String PROMETHEUS_METRICS_WT = "prometheus";
  public static final String OPEN_METRICS_WT = "openmetrics";

  // Metrics API query params
  public static final String NODE_PARAM = "node";
  public static final String CATEGORY_PARAM = "category";
  public static final String CORE_PARAM = "core";
  public static final String COLLECTION_PARAM = "collection";
  public static final String SHARD_PARAM = "shard";
  public static final String REPLICA_TYPE_PARAM = "replica_type";
  public static final String METRIC_NAME_PARAM = "name";

  private static final Set<String> labelFilterKeys =
      Set.of(
          MetricUtils.CATEGORY_PARAM,
          MetricUtils.CORE_PARAM,
          MetricUtils.COLLECTION_PARAM,
          MetricUtils.SHARD_PARAM,
          MetricUtils.REPLICA_TYPE_PARAM);

  /**
   * These are well-known implementations of {@link java.lang.management.OperatingSystemMXBean}.
   * Some of them provide additional useful properties beyond those declared by the interface.
   */
  public static String[] OS_MXBEAN_CLASSES =
      new String[] {
        OperatingSystemMXBean.class.getName(),
        "com.sun.management.OperatingSystemMXBean",
        "com.sun.management.UnixOperatingSystemMXBean",
        "com.ibm.lang.management.OperatingSystemMXBean"
      };

  /**
   * Converts a double representing nanoseconds to a double representing milliseconds.
   *
   * @param ns the amount of time in nanoseconds
   * @return the amount of time in milliseconds
   */
  public static double nsToMs(double ns) {
    return ns / TimeUnit.MILLISECONDS.toNanos(1);
  }

  /**
   * Converts bytes to megabytes.
   *
   * @param bytes the number of bytes
   * @return the number of megabytes
   */
  public static double bytesToMegabytes(long bytes) {
    return bytes / (1024.0 * 1024.0);
  }

  /**
   * Merge a collection of individual {@link MetricSnapshot} instances into one {@link
   * MetricSnapshots}. This is necessary because we create a {@link
   * io.opentelemetry.sdk.metrics.SdkMeterProvider} per Solr core resulting in duplicate metric
   * names across cores which is an illegal format if under the same prometheus grouping.
   *
   * <p>Data points of a metric must have distinct labels. A duplicate is a bug in how the metric
   * was registered; only the first is kept so that all other metrics are still reported.
   */
  public static MetricSnapshots mergeSnapshots(List<MetricSnapshot> snapshots) {
    Map<String, CounterSnapshot.Builder> counterSnapshotMap = new HashMap<>();
    Map<String, GaugeSnapshot.Builder> gaugeSnapshotMap = new HashMap<>();
    Map<String, HistogramSnapshot.Builder> histogramSnapshotMap = new HashMap<>();
    Map<String, Set<Labels>> seenLabels = new HashMap<>();
    InfoSnapshot otelInfoSnapshots = null;

    for (MetricSnapshot snapshot : snapshots) {
      String metricName = snapshot.getMetadata().getPrometheusName();

      switch (snapshot) {
        case CounterSnapshot counterSnapshot -> {
          CounterSnapshot.Builder builder =
              counterSnapshotMap.computeIfAbsent(
                  metricName,
                  k -> {
                    var base =
                        CounterSnapshot.builder()
                            .name(counterSnapshot.getMetadata().getName())
                            .help(counterSnapshot.getMetadata().getHelp());
                    return counterSnapshot.getMetadata().hasUnit()
                        ? base.unit(counterSnapshot.getMetadata().getUnit())
                        : base;
                  });
          counterSnapshot.getDataPoints().stream()
              .filter(dp -> checkUniqueLabels(metricName, dp, seenLabels))
              .forEach(builder::dataPoint);
        }
        case GaugeSnapshot gaugeSnapshot -> {
          GaugeSnapshot.Builder builder =
              gaugeSnapshotMap.computeIfAbsent(
                  metricName,
                  k -> {
                    var base =
                        GaugeSnapshot.builder()
                            .name(gaugeSnapshot.getMetadata().getName())
                            .help(gaugeSnapshot.getMetadata().getHelp());
                    return gaugeSnapshot.getMetadata().hasUnit()
                        ? base.unit(gaugeSnapshot.getMetadata().getUnit())
                        : base;
                  });
          gaugeSnapshot.getDataPoints().stream()
              .filter(dp -> checkUniqueLabels(metricName, dp, seenLabels))
              .forEach(builder::dataPoint);
        }
        case HistogramSnapshot histogramSnapshot -> {
          HistogramSnapshot.Builder builder =
              histogramSnapshotMap.computeIfAbsent(
                  metricName,
                  k -> {
                    var base =
                        HistogramSnapshot.builder()
                            .name(histogramSnapshot.getMetadata().getName())
                            .help(histogramSnapshot.getMetadata().getHelp());
                    return histogramSnapshot.getMetadata().hasUnit()
                        ? base.unit(histogramSnapshot.getMetadata().getUnit())
                        : base;
                  });
          histogramSnapshot.getDataPoints().stream()
              .filter(dp -> checkUniqueLabels(metricName, dp, seenLabels))
              .forEach(builder::dataPoint);
        }
        case InfoSnapshot infoSnapshot -> {
          // InfoSnapshot is a special case in that each SdkMeterProvider will create a duplicate
          // metric called target_info containing OTEL SDK metadata. Only one of these need to be
          // kept
          if (otelInfoSnapshots == null)
            otelInfoSnapshots =
                new InfoSnapshot(infoSnapshot.getMetadata(), infoSnapshot.getDataPoints());
        }
        default -> {
          // Handle unexpected snapshot types gracefully
        }
      }
    }

    MetricSnapshots.Builder snapshotsBuilder = MetricSnapshots.builder();
    counterSnapshotMap.values().forEach(b -> snapshotsBuilder.metricSnapshot(b.build()));
    gaugeSnapshotMap.values().forEach(b -> snapshotsBuilder.metricSnapshot(b.build()));
    histogramSnapshotMap.values().forEach(b -> snapshotsBuilder.metricSnapshot(b.build()));
    if (otelInfoSnapshots != null) snapshotsBuilder.metricSnapshot(otelInfoSnapshots);
    return snapshotsBuilder.build();
  }

  /** Returns false if the metric already has a data point with the same labels. */
  private static boolean checkUniqueLabels(
      String metricName, DataPointSnapshot dataPoint, Map<String, Set<Labels>> seenLabels) {
    Labels labels = dataPoint.getLabels();
    if (seenLabels.computeIfAbsent(metricName, k -> new HashSet<>()).add(labels)) {
      return true;
    }
    assert false : "Duplicate labels for metric " + metricName + ": " + labels;
    if (warnedDuplicateLabels.add(metricName)) {
      log.warn(
          "Metric {} has multiple data points with the same labels {}; reporting only the first. This is a bug.",
          metricName,
          labels);
    }
    return false;
  }

  /** Gather label filters */
  public static SortedMap<String, Set<String>> labelFilters(SolrParams params) {
    SortedMap<String, Set<String>> labelFilters = new TreeMap<>();
    labelFilterKeys.forEach(
        (paramName) -> {
          Set<String> filterValues = readParamsAsSet(params, paramName);
          if (!filterValues.isEmpty()) {
            labelFilters.put(paramName, filterValues);
          }
        });

    return labelFilters;
  }

  /** Add label filters to the filters map */
  public static void addLabelFilters(String value, Map<String, Set<String>> filters) {
    labelFilterKeys.forEach(
        (paramName) -> {
          Set<String> filterValues = paramValueAsSet(value);
          if (!filterValues.isEmpty()) {
            filters.put(paramName, filterValues);
          }
        });
  }

  /** Split the coma-separated param values into a set */
  public static Set<String> paramValueAsSet(String paramValue) {
    String[] values = paramValue.split(",");
    List<String> valuesSet = new ArrayList<>();
    for (String value : values) {
      valuesSet.add(value);
    }
    return Set.copyOf(valuesSet);
  }

  /**
   * Read Solr parameters as a Set.
   *
   * <p>Could probably be moved to a more generic utility class, but only used in MetricsHandler and
   * GetMetrics resource.
   */
  public static Set<String> readParamsAsSet(SolrParams params, String paramName) {
    String[] paramValues = params.getParams(paramName);
    if (paramValues == null || paramValues.length == 0) {
      return Set.of();
    }

    Set<String> paramSet = new HashSet<>();
    for (String param : paramValues) {
      if (param != null && param.length() > 0) paramSet.addAll(StrUtils.splitSmart(param, ','));
    }
    return paramSet;
  }
}
