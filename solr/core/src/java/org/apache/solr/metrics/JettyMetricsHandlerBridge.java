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
package org.apache.solr.metrics;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import java.lang.invoke.MethodHandles;
import java.util.Map;
import java.util.function.Function;
import org.apache.solr.core.CoreContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Registers observations from the server-owned Jetty handler after Solr starts. */
public final class JettyMetricsHandlerBridge {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private JettyMetricsHandlerBridge() {}

  /** Returns the context to close with the webapp, or null when no handler is available. */
  @SuppressWarnings("unchecked")
  public static SolrMetricsContext initContext(Object source, CoreContainer container) {
    if (!(source instanceof Function<?, ?>)) {
      log.warn("Jetty metrics handler is unavailable; solr.jetty metrics will not be registered");
      return null;
    }
    Function<String, ?> handler = (Function<String, ?>) source;
    SolrMetricsContext context = new SolrMetricsContext(container.getMetricManager(), "solr.jetty");
    context.observableLongCounter(
        "solr.jetty.requests",
        "HTTP requests started by method",
        m -> record(handler, "requests", "method", m));
    context.observableLongCounter(
        "solr.jetty.responses",
        "Completed HTTP responses by status class",
        m -> record(handler, "responses", "status", m));
    context.observableLongGauge(
        "solr.jetty.threads",
        "Jetty thread pool state",
        m -> record(handler, "threads", "state", m));
    context.observableLongGauge(
        "solr.jetty.requests.active",
        "HTTP requests currently being handled",
        m -> {
          if (handler.apply("active") instanceof Map<?, ?> values
              && values.get("active") instanceof Number count) {
            m.record(count.longValue());
          }
        });
    return context;
  }

  private static void record(
      Function<String, ?> handler,
      String metric,
      String label,
      ObservableLongMeasurement measurement) {
    if (handler.apply(metric) instanceof Map<?, ?> values) {
      values.forEach(
          (key, value) -> {
            if (key instanceof String name && value instanceof Number count) {
              measurement.record(count.longValue(), Attributes.builder().put(label, name).build());
            }
          });
    }
  }
}
