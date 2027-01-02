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
import io.prometheus.metrics.model.snapshots.CounterSnapshot.CounterDataPointSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import java.util.List;
import org.apache.solr.SolrTestCase;

public class MetricUtilsTest extends SolrTestCase {

  public void testMergeSnapshotsDuplicateLabels() {
    List<MetricSnapshot> snapshots =
        List.of(counter("/schema", 1), counter("/select", 2), counter("/schema", 3));

    AssertionError e =
        expectThrows(AssertionError.class, () -> MetricUtils.mergeSnapshots(snapshots));
    assertEquals(
        "Duplicate labels for metric solr_core_requests: {handler=\"/schema\"}", e.getMessage());
  }

  private static CounterSnapshot counter(String handler, double value) {
    return CounterSnapshot.builder()
        .name("solr_core_requests")
        .dataPoint(
            CounterDataPointSnapshot.builder()
                .labels(Labels.of("handler", handler))
                .value(value)
                .build())
        .build();
  }
}
