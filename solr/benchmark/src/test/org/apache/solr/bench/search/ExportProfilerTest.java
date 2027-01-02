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
package org.apache.solr.bench.search;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.solr.SolrTestCase;
import org.apache.solr.bench.search.ExportProfiler.Activity;
import org.apache.solr.bench.search.ExportProfiler.Role;
import org.apache.solr.bench.search.ExportProfiler.Stage;
import org.junit.Test;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.ScalarResult;

/** Checks how sampled stack traces are assigned to export threads and stages. */
public class ExportProfilerTest extends SolrTestCase {

  @Test
  public void testRoles() {
    List<String> write = List.of("StringFieldWriter.write", "ExportWriter._write");
    assertEquals(Role.WRITER, ExportProfiler.role("main", write));
    assertEquals(Role.READER, ExportProfiler.role("ExportBuffers-1-thread-1", List.of("A.b")));
    assertEquals(Role.READER, ExportProfiler.role("ExportReader-1-thread-1", List.of("A.b")));
    assertNull(ExportProfiler.role("main", List.of("SolrIndexSearcher.search")));
    assertNull(ExportProfiler.role(null, List.of()));
  }

  @Test
  public void testStages() {
    String topDocs = "ExportWriter$SegmentIterator.topDocs";
    String next = "ExportWriter$MergeIterator.next";
    String docValues = "DocValuesIteratorCache$FieldDocValuesSupplier.getDocValues";
    String numeric = "ExitableDirectoryReader$ExitableFilterAtomicReader.getNumericDocValues";
    assertEquals(Stage.SORT_HEAP, Stage.of(List.of("SortQueue.downHeap", topDocs, next)));
    assertEquals(Stage.SORT_SCAN, Stage.of(List.of("FixedBitSet.nextSetBit", topDocs, next)));
    assertEquals(Stage.MERGE, Stage.of(List.of("TreeMap.put", next)));
    assertEquals(
        Stage.QUERY_LIMITS, Stage.of(List.of("QueryLimits.shouldExit", numeric, docValues)));
    assertEquals(
        Stage.STRING_LOOKUP,
        Stage.of(List.of("LZ4.decompress", "BaseSortedDocValues.lookupOrd", "X.write")));
    assertEquals(Stage.CREATE_ITERATOR, Stage.of(List.of(numeric, docValues)));
    assertEquals(Stage.ADVANCE_ITERATOR, Stage.of(List.of(docValues, "LongFieldWriter.write")));
    String put = "JavaBinCodec$BinEntryWriter.put";
    String write = "LongFieldWriter.write";
    String load = "ExportVariantWriter.load";
    assertEquals(Stage.ENCODE, Stage.of(List.of("FastOutputStream.write", put, write)));
    assertEquals(Stage.OTHER, Stage.of(List.of(write, "ExportWriter.writeDoc", put)));
    assertEquals(Stage.LOAD_BATCH, Stage.of(List.of("DualPivotQuicksort.sort", load, put)));
    assertEquals(Stage.ADVANCE_ITERATOR, Stage.of(List.of(docValues, write, load, put)));
  }

  @Test
  public void testReport() {
    Activity activity = new Activity();
    activity.addWait(Duration.ofMillis(20), List.of("Unsafe.park", "ArrayBlockingQueue.take"));
    activity.addWait(Duration.ofMillis(5), List.of("LockSupport.parkNanos", "DiagnosticClient.x"));
    Map<String, Double> results = report(activity);
    // The time is reported without samples, but no stage can be estimated.
    assertEquals(75, results.get("export.writer.running"), 0.001);
    assertEquals(0, results.get("export.writer.running.encode"), 0.001);

    for (int i = 0; i < 3; i++) activity.addSample(Stage.ENCODE);
    activity.addSample(Stage.OTHER);
    results = report(activity);
    assertEquals(20, results.get("export.writer.waiting.queue"), 0.001);
    assertEquals(5, results.get("export.writer.waiting.other"), 0.001);
    assertEquals(4, results.get("export.writer.samples"), 0.001);
    assertEquals(56.25, results.get("export.writer.running.encode"), 0.001);
    assertEquals(0, results.get("export.writer.running.sort_heap"), 0.001);
  }

  private static Map<String, Double> report(Activity activity) {
    List<ScalarResult> results = new ArrayList<>();
    activity.report(Role.WRITER, 100, results);
    return results.stream().collect(Collectors.toMap(Result::getLabel, Result::getScore));
  }
}
