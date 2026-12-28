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

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.bench.search.ExportProfiler.Role;
import org.apache.solr.bench.search.ExportProfiler.Stage;
import org.junit.Test;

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
    assertEquals(Stage.OTHER, Stage.of(List.of("JavaBinCodec.writeVal")));
  }
}
