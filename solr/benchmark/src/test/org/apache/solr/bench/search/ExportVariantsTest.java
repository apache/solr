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

import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.bench.search.ExportVariants.Workload;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.handler.export.ExportVariantWriter.Variant;
import org.junit.Test;

/** Checks that the variants in {@link ExportVariants} differ only in speed. */
public class ExportVariantsTest extends SolrTestCase {

  @Test
  public void testVariantsWriteTheSameBytes() throws Exception {
    System.setProperty("workBaseDir", createTempDir("work").toString());
    // Include a partial batch after recycling all three buffers.
    for (int numDocs : new int[] {atLeast(100), 30_000, 30_001, 60_000, 90_001}) {
      ExportVariants.BenchState state = new ExportVariants.BenchState();
      state.numDocs = numDocs;
      try {
        state.openCore();
        for (Workload workload : Workload.values()) {
          if (numDocs >= 30_000 && numDocs < 90_001 && workload != Workload.RANDOM_SORT_4_FIELDS) {
            continue;
          }
          state.workload = workload;
          state.reference();
          byte[] expected = export(state, Variant.DOUBLE_BUFFER);
          assertEquals(numDocs, countDocs(expected));
          for (Variant variant : Variant.values()) {
            if (variant == Variant.DOUBLE_BUFFER) continue;
            assertArrayEquals(workload + " " + variant, expected, export(state, variant));
          }
        }
      } finally {
        state.closeCore();
      }
    }
  }

  private static byte[] export(ExportVariants.BenchState state, Variant variant) throws Exception {
    state.variant = variant;
    state.prepareExport();
    try {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      assertEquals(state.export(out), out.size());
      return out.toByteArray();
    } finally {
      state.finishExport();
    }
  }

  private static int countDocs(byte[] javabin) throws Exception {
    try (JavaBinCodec codec = new JavaBinCodec()) {
      Map<?, ?> response = (Map<?, ?>) ((Map<?, ?>) codec.unmarshal(javabin)).get("response");
      return ((List<?>) response.get("docs")).size();
    }
  }
}
