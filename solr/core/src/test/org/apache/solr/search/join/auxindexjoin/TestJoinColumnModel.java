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
package org.apache.solr.search.join.auxindexjoin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.packed.PackedLongValues;
import org.apache.solr.SolrTestCase;
import org.apache.solr.search.join.auxindexjoin.JoinIndexUtils.JoinColumnModel;

/**
 * The {@link JoinColumnModel} cursor under the two access patterns its consumers use: {@code
 * JoinColumnDocWriter} walking {@code nextDoc()} up the batch, and {@code
 * JoinIndexScorerSupplier.LeafJoin} calling {@code advanceExact} along a forward-only from-doc
 * iterator.
 */
public class TestJoinColumnModel extends SolrTestCase {

  public void testWalkAndSeek() throws IOException {
    for (int iter = 0; iter < 200; iter++) {
      int maxDoc = TestUtil.nextInt(random(), 1, 500);
      List<TreeSet<Integer>> toDocs = randomMap(maxDoc, random().nextFloat());
      JoinColumnModel model = model(toDocs);

      int matchedFromDocs = 0;
      int pairs = 0;
      SortedNumericDocValues walk = model.toDocByFromDoc();
      for (int fromDoc = 0; fromDoc < maxDoc; fromDoc++) {
        if (!toDocs.get(fromDoc).isEmpty()) {
          assertEquals(fromDoc, walk.nextDoc());
          assertValues(toDocs.get(fromDoc), walk);
          matchedFromDocs++;
          pairs += toDocs.get(fromDoc).size();
        }
      }
      assertEquals(DocIdSetIterator.NO_MORE_DOCS, walk.nextDoc());
      assertEquals(matchedFromDocs, walk.cost());
      assertEquals(pairs, model.edges().toCount());

      SortedNumericDocValues seek = model.toDocByFromDoc();
      for (int fromDoc = 0; fromDoc < maxDoc; fromDoc += TestUtil.nextInt(random(), 1, 8)) {
        assertEquals(!toDocs.get(fromDoc).isEmpty(), seek.advanceExact(fromDoc));
        assertEquals(fromDoc, seek.docID());
        if (!toDocs.get(fromDoc).isEmpty()) {
          assertValues(toDocs.get(fromDoc), seek);
        }
      }
    }
  }

  public void testEdges() {
    JoinColumnModel.Builder column = JoinColumnModel.builder(10);
    column.add(2, 7);
    column.add(2, 9);
    column.add(5, 1);
    JoinColumnModel model = column.build();
    assertArrayEquals(new int[] {2, 5}, model.edges().fromDocEdges());
    assertArrayEquals(new int[] {1, 9}, model.edges().toDocEdges());
    assertEquals(3, model.edges().toCount());
  }

  /** A tombstone costs no per-doc storage, but still stands for its whole from-segment. */
  public void testTombstoneHoldsNothingButItsWidth() throws IOException {
    JoinColumnModel tombstone = JoinColumnModel.tombstone(5_000_000);
    assertEquals(5_000_000, tombstone.maxDoc());
    assertEquals(0, tombstone.edges().toCount());
    // it costs a pair of empty page arrays, whatever from-segment it stands for
    assertEquals(JoinColumnModel.tombstone(10).ramBytesUsed(), tombstone.ramBytesUsed());
    assertTrue(String.valueOf(tombstone.ramBytesUsed()), tombstone.ramBytesUsed() < 1024);
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, tombstone.toDocByFromDoc().nextDoc());
    assertFalse(tombstone.toDocByFromDoc().advanceExact(random().nextInt(5_000_000)));
  }

  /**
   * Whatever the column -- or the from-side map, or the to-side inversion, which page at the same
   * size -- its widest possible page stays under half of a 1MB G1 region, so none of them is ever
   * allocated humongous, which is what paging them is for. Neither {@link PackedLongValues} nor
   * {@code PagedMutable} lays down a page wider than the page size at the full 64 bits.
   */
  public void testNoPageCanBeHumongous() {
    assertTrue(
        "page size " + JoinIndexUtils.PAGE_SIZE + " can exceed a G1 humongous threshold",
        (long) JoinIndexUtils.PAGE_SIZE * Long.BYTES < 512 * 1024);
  }

  /** A wide column packs below the flat {@code int[]} pairs it stands for. */
  public void testWideColumnPacksBelowItsIntArrays() {
    int maxDoc = 2_000_000;
    JoinColumnModel.Builder column = JoinColumnModel.builder(maxDoc);
    for (int fromDoc = 0; fromDoc < maxDoc; fromDoc++) {
      column.add(fromDoc, maxDoc - 1 - fromDoc);
    }
    JoinColumnModel model = column.build();
    long asIntArrays = (long) maxDoc * 2 * Integer.BYTES;
    assertTrue(
        "packed " + model.ramBytesUsed() + " against " + asIntArrays + " bytes flat",
        model.ramBytesUsed() < asIntArrays / 2);
  }

  private static void assertValues(TreeSet<Integer> expected, SortedNumericDocValues cursor)
      throws IOException {
    assertEquals(expected.size(), cursor.docValueCount());
    for (int toDoc : expected) {
      assertEquals(toDoc, cursor.nextValue());
    }
  }

  /** To-docs per from-doc, each from-doc matching with probability {@code density}. */
  private static List<TreeSet<Integer>> randomMap(int maxDoc, float density) {
    List<TreeSet<Integer>> toDocs = new ArrayList<>(maxDoc);
    for (int fromDoc = 0; fromDoc < maxDoc; fromDoc++) {
      TreeSet<Integer> matches = new TreeSet<>();
      if (random().nextFloat() < density) {
        for (int i = TestUtil.nextInt(random(), 1, 4); i > 0; i--) {
          matches.add(random().nextInt(maxDoc));
        }
      }
      toDocs.add(matches);
    }
    return toDocs;
  }

  private static JoinColumnModel model(List<TreeSet<Integer>> toDocs) {
    JoinColumnModel.Builder column = JoinColumnModel.builder(toDocs.size());
    for (int fromDoc = 0; fromDoc < toDocs.size(); fromDoc++) {
      for (int toDoc : toDocs.get(fromDoc)) {
        column.add(fromDoc, toDoc);
      }
    }
    return column.build();
  }
}
