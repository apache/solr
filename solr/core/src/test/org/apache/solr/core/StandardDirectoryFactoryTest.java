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
package org.apache.solr.core;

import java.io.IOException;
import java.util.function.BiPredicate;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;

/** Tests the preload settings of {@link StandardDirectoryFactory} and its subclasses. */
public class StandardDirectoryFactoryTest extends SolrTestCase {

  public void testPreloadDefaultsToNoFiles() {
    assertSame(MMapDirectory.NO_FILES, preloadPredicate(new NamedList<>()));
  }

  public void testLegacyBooleanPreloadValues() {
    for (Object value : new Object[] {true, "true", "on", "yes"}) {
      NamedList<Object> args = new NamedList<>();
      args.add("preload", value);
      assertSame("preload=" + value, MMapDirectory.ALL_FILES, preloadPredicate(args));
    }
    for (Object value : new Object[] {false, "false", "off", "no"}) {
      NamedList<Object> args = new NamedList<>();
      args.add("preload", value);
      assertSame("preload=" + value, MMapDirectory.NO_FILES, preloadPredicate(args));
    }
  }

  public void testPreloadAllFilesSelectsAllFiles() {
    for (String value : new String[] {"ALL_FILES", "all_files", " All_Files "}) {
      NamedList<Object> args = new NamedList<>();
      args.add("preload", value);
      assertSame("preload=" + value, MMapDirectory.ALL_FILES, preloadPredicate(args));
    }
  }

  public void testEmptyPreloadExtensionsIsRejected() {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", " , ");
    expectThrows(SolrException.class, () -> preloadPredicate(args));
  }

  public void testPreloadExtensionsMatchesOnlyListedExtensions() {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", ".vex,.veb");
    BiPredicate<String, IOContext> predicate = preloadPredicate(args);

    assertMatches(predicate, "_0_Lucene99HnswVectorsFormat_0.vex");
    assertMatches(predicate, "_0_Lucene102BinaryQuantizedVectorsFormat_0.veb");
    assertDoesNotMatch(predicate, "_0.fdt");
    assertDoesNotMatch(predicate, "_0_Lucene99HnswVectorsFormat_0.vem");
  }

  public void testPreloadExtensionsIgnoresWhitespaceCaseAndLeadingDot() {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", " VEX , .veb ");
    BiPredicate<String, IOContext> predicate = preloadPredicate(args);

    assertMatches(predicate, "_0.vex");
    assertMatches(predicate, "_0.veb");
  }

  public void testPreloadExtensionsDoesNotMatchExtensionlessFiles() {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", ".vex");
    BiPredicate<String, IOContext> predicate = preloadPredicate(args);

    assertDoesNotMatch(predicate, "segments_1");
    assertDoesNotMatch(predicate, "write.lock");
  }

  public void testPreloadExtensionsMatchesSuffixNotSubstring() {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", ".vec");
    BiPredicate<String, IOContext> predicate = preloadPredicate(args);

    assertMatches(predicate, "_0.vec");
    assertDoesNotMatch(predicate, "_0.vector");
    assertDoesNotMatch(predicate, "_0.vec.tmp");
  }

  public void testPreloadIsSkippedForNonMMapDirectory() throws IOException {
    NamedList<Object> args = new NamedList<>();
    args.add("preload", ".vex");
    StandardDirectoryFactory factory = new StandardDirectoryFactory();
    factory.init(args);

    try (Directory directory = new NIOFSDirectory(createTempDir())) {
      factory.applyPreload(directory);

      try (IndexOutput output = directory.createOutput("_0.vex", IOContext.DEFAULT)) {
        output.writeInt(42);
      }
      try (IndexInput input = directory.openInput("_0.vex", IOContext.DEFAULT)) {
        assertEquals(42, input.readInt());
      }
    }
  }

  private static BiPredicate<String, IOContext> preloadPredicate(NamedList<Object> args) {
    StandardDirectoryFactory factory = new StandardDirectoryFactory();
    factory.init(args);
    return factory.preloadPredicate();
  }

  private static void assertMatches(BiPredicate<String, IOContext> predicate, String fileName) {
    assertTrue(
        "expected " + fileName + " to be preloaded", predicate.test(fileName, IOContext.DEFAULT));
  }

  private static void assertDoesNotMatch(
      BiPredicate<String, IOContext> predicate, String fileName) {
    assertFalse(
        "expected " + fileName + " to not be preloaded",
        predicate.test(fileName, IOContext.DEFAULT));
  }
}
