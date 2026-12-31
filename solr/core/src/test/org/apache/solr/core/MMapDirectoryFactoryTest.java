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
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.BiFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.LockFactory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.ReadAdvice;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.DirectoryFactory.DirContext;
import org.junit.Test;

public class MMapDirectoryFactoryTest extends SolrTestCase {

  @Test
  public void testDefaultDoesNotSetAdviseByContext() throws Exception {
    Path path = createTempDir();
    try (MMapDirectoryFactory df =
        new MMapDirectoryFactory() {
          @Override
          protected Directory create(String p, LockFactory lockFactory) throws IOException {
            RecordingMMapDirectory mapDirectory =
                new RecordingMMapDirectory(Path.of(p), lockFactory);
            configure(mapDirectory);
            return mapDirectory;
          }
        }) {
      df.init(new NamedList<>());
      assertFalse(df.adviseByContext);
      Directory dir =
          df.get(path.toString(), DirContext.DEFAULT, DirectoryFactory.LOCK_TYPE_SINGLE);
      try {
        assertNull(((RecordingMMapDirectory) dir).recordedToReadAdvice);
      } finally {
        df.release(dir);
      }
    }
  }

  @Test
  public void testAdviseByContext() throws Exception {
    Path path = createTempDir();
    NamedList<Object> args = new NamedList<>();
    args.add("adviseByContext", true);
    try (MMapDirectoryFactory df =
        new MMapDirectoryFactory() {
          @Override
          protected Directory create(String p, LockFactory lockFactory) throws IOException {
            RecordingMMapDirectory mapDirectory =
                new RecordingMMapDirectory(Path.of(p), lockFactory);
            configure(mapDirectory);
            return mapDirectory;
          }
        }) {
      df.init(args);
      assertTrue(df.adviseByContext);
      Directory dir =
          df.get(path.toString(), DirContext.DEFAULT, DirectoryFactory.LOCK_TYPE_SINGLE);
      try {
        assertSame(
            MMapDirectory.ADVISE_BY_CONTEXT, ((RecordingMMapDirectory) dir).recordedToReadAdvice);
      } finally {
        df.release(dir);
      }
    }
  }

  private static final class RecordingMMapDirectory extends MMapDirectory {
    BiFunction<String, IOContext, Optional<ReadAdvice>> recordedToReadAdvice;

    RecordingMMapDirectory(Path path, LockFactory lockFactory) throws IOException {
      super(path, lockFactory);
    }

    @Override
    public void setReadAdvice(BiFunction<String, IOContext, Optional<ReadAdvice>> toReadAdvice) {
      this.recordedToReadAdvice = toReadAdvice;
      super.setReadAdvice(toReadAdvice);
    }
  }
}
