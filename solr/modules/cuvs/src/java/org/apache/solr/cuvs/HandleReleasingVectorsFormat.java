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
package org.apache.solr.cuvs;

import com.nvidia.cuvs.lucene.ThreadLocalCuVSResourcesProvider;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.KnnVectorsWriter;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Releases the native cuVS handle that creating a segment writer opens on the calling thread.
 *
 * <p>Works around a leak in cuvs-lucene 26.02 and later: it keeps one handle per thread, but only
 * releases the handle of the thread that closes the writer, which often isn't the thread that
 * created it. Remove this class once cuvs-lucene no longer leaves that handle open.
 */
final class HandleReleasingVectorsFormat extends KnnVectorsFormat {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final KnnVectorsFormat delegate;

  HandleReleasingVectorsFormat(KnnVectorsFormat delegate) {
    // The name is recorded in the index and used to find the format for reading
    super(delegate.getName());
    this.delegate = delegate;
  }

  @Override
  public KnnVectorsWriter fieldsWriter(SegmentWriteState state) throws IOException {
    try {
      return delegate.fieldsWriter(state);
    } finally {
      releaseHandle();
    }
  }

  /**
   * Leaves the calling thread without a handle. If opening the handle failed, this also clears that
   * result, so that the next segment tries the GPU again.
   */
  private static void releaseHandle() {
    try {
      ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
    } catch (RuntimeException e) {
      log.warn("Could not release the cuVS handle", e);
      // The failed close left the handle on this thread, so drop it to avoid using it again
      ThreadLocalCuVSResourcesProvider.setCuVSResourcesInstance(null);
      ThreadLocalCuVSResourcesProvider.closeCuVSResourcesInstance();
    }
  }

  @Override
  public KnnVectorsReader fieldsReader(SegmentReadState state) throws IOException {
    return delegate.fieldsReader(state);
  }

  @Override
  public int getMaxDimensions(String fieldName) {
    return delegate.getMaxDimensions(fieldName);
  }

  @Override
  public String toString() {
    return "HandleReleasingVectorsFormat(" + delegate + ")";
  }
}
