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
package org.apache.solr.handler.export;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.Sort;
import org.apache.solr.common.IteratorWriter;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.request.SolrQueryRequest;

/**
 * An {@link ExportWriter} that can pass documents from the reading to the writing thread in
 * different ways, to compare them with the double buffering in {@link ExportBuffers}. Everything
 * else, such as sorting and the field writers, is the production code. Streaming expressions
 * ({@code expr}) are not supported.
 *
 * <p>This class is in the package of {@link ExportWriter} because it needs its package-private
 * members.
 */
public class ExportVariantWriter extends ExportWriter {

  /** How documents get from the reading to the writing thread. */
  public enum Variant {
    /** The production code: two buffers, swapped when both threads are done with theirs. */
    DOUBLE_BUFFER,
    /** No second thread: read a document, write it, repeat. */
    SINGLE_THREAD,
    /** A blocking queue of single documents, with room for 1,024. */
    DOC_QUEUE_1K,
    /** A blocking queue of single documents, with room for as many as one buffer holds. */
    DOC_QUEUE_30K,
    /** A blocking queue with room for one batch, and a second queue that recycles batches. */
    BATCH_QUEUE,
    /**
     * Like {@link #BATCH_QUEUE}, but the writing thread first loads the {@code fl} values of the
     * whole batch in index order, and then writes the batch in sort order.
     */
    BATCH_QUEUE_INDEX_ORDER
  }

  private static final int QUEUED_BATCHES = 1;

  private final Variant variant;

  /**
   * @param prepared the writer that the {@code /export} handler created for a request
   * @param wt the response format of that request
   */
  public ExportVariantWriter(ExportWriter prepared, String wt, Variant variant) {
    super(
        prepared.req,
        prepared.res,
        wt,
        prepared.initialStreamContext,
        prepared.solrMetricsContext,
        prepared.metricsPath);
    this.variant = variant;
  }

  @Override
  protected void writeDocs(
      SolrQueryRequest req, OutputStream os, IteratorWriter.ItemWriter out, Sort sort)
      throws IOException {
    if (streamExpression != null) {
      throw new UnsupportedOperationException("expr is not supported");
    }
    if (variant == Variant.DOUBLE_BUFFER) {
      super.writeDocs(req, os, out, sort);
      return;
    }

    List<LeafReaderContext> leaves = req.getSearcher().getTopReaderContext().leaves();
    SortDoc proto = getSortDoc(req.getSearcher(), sort.getSort());
    MergeIterator docs = getMergeIterator(leaves, sets, proto);
    switch (variant) {
      case SINGLE_THREAD -> {
        for (SortDoc doc = docs.next(); doc != null; doc = docs.next()) {
          writeDoc(doc, leaves, out);
        }
      }
      case DOC_QUEUE_1K -> writeFromDocQueue(1024, docs, proto, leaves, out);
      case DOC_QUEUE_30K -> writeFromDocQueue(batchSize, docs, proto, leaves, out);
      case BATCH_QUEUE -> writeFromBatchQueue(false, docs, proto, leaves, out);
      case BATCH_QUEUE_INDEX_ORDER -> writeFromBatchQueue(true, docs, proto, leaves, out);
      default -> throw new IllegalStateException("Unexpected variant " + variant);
    }
  }

  private void writeDoc(SortDoc doc, List<LeafReaderContext> leaves, IteratorWriter.ItemWriter out)
      throws IOException {
    out.add((MapWriter) ew -> writeDoc(doc, leaves, ew, fieldWriters));
  }

  private void writeFromDocQueue(
      int capacity,
      MergeIterator docs,
      SortDoc proto,
      List<LeafReaderContext> leaves,
      IteratorWriter.ItemWriter out)
      throws IOException {
    ArrayBlockingQueue<SortDoc> queue = new ArrayBlockingQueue<>(capacity);
    SortDoc end = proto.copy();
    runWithReader(
        () -> {
          for (SortDoc doc = docs.next(); doc != null; doc = docs.next()) {
            // the iterator reuses its documents
            SortDoc copy = proto.copy();
            copy.setValues(doc);
            queue.put(copy);
          }
          queue.put(end);
        },
        reader -> {
          for (SortDoc doc = take(queue, reader); doc != end; doc = take(queue, reader)) {
            writeDoc(doc, leaves, out);
          }
        });
  }

  private void writeFromBatchQueue(
      boolean indexOrder,
      MergeIterator docs,
      SortDoc proto,
      List<LeafReaderContext> leaves,
      IteratorWriter.ItemWriter out)
      throws IOException {
    // each thread also holds one batch
    int batches = QUEUED_BATCHES + 2;
    ArrayBlockingQueue<Batch> full = new ArrayBlockingQueue<>(QUEUED_BATCHES);
    ArrayBlockingQueue<Batch> empty = new ArrayBlockingQueue<>(batches);
    int size = Math.min(batchSize, totalHits);
    for (int i = 0; i < batches; i++) {
      empty.add(new Batch(size, proto));
    }
    runWithReader(
        () -> {
          Batch batch;
          do {
            batch = empty.take();
            batch.fill(docs);
            full.put(batch);
          } while (!batch.isLast());
        },
        reader -> {
          LoadedDoc[] loaded = indexOrder ? new LoadedDoc[size] : null;
          Batch batch;
          do {
            batch = take(full, reader);
            if (indexOrder) {
              load(batch, loaded, leaves);
            }
            for (int i = 0; i < batch.count; i++) {
              if (indexOrder) {
                out.add(loaded[i]);
              } else {
                writeDoc(batch.docs[i], leaves, out);
              }
            }
            empty.add(batch);
          } while (!batch.isLast());
        });
  }

  /** Reads the {@code fl} values of a batch in index order; {@code loaded} is in sort order. */
  private void load(Batch batch, LoadedDoc[] loaded, List<LeafReaderContext> leaves)
      throws IOException {
    long[] order = new long[batch.count];
    for (int i = 0; i < batch.count; i++) {
      SortDoc doc = batch.docs[i];
      order[i] = ((long) (doc.docBase + doc.docId) << 32) | i;
    }
    Arrays.sort(order);
    for (long docAndIndex : order) {
      int i = (int) docAndIndex;
      if (loaded[i] == null) {
        loaded[i] = new LoadedDoc(fieldWriters.size());
      }
      loaded[i].count = 0;
      writeDoc(batch.docs[i], leaves, loaded[i], fieldWriters);
    }
  }

  private interface ReaderTask {
    void run() throws IOException, InterruptedException;
  }

  private interface WriterTask {
    void run(Future<?> reader) throws IOException, InterruptedException, ExecutionException;
  }

  /** Runs one task in a new thread and the other in this one. */
  private static void runWithReader(ReaderTask readerTask, WriterTask writerTask)
      throws IOException {
    ExecutorService executor =
        ExecutorUtil.newMDCAwareFixedThreadPool(1, new SolrNamedThreadFactory("ExportReader"));
    try {
      Future<?> reader =
          executor.submit(
              () -> {
                readerTask.run();
                return null;
              });
      writerTask.run(reader);
      reader.get();
    } catch (ExecutionException e) {
      throw new IOException(e.getCause());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    } finally {
      executor.shutdownNow();
      ExecutorUtil.awaitTermination(executor);
    }
  }

  /** Waits for the next element, or throws the reader's exception if the reader failed. */
  private static <T> T take(ArrayBlockingQueue<T> queue, Future<?> reader)
      throws InterruptedException, ExecutionException {
    while (true) {
      T element = queue.poll(100, TimeUnit.MILLISECONDS);
      if (element != null) {
        return element;
      }
      if (reader.isDone() && queue.isEmpty()) {
        reader.get();
        throw new IllegalStateException("The reader ended early");
      }
    }
  }

  private static final class Batch {
    final SortDoc[] docs;
    int count;

    Batch(int size, SortDoc proto) {
      docs = new SortDoc[size];
      for (int i = 0; i < size; i++) {
        docs[i] = proto.copy();
      }
    }

    void fill(MergeIterator source) throws IOException {
      count = 0;
      while (count < docs.length) {
        SortDoc doc = source.next();
        if (doc == null) {
          return;
        }
        docs[count++].setValues(doc);
      }
    }

    boolean isLast() {
      return count < docs.length || docs.length == 0;
    }
  }

  /** The {@code fl} values of one document. */
  private static final class LoadedDoc implements MapWriter, MapWriter.EntryWriter {
    CharSequence[] keys;
    Object[] values;
    int count;

    LoadedDoc(int fields) {
      keys = new CharSequence[fields];
      values = new Object[fields];
    }

    @Override
    public EntryWriter put(CharSequence key, Object value) {
      if (count == keys.length) {
        // a document transformer can add fields
        keys = Arrays.copyOf(keys, count + 4);
        values = Arrays.copyOf(values, count + 4);
      }
      keys[count] = key;
      values[count++] = materialize(value);
      return this;
    }

    @Override
    public void writeMap(EntryWriter ew) throws IOException {
      for (int i = 0; i < count; i++) {
        ew.put(keys[i], values[i]);
      }
    }
  }
}
