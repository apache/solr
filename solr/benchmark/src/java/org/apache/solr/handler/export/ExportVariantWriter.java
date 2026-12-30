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
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.Sort;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.common.IteratorWriter;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.PushWriter;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.request.SolrQueryRequest;

/**
 * An {@link ExportWriter} that can pass documents from the reading to the writing thread in
 * different ways, to compare them with the production queue in {@link ExportBuffers}. Everything
 * else, such as sorting and the field writers, is the production code. Streaming expressions
 * ({@code expr}) are not supported.
 *
 * <p>This class is in the package of {@link ExportWriter} because it needs its package-private
 * members.
 */
public class ExportVariantWriter extends ExportWriter {

  /** How documents get from the reading to the writing thread. */
  public enum Variant {
    /** The production export implementation. */
    PRODUCTION,
    /** No second thread: read a document, write it, repeat. */
    SINGLE_THREAD,
    /** A blocking queue of single documents, with room for 1,024. */
    DOC_QUEUE_1K,
    /** A blocking queue of single documents, with room for 30,000 documents. */
    DOC_QUEUE_30K,
    /** Reuse one slot per queued document plus one in each thread. */
    DOC_QUEUE_30K_RECYCLED,
    /** Two reusable batches of 30,000 documents each. */
    BATCH_QUEUE_TWO,
    /** Smaller batches with roughly 60,000 reusable slots in total. */
    BATCH_128,
    BATCH_1024,
    BATCH_4096,
    /** Three reusable batches of 30,000 documents, with room for one queued batch. */
    BATCH_QUEUE,
    /**
     * Like {@link #BATCH_QUEUE}, but the writing thread first loads the {@code fl} values of the
     * whole batch in index order, and then writes the batch in sort order.
     */
    BATCH_QUEUE_INDEX_ORDER,
    /**
     * Skip preloading when the batch already follows index order, or when the sort values provide
     * all {@code fl} values.
     */
    BATCH_QUEUE_ADAPTIVE,
    /** Like {@link #BATCH_QUEUE_ADAPTIVE}, but with the batches of {@link #BATCH_4096}. */
    BATCH_4096_ADAPTIVE
  }

  private static final int LARGE_BATCH_SIZE = 30_000;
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
  protected void writeException(Exception e, PushWriter writer, boolean logException)
      throws IOException {
    throw new IOException("Export failed", e);
  }

  @Override
  void writeFailure(Tuple exception, IteratorWriter.ItemWriter writer) throws IOException {
    throw new IOException("Export failed: " + exception.getException());
  }

  @Override
  protected void writeDocs(
      SolrQueryRequest req, OutputStream os, IteratorWriter.ItemWriter out, Sort sort)
      throws IOException {
    if (streamExpression != null) {
      throw new UnsupportedOperationException("expr is not supported");
    }
    if (variant == Variant.PRODUCTION) {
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
      case DOC_QUEUE_1K, DOC_QUEUE_30K, DOC_QUEUE_30K_RECYCLED ->
          writeFromDocQueue(
              variant == Variant.DOC_QUEUE_1K ? 1024 : LARGE_BATCH_SIZE, docs, proto, leaves, out);
      case BATCH_128,
          BATCH_1024,
          BATCH_4096,
          BATCH_4096_ADAPTIVE,
          BATCH_QUEUE_TWO,
          BATCH_QUEUE,
          BATCH_QUEUE_INDEX_ORDER,
          BATCH_QUEUE_ADAPTIVE ->
          writeFromBatchQueue(docs, proto, leaves, out);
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
    ArrayBlockingQueue<SortDoc> free =
        variant == Variant.DOC_QUEUE_30K_RECYCLED ? new ArrayBlockingQueue<>(capacity + 2) : null;
    if (free != null) {
      for (int i = 0; i < capacity + 2; i++) {
        free.add(proto.copy());
      }
    }
    SortDoc end = proto.copy();
    runWithReader(
        () -> {
          for (SortDoc doc = docs.next(); doc != null; doc = docs.next()) {
            // the iterator reuses its documents
            SortDoc copy = free == null ? proto.copy() : free.take();
            copy.setValues(doc);
            queue.put(copy);
          }
          queue.put(end);
        },
        reader -> {
          for (SortDoc doc = take(queue, reader); doc != end; doc = take(queue, reader)) {
            writeDoc(doc, leaves, out);
            if (free != null) {
              free.add(doc);
            }
          }
        });
  }

  private void writeFromBatchQueue(
      MergeIterator docs,
      SortDoc proto,
      List<LeafReaderContext> leaves,
      IteratorWriter.ItemWriter out)
      throws IOException {
    int targetSize =
        switch (variant) {
          case BATCH_128 -> 128;
          case BATCH_1024 -> 1024;
          case BATCH_4096, BATCH_4096_ADAPTIVE -> 4096;
          default -> LARGE_BATCH_SIZE;
        };
    int batches =
        switch (variant) {
          case BATCH_QUEUE_TWO -> 2;
          case BATCH_128, BATCH_1024, BATCH_4096, BATCH_4096_ADAPTIVE ->
              Math.round(2f * LARGE_BATCH_SIZE / targetSize);
          default -> 3;
        };
    // Two batches can overlap filling and writing, but have no spare batch for read-ahead.
    ArrayBlockingQueue<Batch> full = new ArrayBlockingQueue<>(Math.max(1, batches - 2));
    ArrayBlockingQueue<Batch> empty = new ArrayBlockingQueue<>(batches);
    int size = Math.min(targetSize, totalHits);
    for (int i = 0; i < batches; i++) {
      empty.add(new Batch(size, proto));
    }
    boolean adaptive =
        (variant == Variant.BATCH_QUEUE_ADAPTIVE || variant == Variant.BATCH_4096_ADAPTIVE)
            && readsIndex(proto);
    runWithReader(
        () -> {
          while (true) {
            Batch batch = empty.take();
            batch.fill(docs);
            boolean last = batch.isLast();
            full.put(batch);
            if (last) return;
          }
        },
        reader -> {
          LoadedDoc[] loaded = null;
          while (true) {
            Batch batch = take(full, reader);
            boolean indexOrder =
                variant == Variant.BATCH_QUEUE_INDEX_ORDER || (adaptive && !batch.inIndexOrder());
            if (indexOrder) {
              if (loaded == null) loaded = new LoadedDoc[size];
              load(batch, loaded, leaves);
            }
            for (int i = 0; i < batch.count; i++) {
              if (indexOrder) {
                out.add(loaded[i]);
              } else {
                writeDoc(batch.docs[i], leaves, out);
              }
            }
            if (batch.isLast()) return;
            empty.add(batch);
          }
        });
  }

  /**
   * Whether writing a document reads the index. Numeric and date sort values are written directly,
   * but string and boolean sort values only hold an ordinal that has to be looked up.
   */
  private boolean readsIndex(SortDoc proto) {
    Set<String> fields = returnFields.getLuceneFieldNames();
    if (fields == null || transformer != null) return true;
    for (String field : fields) {
      SortValue value = proto.getSortValue(field);
      if (value == null || value instanceof StringValue) return true;
    }
    return false;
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

  /** Reusable sort documents owned by one thread at a time. */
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

    boolean inIndexOrder() {
      int previous = -1;
      for (int i = 0; i < count; i++) {
        int current = docs[i].docBase + docs[i].docId;
        if (current < previous) return false;
        previous = current;
      }
      return true;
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
