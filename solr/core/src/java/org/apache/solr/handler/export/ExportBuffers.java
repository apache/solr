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
import java.lang.invoke.MethodHandles;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single producer and single consumer sharing a bounded pool of reusable sort documents. The
 * producer thread starts with the first call to {@link #next()}.
 */
final class ExportBuffers implements AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** The sorted documents, read by the producer thread. */
  interface Source {
    /** Returns a document that is valid until the next call, or null at the end. */
    SortDoc next() throws IOException;

    /** Called by another thread to make a running {@link #next()} return early. */
    default void stop() {}
  }

  static final int BATCH_SIZE = 4096;
  static final int MAX_BATCHES = 15;
  private static final Batch END = new Batch(0, null);

  private final ArrayBlockingQueue<Batch> free = new ArrayBlockingQueue<>(MAX_BATCHES);
  // Reserve one slot so the producer can always signal completion, even after an interrupt.
  private final ArrayBlockingQueue<Batch> ready = new ArrayBlockingQueue<>(MAX_BATCHES + 1);
  private final Source source;
  private final int totalHits;
  private final ThreadFactory threadFactory;
  private final AtomicReference<Object> consumer = new AtomicReference<>();
  private ExecutorService executor;
  private volatile boolean stopped;
  private boolean producing; // only used by the producer thread
  private Throwable failure;
  private Batch current;
  private int index;

  ExportBuffers(SortDoc proto, int totalHits, Source source) {
    this(proto, totalHits, source, new SolrNamedThreadFactory("ExportBuffers"));
  }

  ExportBuffers(SortDoc proto, int totalHits, Source source, ThreadFactory threadFactory) {
    this.threadFactory = threadFactory;
    this.source = source;
    this.totalHits = totalHits;
    for (int remaining = totalHits;
        remaining > 0 && free.remainingCapacity() > 0;
        remaining -= BATCH_SIZE) {
      free.add(new Batch(Math.min(remaining, BATCH_SIZE), proto));
    }
  }

  private void start() {
    executor =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(
            worker -> threadFactory.newThread(() -> runWorker(worker)));
    try {
      executor.execute(this::produce);
    } finally {
      // No further work is submitted. Release the worker as soon as the last batch is queued. If
      // the worker failed to start, this lets close() return.
      executor.shutdown();
    }
  }

  /**
   * Runs the worker of the executor, which sets up the thread before it calls {@link #produce()}.
   * If the setup fails, the consumer must be told, because it waits without a time limit.
   */
  private void runWorker(Runnable worker) {
    try {
      worker.run();
    } catch (Throwable t) {
      if (!producing) {
        failure = t;
        log.error("Export failed", t);
        ready.add(END);
      }
      throw t;
    }
  }

  /** Fails if another consumer already reads the documents, because they are only sent once. */
  @SuppressWarnings("ReferenceEquality") // the same stream instance can be opened again
  void claim(Object newConsumer) throws IOException {
    if (!consumer.compareAndSet(null, newConsumer) && consumer.get() != newConsumer) {
      throw new IOException("input() can only be used once in an export expression");
    }
  }

  private void produce() {
    producing = true;
    int remaining = totalHits;
    try {
      while (remaining > 0) {
        Batch batch = free.take();
        if (stopped) return;
        batch.count = Math.min(remaining, batch.docs.length);
        for (int i = 0; i < batch.count; i++) {
          SortDoc doc = source.next();
          if (stopped) return;
          if (doc == null) {
            int count = totalHits - remaining + i;
            throw new IOException(
                "Export ended after " + count + " of " + totalHits + " documents");
          }
          batch.docs[i].setValues(doc);
        }
        remaining -= batch.count;
        ready.add(batch);
      }
    } catch (Throwable t) {
      failure = t;
      ready.clear();
      if (t instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      } else {
        log.error("Export failed", t);
      }
    } finally {
      // Publishing END also publishes any failure to the consumer.
      ready.add(END);
    }
  }

  /** The returned document is valid until the next call. Returns null at end of input. */
  SortDoc next() throws IOException {
    if (executor == null) start();
    if (current == null || (current != END && index == current.count)) {
      if (current != null) free.add(current);
      current = null;
      try {
        current = ready.take();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted waiting for export documents", e);
      }
      index = 0;
    }
    if (current == END) {
      if (failure != null) throw new IOException(failure.toString(), failure);
      return null;
    }
    return current.docs[index++];
  }

  /**
   * Stops the producer and waits for it to end. The producer must not be interrupted, because an
   * interrupt while reading closes index files that NIOFSDirectory shares with other requests.
   */
  @Override
  public void close() {
    if (executor == null) return;
    stopped = true;
    source.stop();
    // Wake the producer if it is waiting for space. If the queue is full, it is not waiting.
    free.offer(END);
    boolean interrupted = false;
    boolean terminated = false;
    while (!terminated) {
      try {
        terminated = executor.awaitTermination(1, TimeUnit.MINUTES);
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
  }

  /** Only the owner of the batch may access its documents. */
  private static final class Batch {
    final SortDoc[] docs;
    int count;

    Batch(int size, SortDoc proto) {
      docs = new SortDoc[size];
      for (int i = 0; i < size; i++) docs[i] = proto.copy();
    }
  }
}
