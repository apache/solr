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

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.lucene.tests.util.TimeUnits;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.ErrorLogMuter;
import org.apache.solr.util.TimeOut;
import org.junit.Test;

/** Checks bounded read-ahead, document ownership and termination of the export queue. */
@TimeoutSuite(millis = TestExportBuffers.SUITE_TIMEOUT_MS)
public class TestExportBuffers extends SolrTestCase {
  static final int SUITE_TIMEOUT_MS = 2 * TimeUnits.MINUTE;
  private static final int PRODUCER_TIMEOUT_MS = SUITE_TIMEOUT_MS / 4;
  private static final int CAPACITY = ExportBuffers.BATCH_SIZE * ExportBuffers.MAX_BATCHES;

  private static SortDoc prototype() {
    return new SortDoc(new SortValue[0]);
  }

  @Test
  public void testBatchBoundaries() throws Exception {
    for (int hits : new int[] {0, 1, 4095, 4096, 4097, CAPACITY, CAPACITY * 2 + 1}) {
      SortDoc doc = prototype();
      try (var buffers =
          new ExportBuffers(
              doc,
              hits,
              () -> {
                doc.docId++;
                return doc;
              })) {
        for (int i = 0; i < hits; i++) assertEquals(i, buffers.next().docId);
        assertNull(buffers.next());
        assertNull(buffers.next());
        assertEquals(hits - 1, doc.docId);
      }
    }
  }

  @Test
  public void testBackpressureAndEarlyClose() throws Exception {
    CountDownLatch full = new CountDownLatch(1);
    AtomicInteger reads = new AtomicInteger();
    SortDoc doc = prototype();
    try (var buffers =
        new ExportBuffers(
            doc,
            CAPACITY * 2,
            () -> {
              doc.docId = reads.getAndIncrement();
              if (doc.docId == CAPACITY - 1) full.countDown();
              return doc;
            })) {
      SortDoc first = buffers.next();
      assertTrue(
          "Producer did not fill the pool", full.await(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS));
      assertEquals(0, first.docId);
      assertEquals(CAPACITY, reads.get());
      // Simulate a downstream expression stopping before it consumes the first batch.
    }
    assertEquals(CAPACITY, reads.get());
  }

  @Test
  public void testCloseWithoutReading() {
    AtomicInteger reads = new AtomicInteger();
    try (var buffers =
        new ExportBuffers(
            prototype(),
            CAPACITY,
            () -> {
              reads.incrementAndGet();
              return prototype();
            })) {
      assertNotNull(buffers);
    }
    assertEquals(0, reads.get());
  }

  /** An interrupted read would close index files that are shared with other requests. */
  @Test
  public void testCloseStopsProducerWithoutInterrupt() throws Exception {
    int lastRead = ExportBuffers.BATCH_SIZE + 10;
    Thread consumer = Thread.currentThread();
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch closing = new CountDownLatch(1);
    AtomicReference<String> problem = new AtomicReference<>();
    SortDoc doc = prototype();
    try (var buffers =
        new ExportBuffers(
            doc,
            CAPACITY,
            () -> {
              if (++doc.docId == lastRead) {
                reading.countDown();
                try {
                  if (!closing.await(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    problem.set("Consumer did not close the buffers");
                  }
                  new TimeOut(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS, TimeSource.NANO_TIME)
                      .waitFor(
                          "close() did not wait for the producer",
                          () -> consumer.getState() == Thread.State.TIMED_WAITING);
                  if (Thread.currentThread().isInterrupted()) problem.set("Interrupted");
                } catch (InterruptedException e) {
                  problem.set("Interrupted");
                } catch (TimeoutException e) {
                  problem.set(e.getMessage());
                }
              }
              return doc;
            })) {
      assertEquals(0, buffers.next().docId);
      assertTrue(
          "Producer did not reach the second batch",
          reading.await(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS));
      // An interrupted request thread must not pass the interrupt on either.
      consumer.interrupt();
      closing.countDown();
    } finally {
      assertTrue(Thread.interrupted());
    }
    assertNull(problem.get());
    assertEquals("Producer must stop within the batch", lastRead, doc.docId);
  }

  /** A single read can scan a whole segment, so closing must be able to end it. */
  @Test
  public void testCloseStopsRunningRead() throws Exception {
    CountDownLatch stop = new CountDownLatch(1);
    AtomicInteger reads = new AtomicInteger();
    var source =
        new ExportBuffers.Source() {
          @Override
          public SortDoc next() throws IOException {
            if (reads.incrementAndGet() > ExportBuffers.BATCH_SIZE) {
              try {
                if (!stop.await(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                  throw new IOException("The source was not stopped");
                }
              } catch (InterruptedException e) {
                throw new IOException(e);
              }
              return null;
            }
            return prototype();
          }

          @Override
          public void stop() {
            stop.countDown();
          }
        };
    try (var buffers = new ExportBuffers(prototype(), CAPACITY, source)) {
      assertNotNull(buffers.next());
    }
    assertEquals(0, stop.getCount());
  }

  @Test
  public void testCloseAfterFailedThreadStart() {
    OutOfMemoryError failure = new OutOfMemoryError("unable to create native thread");
    try (var buffers =
        new ExportBuffers(
            prototype(),
            1,
            TestExportBuffers::prototype,
            task -> {
              throw failure;
            })) {
      assertSame(failure, expectThrows(OutOfMemoryError.class, buffers::next));
    }
  }

  @Test
  public void testSingleConsumer() throws Exception {
    try (var buffers = new ExportBuffers(prototype(), 1, TestExportBuffers::prototype)) {
      Object consumer = new Object();
      buffers.claim(consumer);
      buffers.claim(consumer);
      expectThrows(IOException.class, () -> buffers.claim(new Object()));
    }
  }

  /** The executor sets up its thread before it runs the producer, and that can fail too. */
  @Test
  public void testFailedThreadSetup() {
    ExecutorUtil.addThreadLocalProvider(new FailingSetup());
    FailingSetup.enabled.set(true);
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed");
        var buffers =
            new ExportBuffers(
                prototype(),
                1,
                TestExportBuffers::prototype,
                task -> {
                  Thread thread = new Thread(task);
                  // the executor rethrows the failure
                  thread.setUncaughtExceptionHandler((t, e) -> {});
                  return thread;
                })) {
      IOException e = expectThrows(IOException.class, buffers::next);
      assertSame(FailingSetup.FAILURE, e.getCause());
      assertEquals(1, errors.getCount());
    } finally {
      FailingSetup.enabled.remove();
    }
  }

  /**
   * Fails only for tasks submitted by a thread that enabled it, because it can't be unregistered.
   */
  private static class FailingSetup implements ExecutorUtil.InheritableThreadLocalProvider {
    static final IllegalStateException FAILURE =
        new IllegalStateException("injected setup failure");
    static final ThreadLocal<Boolean> enabled = new ThreadLocal<>();

    @Override
    public void store(AtomicReference<Object> ctx) {
      ctx.set(enabled.get());
    }

    @Override
    public void set(AtomicReference<Object> ctx) {
      if (ctx.get() != null) throw FAILURE;
    }

    @Override
    public void clean(AtomicReference<Object> ctx) {}
  }

  @Test
  public void testReaderFailure() throws Exception {
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed")) {
      IOException failure = new IOException("injected read failure");
      try (var buffers =
          new ExportBuffers(
              prototype(),
              1,
              () -> {
                throw failure;
              })) {
        assertSame(failure, expectThrows(IOException.class, buffers::next).getCause());
      }
      try (var buffers = new ExportBuffers(prototype(), 1, () -> null)) {
        assertTrue(
            expectThrows(IOException.class, buffers::next)
                .getMessage()
                .contains("ended after 0 of 1 documents"));
      }
      assertEquals(2, errors.getCount());
    }
  }

  @Test
  public void testFailureDiscardsQueuedBatches() throws Exception {
    try (ErrorLogMuter errors = ErrorLogMuter.substring("Export failed")) {
      CountDownLatch firstInUse = new CountDownLatch(1);
      AtomicReference<Thread> producer = new AtomicReference<>();
      IOException failure = new IOException("failure after three batches");
      SortDoc doc = prototype();
      try (var buffers =
          new ExportBuffers(
              doc,
              CAPACITY,
              () -> {
                if (++doc.docId == 0) producer.set(Thread.currentThread());
                if (doc.docId == 3 * ExportBuffers.BATCH_SIZE) {
                  try {
                    if (!firstInUse.await(PRODUCER_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                      throw new IOException("Consumer did not take the first batch");
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                  }
                  throw failure;
                }
                return doc;
              })) {
        assertEquals(0, buffers.next().docId);
        firstInUse.countDown();
        assertTrue(
            "Producer did not finish", producer.get().join(Duration.ofMillis(PRODUCER_TIMEOUT_MS)));
        for (int i = 1; i < ExportBuffers.BATCH_SIZE; i++) assertEquals(i, buffers.next().docId);
        assertSame(failure, expectThrows(IOException.class, buffers::next).getCause());
      }
      assertEquals(1, errors.getCount());
    }
  }

  @Test
  public void testInterruptedConsumer() throws Exception {
    try (var buffers = new ExportBuffers(prototype(), CAPACITY + 1, TestExportBuffers::prototype)) {
      Thread.currentThread().interrupt();
      try {
        expectThrows(IOException.class, buffers::next);
        assertTrue(Thread.currentThread().isInterrupted());
      } finally {
        Thread.interrupted();
      }
    }
  }
}
