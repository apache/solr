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
package org.apache.solr.crossdc.manager.consumer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class KeyedSerialExecutorTest extends SolrTestCase {

  private ExecutorService pool;
  private KeyedSerialExecutor serial;

  @Before
  @Override
  public void setUp() throws Exception {
    super.setUp();
    pool = ExecutorUtil.newMDCAwareFixedThreadPool(4, new SolrNamedThreadFactory("serialTest"));
    serial = new KeyedSerialExecutor(pool, 100);
  }

  @After
  @Override
  public void tearDown() throws Exception {
    ExecutorUtil.shutdownAndAwaitTermination(pool);
    super.tearDown();
  }

  @Test
  public void testSameKeyRunsInSubmissionOrder() throws Exception {
    final List<Integer> order = Collections.synchronizedList(new ArrayList<>());
    final List<Future<Void>> futures = new ArrayList<>();
    final int count = 50;
    for (int i = 0; i < count; i++) {
      final int n = i;
      futures.add(
          serial.submit(
              "c1",
              () -> {
                // early tasks are slowest, so a concurrent run would reorder them
                sleepQuietly((count - n) % 5);
                order.add(n);
              }));
    }
    for (Future<Void> f : futures) {
      f.get(30, TimeUnit.SECONDS);
    }
    assertEquals(count, order.size());
    assertEquals(IntStream.range(0, count).boxed().toList(), new ArrayList<>(order));
  }

  @Test
  public void testDifferentKeysRunConcurrently() throws Exception {
    final CountDownLatch bothRunning = new CountDownLatch(2);
    final Runnable task =
        () -> {
          bothRunning.countDown();
          awaitQuietly(bothRunning);
        };
    Future<Void> f1 = serial.submit("c1", task);
    Future<Void> f2 = serial.submit("c2", task);
    f1.get(30, TimeUnit.SECONDS);
    f2.get(30, TimeUnit.SECONDS);
  }

  @Test
  public void testFailureSkipsLaterTasksOfSameKeyOnly() throws Exception {
    final AtomicBoolean laterRan = new AtomicBoolean();
    final AtomicBoolean otherKeyRan = new AtomicBoolean();
    final CountDownLatch release = new CountDownLatch(1);
    final RuntimeException boom = new RuntimeException("boom");

    Future<Void> first =
        serial.submit(
            "c1",
            () -> {
              awaitQuietly(release);
              throw boom;
            });
    Future<Void> later = serial.submit("c1", () -> laterRan.set(true));
    Future<Void> other = serial.submit("c2", () -> otherKeyRan.set(true));
    release.countDown();

    other.get(30, TimeUnit.SECONDS);
    assertTrue(otherKeyRan.get());
    for (Future<Void> f : List.of(first, later)) {
      try {
        f.get(30, TimeUnit.SECONDS);
        fail("expected failure");
      } catch (ExecutionException e) {
        assertSame(boom, e.getCause());
      }
    }
    assertFalse(laterRan.get());
  }

  /**
   * A failed key stays failed after its drain is done, while other keys keep running. Rejected
   * tasks do not hold on to their permits.
   */
  @Test
  public void testFailedKeyStaysFailed() throws Exception {
    final KeyedSerialExecutor bounded = new KeyedSerialExecutor(pool, 1);
    final RuntimeException boom = new RuntimeException("boom");
    final Future<Void> first =
        bounded.submit(
            "c1",
            () -> {
              throw boom;
            });
    assertFailedWith(boom, first);

    final AtomicBoolean laterRan = new AtomicBoolean();
    for (int i = 0; i < 3; i++) {
      assertFailedWith(boom, bounded.submit("c1", () -> laterRan.set(true)));
    }
    assertFalse(laterRan.get());

    final AtomicBoolean otherKeyRan = new AtomicBoolean();
    bounded.submit("c2", () -> otherKeyRan.set(true)).get(30, TimeUnit.SECONDS);
    assertTrue(otherKeyRan.get());
  }

  private static void assertFailedWith(Throwable expected, Future<Void> future) throws Exception {
    try {
      future.get(30, TimeUnit.SECONDS);
      fail("expected failure");
    } catch (ExecutionException e) {
      assertSame(expected, e.getCause());
    }
  }

  @Test
  public void testSubmitBlocksWhileLimitReached() throws Exception {
    final KeyedSerialExecutor bounded = new KeyedSerialExecutor(pool, 2);
    final CountDownLatch release = new CountDownLatch(1);
    final Future<Void> f1 = bounded.submit("c1", () -> awaitQuietly(release));
    final Future<Void> f2 = bounded.submit("c1", () -> {});

    final AtomicBoolean thirdSubmitted = new AtomicBoolean();
    final Thread submitter =
        new Thread(
            () -> {
              bounded.submit("c2", () -> {});
              thirdSubmitted.set(true);
            });
    submitter.start();
    submitter.join(200);
    assertFalse("submit must block at the limit", thirdSubmitted.get());

    release.countDown();
    f1.get(30, TimeUnit.SECONDS);
    f2.get(30, TimeUnit.SECONDS);
    submitter.join(30_000);
    assertTrue(thirdSubmitted.get());
  }

  @Test
  public void testBlockedSubmitIsInterruptible() throws Exception {
    final KeyedSerialExecutor bounded = new KeyedSerialExecutor(pool, 1);
    final CountDownLatch release = new CountDownLatch(1);
    final Future<Void> first = bounded.submit("c1", () -> awaitQuietly(release));

    final AtomicBoolean rejected = new AtomicBoolean();
    final Thread submitter =
        new Thread(
            () -> {
              try {
                bounded.submit("c1", () -> {});
              } catch (RejectedExecutionException e) {
                rejected.set(true);
              }
            });
    submitter.start();
    submitter.join(200);
    submitter.interrupt();
    submitter.join(30_000);
    assertTrue(rejected.get());

    release.countDown();
    first.get(30, TimeUnit.SECONDS);
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void sleepQuietly(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
